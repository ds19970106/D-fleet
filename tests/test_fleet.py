"""Unit tests for herdr-fleet DAG scheduler, conflict detection, DB, sync, and views."""

from __future__ import annotations

from pathlib import Path
import os
import re
import subprocess
import sys
import tempfile
import tomllib
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import DEFAULT_CONFIG_TOML, RepoConfig, load_config
from herdr_fleet.dashboard import format_digest, format_status_table, format_statusline
from herdr_fleet.db import FleetDB
from herdr_fleet.git_ops import (
    create_worktree,
    make_agent_name,
    merge_branch_into_integration,
    run_with_build_lock,
    scopes_overlap,
)
from herdr_fleet.orchestrator import (
    apply_plan,
    choose_planner_profile,
    close_followup_agent,
    detect_pane_error,
    dispatch_ready,
    finish_planner,
    report_subtask,
    resume_stalled_agent,
    select_dispatchable_subtasks,
    spawn_followup_agent,
    submit_task,
    sync_with_herdr,
    validate_dag,
    wait_for_dependencies,
)
from herdr_fleet.resources import GuardThresholds, probe_host_resources
from herdr_fleet.web_server import create_server


class FakeHerdrClient:
    def __init__(self, snap: dict | None = None):
        self._snap = snap or {"agents": [], "panes": [], "workspaces": [], "tabs": []}
        self.metadata_calls: list[tuple] = []
        self.prompt_calls: list[tuple[str, str]] = []
        self.started_agents: list[dict] = []
        self.closed_tabs: list[str] = []
        self.closed_workspaces: list[str] = []
        self.pane_outputs: dict[str, str] = {}
        self._seq = 10

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return self.pane_outputs.get(pane_id, "")

    def workspace_create(self, *, cwd, label: str, env=None, focus: bool = False):
        self._seq += 1
        ws_id = f"w{self._seq}"
        tab_id = f"{ws_id}:t1"
        pane_id = f"{ws_id}:p1"
        self._snap.setdefault("workspaces", []).append({"workspace_id": ws_id, "label": label})
        self._snap.setdefault("panes", []).append({"pane_id": pane_id, "workspace_id": ws_id})
        return ws_id, tab_id, pane_id

    def tab_create(self, *, workspace_id: str, cwd, label: str, env=None, focus: bool = False):
        self._seq += 1
        tab_id = f"{workspace_id}:t{self._seq}"
        pane_id = f"{workspace_id}:p{self._seq}"
        self._snap.setdefault("panes", []).append({"pane_id": pane_id, "workspace_id": workspace_id})
        return tab_id, pane_id

    def agent_start(self, *, name: str, kind: str, pane_id: str, agent_args=None, timeout_ms: int = 60000):
        self.started_agents.append({"name": name, "kind": kind, "pane_id": pane_id, "args": agent_args or []})
        ws_id = pane_id.split(":")[0]
        self._snap.setdefault("agents", []).append(
            {"name": name, "pane_id": pane_id, "workspace_id": ws_id, "agent": kind, "agent_status": "working"}
        )
        return {"ok": True}

    def tab_close(self, tab_id: str) -> None:
        self.closed_tabs.append(tab_id)

    def workspace_close(self, ws_id: str) -> None:
        self.closed_workspaces.append(ws_id)

    def workspace_report_metadata(self, ws_id: str, tokens: dict, source: str = "herdr-fleet") -> None:
        self.metadata_calls.append(("workspace", ws_id, tokens))

    def pane_report_metadata(self, pane_id: str, **kwargs) -> None:
        self.metadata_calls.append(("pane", pane_id, kwargs))

    def agent_prompt(self, target: str, text: str) -> dict:
        self.prompt_calls.append((target, text))
        return {"ok": True}

    def agent_focus(self, target: str) -> None:
        self.metadata_calls.append(("focus", target))


class FleetTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        # Keep unit tests deterministic regardless of host disk/load; guard tests pass explicit thresholds.
        self.cfg.guard.enabled = False
        self.cfg.worktree_root = self.tmp_path / "worktrees"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_scopes_overlap(self) -> None:
        self.assertFalse(scopes_overlap(["crates/a/src"], ["crates/b/src"]))
        self.assertTrue(scopes_overlap(["crates/a"], ["crates/a/src/lib.rs"]))
        self.assertTrue(scopes_overlap(["./src/foo.cpp"], ["src/foo.cpp"]))
        self.assertTrue(scopes_overlap([], ["src/foo.cpp"]))
        self.assertTrue(scopes_overlap(["*"], ["src/foo.cpp"]))

    def test_agent_name_valid(self) -> None:
        name = make_agent_name("T001", "s1-auth", "fast-exec")
        self.assertLessEqual(len(name), 32)
        self.assertTrue(name[0].isalpha())
        self.assertRegex(name, r"^[a-z][a-z0-9_-]{0,31}$")

    def test_dag_cycle_rejected(self) -> None:
        with self.assertRaises(ValueError):
            validate_dag(
                [
                    {"id": "T001-s1", "depends_on": ["T001-s2"]},
                    {"id": "T001-s2", "depends_on": ["T001-s1"]},
                ]
            )

    def test_scheduler_respects_deps_scopes_and_caps(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Parallel Test", "backend-svc")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Base model",
                            "repo": "backend-svc",
                            "write_scope": ["crates/app-runtime/src/model.rs"],
                            "depends_on": [],
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": "Independent tool A",
                            "repo": "backend-svc",
                            "write_scope": ["crates/app-runtime/src/tools/a.rs"],
                            "depends_on": [],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s3",
                            "title": "Overlapping tool A",
                            "repo": "backend-svc",
                            "write_scope": ["crates/app-runtime/src/tools"],
                            "depends_on": [],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s4",
                            "title": "Dependent on s1",
                            "repo": "backend-svc",
                            "write_scope": ["crates/app-runtime/src/tools/b.rs"],
                            "depends_on": ["s1"],
                            "profile": "fast-exec",
                        },
                    ]
                },
            )
            subs = db.list_subtasks()
            selected, held = select_dispatchable_subtasks(self.cfg, subs)
            sel_ids = [s["id"] for s in selected]
            self.assertEqual(sel_ids, ["T001-s1", "T001-s2"])
            held_map = dict(held)
            self.assertIn("overlaps", held_map["T001-s3"])
            self.assertIn("waiting deps", held_map["T001-s4"])

            # Respect global cap = 1
            selected_cap1, _ = select_dispatchable_subtasks(self.cfg, subs, max_workers=1)
            self.assertEqual(len(selected_cap1), 1)

    def test_sync_statusline_and_digest(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Nav mesh parallel", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Mesh core",
                            "repo": "core-app",
                            "write_scope": ["src/nav/core.cpp"],
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": "Nav tests",
                            "repo": "core-app",
                            "write_scope": ["tests/nav"],
                            "profile": "fast-exec",
                        },
                    ]
                },
            )
            db.update_task(t["id"], workspace_id="w2")
            db.update_subtask(
                "T001-s1",
                status="running",
                agent_name="t001-s1-arch",
                pane_id="w2:p1",
                workspace_id="w2",
            )
            db.update_subtask(
                "T001-s2",
                status="running",
                agent_name="t001-s2-fast",
                pane_id="w2:p2",
                workspace_id="w2",
            )

            herdr = FakeHerdrClient(
                {
                    "workspaces": [{"workspace_id": "w2", "label": "T001-nav"}],
                    "panes": [
                        {"pane_id": "w2:p1", "workspace_id": "w2"},
                        {"pane_id": "w2:p2", "workspace_id": "w2"},
                        {"pane_id": "w1:p1", "workspace_id": "w1"},
                    ],
                    "agents": [
                        {
                            "name": "t001-s1-arch",
                            "pane_id": "w2:p1",
                            "workspace_id": "w2",
                            "agent": "agy",
                            "agent_status": "working",
                        },
                        {
                            "name": "t001-s2-fast",
                            "pane_id": "w2:p2",
                            "workspace_id": "w2",
                            "agent": "codex",
                            "agent_status": "blocked",
                        },
                        {
                            "name": "fleet-coord",
                            "pane_id": "w1:p1",
                            "workspace_id": "w1",
                            "agent": "agy",
                            "agent_status": "idle",
                        },
                        {
                            "name": "random-personal-chat",
                            "pane_id": "w9:p1",
                            "workspace_id": "w9",
                            "agent": "agy",
                            "agent_status": "working",
                        },
                    ],
                }
            )
            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            # Unrelated personal chat pane must be excluded from fleet metrics & list
            self.assertEqual(view.total_agents, 3)
            self.assertEqual(len(view.unmanaged_agents), 1)
            self.assertEqual(view.working, 1)
            self.assertEqual(view.idle, 1)
            self.assertEqual(view.blocked, 1)
            self.assertEqual(view.tasks[0]["assigned_agents"], 2)
            self.assertEqual(view.tasks[0]["status"], "blocked")

            sl = format_statusline(view)
            self.assertIn("W:1 I:1 B:1!/100", sl)
            self.assertIn("T001:2a", sl)

            table = format_status_table(view)
            self.assertIn("t001-s1-arch", table)
            self.assertIn("fast-exec", table)

            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="Implemented nav mesh core",
                artifacts=["src/nav/core.cpp"],
                checks="core_test passed",
                auto_dispatch=False,
            )
            digest = format_digest(db, "T001")
            self.assertIn("Implemented nav mesh core", digest)
            self.assertIn("src/nav/core.cpp", digest)

    def test_cross_repo_parallel_dispatch(self) -> None:
        self.cfg.repos["svc-proxy"] = RepoConfig(
            name="svc-proxy",
            path=self.tmp_path / "svc-proxy",
            default_base="main",
        )
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Cross-repo feature", "CROSS")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Engine hook",
                            "repo": "core-app",
                            "write_scope": ["src/main.cpp"],
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": "Backend API",
                            "repo": "backend-svc",
                            "write_scope": ["src/main.rs"],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s3",
                            "title": "Proxy bridge",
                            "repo": "svc-proxy",
                            "write_scope": ["src/main.rs"],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s4",
                            "title": "Client integration",
                            "repo": "client-app",
                            "write_scope": ["addons/"],
                            "profile": "fast-exec",
                        },
                    ]
                },
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual(len(selected), 4)
            self.assertEqual(held, [])

    def test_dynamic_resource_guard_throttles_dispatch(self) -> None:
        healthy = probe_host_resources(
            GuardThresholds(min_free_mem_pct=15, min_free_disk_gb=20.0, max_load_per_core=3.5),
            mem_pct_override=55,
            disk_gb_override=120.0,
            load_1m_override=4.0,
            cpu_count_override=10,
        )
        self.assertTrue(healthy.admitted)

        low_mem = probe_host_resources(
            GuardThresholds(min_free_mem_pct=15, min_free_disk_gb=20.0, max_load_per_core=3.5),
            mem_pct_override=9,
            disk_gb_override=120.0,
            load_1m_override=4.0,
            cpu_count_override=10,
        )
        self.assertFalse(low_mem.admitted)
        self.assertTrue(any("mem_free" in r for r in low_mem.reasons))

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Guard test", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Work", "repo": "core-app", "write_scope": ["src/a.cpp"], "profile": "fast-exec"}]},
            )
            res = dispatch_ready(
                self.cfg,
                db,
                FakeHerdrClient(),  # type: ignore[arg-type]
                dry_run=True,
                resource_probe_fn=lambda: low_mem,
            )
            self.assertTrue(res["throttled"])
            self.assertEqual(res["launched"], [])
            self.assertIn("host resource guard", res["held"][0][1])

    def test_spillover_keeps_higher_profile_busy(self) -> None:
        # Shrink fast-exec cap to 1 so second subtask spills over to idle architect
        self.cfg.profiles["fast-exec"].max_concurrent = 1
        self.cfg.profiles["architect"].max_concurrent = 2
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Spillover test", "CROSS")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "A", "repo": "core-app", "write_scope": ["a"], "profile": "fast-exec"},
                        {"id": "s2", "title": "B", "repo": "backend-svc", "write_scope": ["b"], "profile": "fast-exec"},
                    ]
                },
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual(held, [])
            self.assertEqual(len(selected), 2)
            self.assertEqual(selected[0]["_effective_profile"], "fast-exec")
            self.assertEqual(selected[1]["_effective_profile"], "architect")

    def test_integration_branch_merge_and_conflict(self) -> None:
        repo = self.tmp_path / "mini_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
        (repo / "base.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

        wt_root = self.tmp_path / "wts"
        wt_b = create_worktree(repo_path=repo, worktree_path=wt_root / "b", branch="fleet/t1-b", base_ref="main")
        (wt_b / "b.txt").write_text("from B\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(wt_b), "add", "."], check=True)
        subprocess.run(["git", "-C", str(wt_b), "commit", "-m", "add b"], check=True, capture_output=True)

        wt_c = create_worktree(repo_path=repo, worktree_path=wt_root / "c", branch="fleet/t1-c", base_ref="main")
        (wt_c / "c.txt").write_text("from C\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(wt_c), "add", "."], check=True)
        subprocess.run(["git", "-C", str(wt_c), "commit", "-m", "add c"], check=True, capture_output=True)

        ok_b, sha_b, _ = merge_branch_into_integration(
            repo_path=repo,
            repo_name="mini",
            integration_branch="fleet/t001-integration",
            source_branch="fleet/t1-b",
            base_ref="main",
            worktree_root=wt_root,
            locks_dir=self.cfg.locks_dir,
        )
        ok_c, sha_c, _ = merge_branch_into_integration(
            repo_path=repo,
            repo_name="mini",
            integration_branch="fleet/t001-integration",
            source_branch="fleet/t1-c",
            base_ref="main",
            worktree_root=wt_root,
            locks_dir=self.cfg.locks_dir,
        )
        self.assertTrue(ok_b and sha_b)
        self.assertTrue(ok_c and sha_c)

        # Downstream worktree A created from integration branch sees BOTH b.txt and c.txt
        wt_a = create_worktree(
            repo_path=repo,
            worktree_path=wt_root / "a",
            branch="fleet/t1-a",
            base_ref="fleet/t001-integration",
        )
        self.assertEqual((wt_a / "b.txt").read_text(encoding="utf-8"), "from B\n")
        self.assertEqual((wt_a / "c.txt").read_text(encoding="utf-8"), "from C\n")

    def test_dynamic_wait_for_and_auto_wakeup(self) -> None:
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Dep wakeup test", "backend-svc")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "A", "title": "Consumer A", "repo": "backend-svc", "write_scope": ["a.rs"], "profile": "architect"},
                        {"id": "B", "title": "Producer B", "repo": "backend-svc", "write_scope": ["b.rs"], "profile": "fast-exec"},
                        {"id": "C", "title": "Producer C", "repo": "backend-svc", "write_scope": ["c.rs"], "profile": "fast-exec"},
                    ]
                },
            )
            db.update_subtask("T001-A", status="running", agent_name="t001-a-arch", pane_id="w2:p1")
            db.update_subtask("T001-B", status="running", agent_name="t001-b-fast", pane_id="w2:p2")
            db.update_subtask("T001-C", status="running", agent_name="t001-c-fast", pane_id="w2:p3")

            # A pauses waiting for B and C
            wait_for_dependencies(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-A",
                dep_ids=["B", "C"],
                reason="Need B schema and C codec",
            )
            self.assertEqual(db.get_subtask("T001-A")["status"], "blocked")

            # B finishes -> A still waiting for C
            res_b = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-B",
                status="done",
                summary="B schema ready",
                artifacts=["b.rs"],
                auto_dispatch=False,
            )
            self.assertEqual(res_b["woken"], [])
            self.assertEqual(db.get_subtask("T001-A")["status"], "blocked")

            # C finishes -> A wakes up automatically via herdr.agent_prompt!
            res_c = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-C",
                status="done",
                summary="C codec ready",
                artifacts=["c.rs"],
                auto_dispatch=False,
            )
            self.assertEqual(res_c["woken"], ["T001-A"])
            self.assertEqual(db.get_subtask("T001-A")["status"], "running")
            self.assertEqual(len(herdr.prompt_calls), 1)
            target, msg = herdr.prompt_calls[0]
            self.assertEqual(target, "t001-a-arch")
            self.assertIn("B schema ready", msg)
            self.assertIn("C codec ready", msg)

    def test_web_server_serves_html_and_live_state(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req

        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w1", "label": "main"}],
                "panes": [{"pane_id": "w1:p1", "workspace_id": "w1"}],
                "agents": [
                    {
                        "name": "fleet-coord",
                        "pane_id": "w1:p1",
                        "workspace_id": "w1",
                        "agent": "agy",
                        "agent_status": "idle",
                    }
                ],
            }
        )
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _req.urlopen(f"http://127.0.0.1:{port}/", timeout=3) as resp:
                html = resp.read().decode("utf-8")
                self.assertIn("Herdr Fleet 控制台", html)
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                data = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(data["herdr_connected"])
                self.assertEqual(data["summary"]["idle"], 1)
                self.assertEqual(data["agents"][0]["name"], "fleet-coord")
                self.assertGreaterEqual(len(data["repos"]), 3)

            # Test binary upload with path-traversal attempt and CJK filename
            from urllib.parse import quote as _quote
            up_req = _req.Request(
                f"http://127.0.0.1:{port}/api/upload",
                data=b"\x89PNG\r\n\x1a\nfake-image-bytes",
                headers={
                    "Content-Type": "application/octet-stream",
                    "X-Filename": _quote("../../设计图_v2.png"),
                    "X-Mime-Type": "image/png",
                },
                method="POST",
            )
            with _req.urlopen(up_req, timeout=3) as resp:
                up = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(up["ok"])
                self.assertEqual(up["name"], "设计图_v2.png")
                self.assertTrue(Path(up["path"]).exists())
                self.assertEqual(Path(up["path"]).read_bytes(), b"\x89PNG\r\n\x1a\nfake-image-bytes")

            # Test submitting task with attachment -> verifies parallel planner brief receives file path
            sub_payload = {
                "title": "UI 改版",
                "repo": "CROSS",
                "description": "按附件设计图实现",
                "attachments": [up["path"]],
                "mode": "planner",
                "request_id": "req-dedup-1",
                "async_planner": False,
            }
            sub_req = _req.Request(
                f"http://127.0.0.1:{port}/api/submit",
                data=_json.dumps(sub_payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(sub_req, timeout=3) as resp:
                sub_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(sub_res["ok"])
                self.assertFalse(sub_res["deduplicated"])
                self.assertEqual(sub_res["task"]["attachments"], [up["path"]])
            self.assertEqual(len(herdr.prompt_calls), 1)
            brief_file = self.cfg.briefs_dir / "T001-planner.md"
            self.assertTrue(brief_file.exists())
            self.assertIn(up["path"], brief_file.read_text(encoding="utf-8"))

            # Duplicate submit (same request_id OR same payload within window) must NOT create T002
            dup_req = _req.Request(
                f"http://127.0.0.1:{port}/api/submit",
                data=_json.dumps({**sub_payload, "request_id": "req-dedup-2"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(dup_req, timeout=3) as resp:
                dup_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(dup_res["ok"])
                self.assertTrue(dup_res["deduplicated"])
                self.assertEqual(dup_res["task"]["id"], "T001")
            self.assertEqual(len(herdr.prompt_calls), 1)

            # Test deleting the task closes its planner tab/workspace and removes it from DB
            del_req = _req.Request(
                f"http://127.0.0.1:{port}/api/task/delete",
                data=_json.dumps({"task_id": "T001"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(del_req, timeout=3) as resp:
                del_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(del_res["ok"])
                self.assertEqual(del_res["result"]["deleted_task"], "T001")
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                after_del = _json.loads(resp.read().decode("utf-8"))
                self.assertEqual(after_del["tasks"], [])

            # Test direct send file/message to live agent
            send_req = _req.Request(
                f"http://127.0.0.1:{port}/api/agent/send",
                data=_json.dumps(
                    {
                        "target": "fleet-coord",
                        "message": "看这个日志",
                        "attachments": [up["path"]],
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(send_req, timeout=3) as resp:
                send_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(send_res["ok"])
            self.assertEqual(len(herdr.prompt_calls), 2)
            self.assertIn("看这个日志", herdr.prompt_calls[1][1])
            self.assertIn(up["path"], herdr.prompt_calls[1][1])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_parallel_planners_and_cross_task_deps(self) -> None:
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = submit_task(
                self.cfg, db, herdr,  # type: ignore[arg-type]
                title="Task One", repo="core-app", description="Modify DSL", mode="planner",
            )
            apply_plan(
                self.cfg, db, t1["id"],
                {"subtasks": [{"id": "s1", "title": "DSL base", "repo": "core-app", "write_scope": ["src/dsl/"], "profile": "architect"}]},
            )
            t2 = submit_task(
                self.cfg, db, herdr,  # type: ignore[arg-type]
                title="Task Two", repo="CROSS", description="Backend + DSL", mode="planner",
            )
            # Both planners launched in parallel into shared fleet-planners workspace
            self.assertEqual(len(herdr.started_agents), 2)
            self.assertEqual(t1["planner_workspace_id"], t2["planner_workspace_id"])
            # agy planner receives sanctioned --settings file
            self.assertIn("--settings", herdr.started_agents[0]["args"])
            # T002 planner brief sees T001's claimed write_scope
            t2_brief = (self.cfg.briefs_dir / f"{t2['id']}-planner.md").read_text(encoding="utf-8")
            self.assertIn("T001-s1", t2_brief)
            self.assertIn("src/dsl/", t2_brief)

            # T002 plan can declare cross-task dependency on T001-s1
            apply_plan(
                self.cfg, db, t2["id"],
                {"subtasks": [{"id": "s1", "title": "Follow-up", "repo": "core-app", "write_scope": ["src/dsl/ext.cpp"], "depends_on": ["T001-s1"], "profile": "fast-exec"}]},
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), task_id=t2["id"])
            self.assertEqual(selected, [])
            self.assertIn("T001-s1", dict(held)["T002-s1"])

            finish_planner(self.cfg, db, herdr, t1["id"])  # type: ignore[arg-type]
            self.assertEqual(len(herdr.closed_tabs), 1)
            self.assertEqual(herdr.closed_workspaces, [])  # T002 planner still open
            finish_planner(self.cfg, db, herdr, t2["id"])  # type: ignore[arg-type]
            self.assertEqual(len(herdr.closed_workspaces), 1)  # workspace auto-closed when empty

    def test_stalled_429_detection_and_resume(self) -> None:
        self.assertIn("429 Too Many Requests", detect_pane_error("■ exceeded retry limit, last status: 429 Too Many Requests\n› Ask Codex"))
        self.assertEqual(detect_pane_error("all good\nWorking (10s)"), "")

        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w5", "label": "T001-dsl"}],
                "panes": [
                    {"pane_id": "w5:p1", "workspace_id": "w5"},
                    {"pane_id": "w5:p2", "workspace_id": "w5"},
                ],
                "agents": [
                    {
                        "name": "t001-s1-done",
                        "pane_id": "w5:p1",
                        "workspace_id": "w5",
                        "agent": "agy",
                        "agent_status": "idle",
                    },
                    {
                        "name": "t001-s2-429",
                        "pane_id": "w5:p2",
                        "workspace_id": "w5",
                        "agent": "codex",
                        "agent_status": "idle",
                    },
                ],
            }
        )
        herdr.pane_outputs["w5:p2"] = "■ exceeded retry limit, last status: 429 Too Many Requests\n› Ask Codex to do anything"

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("DSL", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Done item", "repo": "core-app", "write_scope": ["a.cpp"], "profile": "architect"},
                        {"id": "s2", "title": "Rate-limited item", "repo": "core-app", "write_scope": ["b.cpp"], "profile": "fast-exec"},
                    ]
                },
            )
            db.update_subtask("T001-s1", status="done", agent_name="t001-s1-done", pane_id="w5:p1", workspace_id="w5")
            db.update_subtask("T001-s2", status="running", agent_name="t001-s2-429", pane_id="w5:p2", workspace_id="w5")

            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            by_name = {a["name"]: a for a in view.agents}
            # Completed tab must be distinguished from stalled idle tab
            self.assertEqual(by_name["t001-s1-done"]["display_status"], "completed")
            self.assertFalse(by_name["t001-s1-done"]["stalled"])

            self.assertEqual(by_name["t001-s2-429"]["display_status"], "stalled")
            self.assertTrue(by_name["t001-s2-429"]["stalled"])
            self.assertIn("429 Too Many Requests", by_name["t001-s2-429"]["alert_reason"])
            self.assertEqual(view.blocked, 1)
            self.assertEqual(len(view.alerts), 1)
            self.assertEqual(view.alerts[0]["subtask_id"], "T001-s2")
            self.assertEqual(view.alerts[0]["kind"], "stalled")
            self.assertEqual(db.get_subtask("T001-s2")["status"], "blocked")

            # Resume via helper restores running status and prompts the agent
            res = resume_stalled_agent(self.cfg, db, herdr, subtask_id="T001-s2")  # type: ignore[arg-type]
            self.assertEqual(res["target"], "t001-s2-429")
            self.assertEqual(db.get_subtask("T001-s2")["status"], "running")
            self.assertEqual(len(herdr.prompt_calls), 1)
            self.assertEqual(herdr.prompt_calls[0][0], "t001-s2-429")

    def test_agy_background_task_not_falsely_marked_stalled(self) -> None:
        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w7", "label": "T002-dsl"}],
                "panes": [{"pane_id": "w7:p1", "workspace_id": "w7"}],
                "agents": [
                    {
                        "name": "t002-s0-arch",
                        "pane_id": "w7:p1",
                        "workspace_id": "w7",
                        "agent": "agy",
                        "agent_status": "done",
                    }
                ],
            }
        )
        herdr.pane_outputs["w7:p1"] = (
            "task-122 已编译到 src/engine/runtime/，等待完成后收口。\n"
            "● [11:35:45] build-scons-ccache ... running\n"
            "? for shortcuts   auto · Architect Pro · high · 1 task(s) · /tasks\n"
        )
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("DSL audit", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s0", "title": "Harness build", "repo": "core-app", "write_scope": ["tests/"], "profile": "architect"}]},
            )
            # Even if previously falsely marked blocked with [异常中断], it must auto-heal to running/working
            db.update_subtask(
                "T001-s0",
                status="blocked",
                summary="[异常中断] Agent 已进入空闲但尚未上报结果",
                agent_name="t002-s0-arch",
                pane_id="w7:p1",
                workspace_id="w7",
                started_at="2026-12-08T01:00:00Z",
            )
            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(view.working, 1)
            self.assertEqual(view.blocked, 0)
            self.assertEqual(view.alerts, [])
            self.assertEqual(view.agents[0]["display_status"], "working")
            self.assertFalse(view.agents[0]["stalled"])
            self.assertEqual(db.get_subtask("T001-s0")["status"], "running")

    def test_completed_subtask_counted_as_done_not_idle_and_auto_closes(self) -> None:
        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w5", "label": "T001-dsl"}],
                "panes": [{"pane_id": "w5:p1", "workspace_id": "w5"}],
                "agents": [
                    {
                        "name": "t001-s1-arch",
                        "pane_id": "w5:p1",
                        "workspace_id": "w5",
                        "agent": "agy",
                        # User already viewed pane so Herdr reports "idle", NOT "done"
                        "agent_status": "idle",
                    }
                ],
            }
        )
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Accounting test", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Part 1", "repo": "core-app", "write_scope": ["a.cpp"], "profile": "architect"}]},
            )
            db.update_subtask(
                "T001-s1",
                status="done",
                agent_name="t001-s1-arch",
                pane_id="w5:p1",
                tab_id="w5:t1",
                workspace_id="w5",
            )
            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            # Must be counted in done (1), NOT idle (0), and active assigned_agents must be 0
            self.assertEqual(view.done, 1)
            self.assertEqual(view.idle, 0)
            self.assertEqual(view.tasks[0]["assigned_agents"], 0)
            self.assertEqual(view.tasks[0]["idle_agents"], 0)

            # Reporting done with auto_close_done_agent=True schedules tab_close
            db.update_subtask("T001-s1", status="running", pane_id="w5:p1", tab_id="w5:t1")
            res = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="All done",
                auto_dispatch=False,
            )
            self.assertEqual(res["auto_closed_tab"], "w5:t1")
            self.assertIn("w5:t1", herdr.closed_tabs)

    def test_task_results_and_artifact_reader_git_and_local(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.web_server import build_task_results_payload, read_task_artifact

        # Create a real mini git repo with a deliverable committed on fleet/t001-integration
        repo = self.tmp_path / "doc_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / "README.md").write_text("# Base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "checkout", "-b", "fleet/t001-integration"], check=True, capture_output=True)
        (repo / "docs").mkdir()
        (repo / "docs" / "PROPOSAL.md").write_text("# Final Proposal\n\nAll synced.\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "proposal"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "checkout", "main"], check=True, capture_output=True)

        self.cfg.repos["DOC_REPO"] = RepoConfig(name="DOC_REPO", path=repo, default_base="main")
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Design task", "DOC_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Write proposal", "repo": "DOC_REPO", "write_scope": ["docs/"], "profile": "architect"}]},
            )
            db.update_subtask(
                "T001-s1",
                status="done",
                integration_branch="fleet/t001-integration",
                artifacts=["docs/PROPOSAL.md"],
                summary="Done",
            )

        res = build_task_results_payload(self.cfg, "T001")
        self.assertEqual(len(res["integrations"]), 1)
        self.assertEqual(res["deliverables"][0]["name"], "PROPOSAL.md")
        self.assertEqual(res["deliverables"][0]["source"], "git")

        # Even without any worktree on disk, artifact reader reads straight from git branch!
        art = read_task_artifact(
            self.cfg,
            path="docs/PROPOSAL.md",
            task_id="T001",
            repo_name="DOC_REPO",
            git_ref="fleet/t001-integration",
        )
        self.assertEqual(art["source"], "git")
        self.assertIn("# Final Proposal", art["content"])

        # Path traversal outside allowed roots must be rejected
        with self.assertRaises(ValueError):
            read_task_artifact(self.cfg, path="/etc/passwd")

        # Finder reveal resolver materializes git-only deliverable cleanly and rejects outside paths
        from herdr_fleet.web_server import resolve_artifact_local_path

        local_p, exported = resolve_artifact_local_path(
            self.cfg,
            path="docs/PROPOSAL.md",
            task_id="T001",
            repo_name="DOC_REPO",
            git_ref="fleet/t001-integration",
        )
        self.assertTrue(exported)
        self.assertTrue(local_p.exists())
        self.assertIn("# Final Proposal", local_p.read_text(encoding="utf-8"))

        repo_dir, exported_dir = resolve_artifact_local_path(
            self.cfg,
            path="",
            task_id="T001",
            repo_name="DOC_REPO",
        )
        self.assertFalse(exported_dir)
        self.assertEqual(repo_dir.resolve(), repo.resolve())

        with self.assertRaises(ValueError):
            resolve_artifact_local_path(self.cfg, path="/etc/passwd")

    def test_derived_followup_agent_lifecycle(self) -> None:
        from herdr_fleet.config import RepoConfig

        repo = self.tmp_path / "fw_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / "README.md").write_text("# Base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "checkout", "-b", "fleet/t001-integration"], check=True, capture_output=True)
        (repo / "docs").mkdir()
        (repo / "docs" / "PROPOSAL.md").write_text("# Proposal\nDetails.\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "proposal"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "checkout", "main"], check=True, capture_output=True)

        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.cfg.repos["FW_REPO"] = RepoConfig(name="FW_REPO", path=repo, default_base="main")
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Server data design", "FW_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Proposal", "repo": "FW_REPO", "write_scope": ["docs/"], "profile": "architect"}]},
            )
            db.update_subtask("T001-s1", status="done", integration_branch="fleet/t001-integration", artifacts=["docs/PROPOSAL.md"])
            db.recompute_task_status("T001")

            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T001",
                deliverable_path="docs/PROPOSAL.md",
                deliverable_name="PROPOSAL.md",
                repo_name="FW_REPO",
                profile_name="architect",
                question="Expand section 2",
                focus=True,
            )
            self.assertEqual(fw["subtask_id"], "T001-f1")
            # While followup agent is actively working on a done task, display_status is `followup_working`
            view_working = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(view_working.tasks[0]["status"], "done")
            self.assertEqual(view_working.tasks[0]["display_status"], "followup_working")
            # Worktree inherited PROPOSAL.md from fleet/t001-integration
            self.assertTrue((Path(fw["worktree"]) / "docs" / "PROPOSAL.md").exists())
            brief = (self.cfg.briefs_dir / "T001-f1.md").read_text(encoding="utf-8")
            self.assertIn("Expand section 2", brief)
            self.assertIn("PROPOSAL.md", brief)

            # Attempting to spawn a second follow-up on the same task reuses & focuses the existing one
            fw2 = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T001",
                deliverable_path="docs/PROPOSAL.md",
                deliverable_name="PROPOSAL.md",
                repo_name="FW_REPO",
                profile_name="architect",
                question="Another question",
                focus=True,
            )
            self.assertTrue(fw2.get("reused"))
            self.assertEqual(fw2["subtask_id"], "T001-f1")

            # Simulate agent finished replying (Herdr status = done) for > 20s waiting for user's next turn
            for ag in herdr._snap["agents"]:
                if ag["name"] == fw["agent_name"]:
                    ag["agent_status"] = "done"
            db.update_subtask("T001-f1", started_at="2026-12-08T01:00:00Z")

            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            # Must NOT trigger false stalled alert; preserves real Herdr done/idle state and exposes active_followup
            self.assertEqual(view.alerts, [])
            self.assertEqual(view.done, 1)
            self.assertEqual(view.blocked, 0)
            self.assertEqual(view.agents[0]["role"], "followup")
            self.assertEqual(view.agents[0]["display_status"], "done")
            self.assertEqual(view.tasks[0]["status"], "done")  # core task stays done
            self.assertEqual(view.tasks[0]["display_status"], "followup_idle")
            self.assertEqual(view.tasks[0]["counts"]["active_followups"], 1)
            self.assertEqual(view.tasks[0]["assigned_agents"], 1)
            self.assertEqual(view.tasks[0]["active_followup"]["agent_name"], fw["agent_name"])

            # Closing the pane directly in Herdr marks follow-up done (not stalled) and lets cleanup remove worktree
            herdr._snap["panes"] = []
            herdr._snap["agents"] = []
            view_after_close = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(view_after_close.alerts, [])
            self.assertEqual(db.get_subtask("T001-f1")["status"], "done")
            self.assertIsNone(view_after_close.tasks[0]["active_followup"])

            # Cleanup --all-done sweeps the exited follow-up's leftover worktree
            from herdr_fleet.orchestrator import cleanup_subtasks
            cleaned = cleanup_subtasks(self.cfg, db, herdr, all_done=True)  # type: ignore[arg-type]
            self.assertTrue(any(c["subtask_id"] == "T001-f1" for c in cleaned))
            self.assertFalse(Path(fw["worktree"]).exists())

    def test_auto_reclaims_worktree_and_integration_dir_on_done(self) -> None:
        from herdr_fleet.config import RepoConfig

        repo = self.tmp_path / "reclaim_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / "base.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["RECLAIM"] = RepoConfig(name="RECLAIM", path=repo, default_base="main")
        self.cfg.worktree_root = self.tmp_path / "wts"
        wt_s1 = create_worktree(
            repo_path=repo,
            worktree_path=self.cfg.worktree_root / "T001" / "s1",
            branch="fleet/t001-s1",
            base_ref="main",
        )
        (wt_s1 / "feature.txt").write_text("hello\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(wt_s1), "add", "."], check=True)
        subprocess.run(["git", "-C", str(wt_s1), "commit", "-m", "add feature"], check=True, capture_output=True)

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Reclaim test", "RECLAIM")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Feature", "repo": "RECLAIM", "write_scope": ["feature.txt"], "profile": "architect"}]},
            )
            db.update_subtask(
                "T001-s1",
                status="running",
                branch="fleet/t001-s1",
                worktree_path=str(wt_s1),
                integration_branch="fleet/t001-integration",
                pane_id="w5:p1",
                tab_id="w5:t1",
            )
            res = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="Added feature",
                artifacts=["feature.txt"],
                auto_dispatch=False,
            )
            self.assertEqual(res["auto_removed_worktree"], str(wt_s1))
            self.assertFalse(wt_s1.exists())
            integ_wt = self.cfg.worktree_root / "_integration" / "reclaim" / "fleet-t001-integration"
            self.assertFalse(integ_wt.exists())
            # Git branch still holds the merged file cleanly!
            content = subprocess.check_output(
                ["git", "-C", str(repo), "show", "fleet/t001-integration:feature.txt"],
                text=True,
            )
            self.assertEqual(content, "hello\n")

    def test_smart_reclamation_auto_commits_archives_and_prunes_caches(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import archive_untracked_artifacts, prune_build_caches

        repo = self.tmp_path / "smart_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / ".gitignore").write_text("build/\nlocal/\n*.o\n", encoding="utf-8")
        (repo / "base.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["SMART"] = RepoConfig(name="SMART", path=repo, default_base="main")
        self.cfg.worktree_root = self.tmp_path / "wts"
        wt = create_worktree(
            repo_path=repo,
            worktree_path=self.cfg.worktree_root / "T001" / "s1",
            branch="fleet/t001-s1",
            base_ref="main",
        )
        # 1. Subagent wrote new test case file WITHOUT git committing it!
        (wt / "tests").mkdir()
        (wt / "tests" / "test_new_case.cpp").write_text("TEST_CASE(\"net\") {}\n", encoding="utf-8")
        # 2. Subagent produced untracked gitignored test report in local/T001-s1/ + heavy build/ cache
        (wt / "local" / "T001-s1").mkdir(parents=True)
        (wt / "local" / "T001-s1" / "audit_results.json").write_text('{"passed": 42}\n', encoding="utf-8")
        (wt / "build").mkdir()
        (wt / "build" / "huge.o").write_bytes(b"\x00" * 4096)

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Smart reclaim", "SMART")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Test cases", "repo": "SMART", "write_scope": ["tests/"], "profile": "fast-exec"}]},
            )
            db.update_subtask(
                "T001-s1",
                status="running",
                branch="fleet/t001-s1",
                worktree_path=str(wt),
                integration_branch="fleet/t001-integration",
                pane_id="w5:p1",
                tab_id="w5:t1",
            )
            res = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="Wrote new test case",
                artifacts=["tests/test_new_case.cpp"],
                auto_dispatch=False,
            )
            # Worktree reclaimed, BUT uncommitted test case was auto-committed & merged into git!
            self.assertFalse(wt.exists())
            merged_test = subprocess.check_output(
                ["git", "-C", str(repo), "show", "fleet/t001-integration:tests/test_new_case.cpp"],
                text=True,
            )
            self.assertIn("TEST_CASE", merged_test)

            # Untracked local/T001-s1/audit_results.json was archived to state_dir/artifacts/!
            archived = [p for p in res["subtask"]["artifacts"] if "audit_results.json" in p]
            self.assertEqual(len(archived), 1)
            self.assertEqual(Path(archived[0]).read_text(encoding="utf-8"), '{"passed": 42}\n')

        # 3. Verify oversized untracked artifacts trigger cache-only pruning (preserve_worktree=True)
        wt2 = self.tmp_path / "big_wt"
        (wt2 / "local" / "T002-s1").mkdir(parents=True)
        (wt2 / "local" / "T002-s1" / "dataset.json").write_bytes(b"x" * 1024)
        (wt2 / "build").mkdir()
        (wt2 / "build" / "temp.o").write_bytes(b"y" * 1024)
        _, preserve, _ = archive_untracked_artifacts(
            worktree_path=wt2,
            archive_dir=self.cfg.artifacts_dir,
            declared_artifacts=[],
            task_id="T002",
            subtask_id="T002-s1",
            max_total_bytes=512,  # force exceed cap
        )
        self.assertTrue(preserve)
        pruned = prune_build_caches(wt2)
        self.assertIn("build", pruned)
        self.assertFalse((wt2 / "build").exists())
        self.assertTrue((wt2 / "local" / "T002-s1" / "dataset.json").exists())

    def test_auto_dispatch_tick_and_cross_process_lock(self) -> None:
        from herdr_fleet.orchestrator import _dispatch_file_lock, run_auto_dispatch_tick

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            # Task created in planning without planner yet -> auto-dispatch tick should launch planner
            db.create_task("Auto patrol task", "core-app", "auto start planner")

        # 1. While another process holds dispatch.lock, tick skips cleanly without racing
        with _dispatch_file_lock(self.cfg, blocking=True) as locked:
            self.assertTrue(locked)
            skipped = run_auto_dispatch_tick(self.cfg, herdr)  # type: ignore[arg-type]
            self.assertTrue(skipped["skipped"])
            self.assertEqual(len(herdr.started_agents), 0)

        # 2. Once lock is free, tick automatically launches the queued planner
        res = run_auto_dispatch_tick(self.cfg, herdr)  # type: ignore[arg-type]
        self.assertFalse(res["skipped"])
        self.assertEqual(len(res["planners"]), 1)
        self.assertEqual(len(herdr.started_agents), 1)

    def test_followup_does_not_lock_repo_and_dispatch_error_alerts(self) -> None:
        self.cfg.repos["svc-realm"] = RepoConfig(
            name="svc-realm",
            path=self.tmp_path / "svc-realm",
            default_base="main",
        )
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Done task with followup", "svc-realm")
            db.upsert_subtask(
                "T001-f1",
                t1["id"],
                "Followup chat",
                "svc-realm",
                write_scope=[],
                profile="architect",
                subtask_kind="followup",
            )
            db.update_subtask("T001-f1", status="verifying", agent_name="t001-f1-arch")

            t2 = db.create_task("New task on svc-realm", "svc-realm")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Audit realm", "repo": "svc-realm", "write_scope": ["docs/a.md"], "profile": "architect"}]},
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), task_id=t2["id"])
            self.assertEqual([x["id"] for x in selected], ["T002-s1"])
            self.assertEqual(held, [])

            db.add_event("dispatch_error", "Failed to dispatch T002-s1: agent_not_ready", task_id=t2["id"], subtask_id="T002-s1")
            alert_view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertTrue(any(a["subtask_id"] == "T002-s1" and a["kind"] == "dispatch_error" for a in alert_view.alerts))

            db.add_event("subtask_dispatched", "Started T002-s1", task_id=t2["id"], subtask_id="T002-s1")
            cleared_view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertFalse(any(a["subtask_id"] == "T002-s1" for a in cleared_view.alerts))

    def test_build_lock_runs_command(self) -> None:
        rc = run_with_build_lock(self.cfg.locks_dir, "core-app", [sys.executable, "-c", "print('ok')"])
        self.assertEqual(rc, 0)

    def test_dispatch_ready_non_dry_run_creates_and_reuses_workspace(self) -> None:
        from herdr_fleet.config import RepoConfig

        repo = self.tmp_path / "dispatch_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / "README.md").write_text("init\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["DISP"] = RepoConfig(name="DISP", path=repo, default_base="main")
        self.cfg.worktree_root = self.tmp_path / "wts"
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Dispatch regression", "DISP")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Module A",
                            "repo": "DISP",
                            "write_scope": ["src/a.py"],
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": "Module B",
                            "repo": "DISP",
                            "write_scope": ["src/b.py"],
                            "profile": "fast-exec",
                        },
                    ]
                },
            )
            res = dispatch_ready(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                task_id=t["id"],
                dry_run=False,
            )
            self.assertFalse(res["dry_run"])
            self.assertEqual(res["errors"], [])
            self.assertEqual([item["subtask_id"] for item in res["launched"]], ["T001-s1", "T001-s2"])
            self.assertEqual(len(herdr.started_agents), 2)
            # First subtask creates task workspace, second reuses it as a new tab
            self.assertEqual(len(herdr._snap["workspaces"]), 1)
            ws_id = herdr._snap["workspaces"][0]["workspace_id"]
            sub1 = db.get_subtask("T001-s1")
            sub2 = db.get_subtask("T001-s2")
            assert sub1 and sub2
            self.assertEqual(sub1["status"], "running")
            self.assertEqual(sub2["status"], "running")
            self.assertEqual(sub1["workspace_id"], ws_id)
            self.assertEqual(sub2["workspace_id"], ws_id)
            self.assertTrue(Path(sub1["worktree_path"]).is_dir())
            self.assertTrue(Path(sub2["worktree_path"]).is_dir())

    def test_codex_profiles_and_auth_pools_config(self) -> None:
        expected_pools = {
            "primary-cli": 20,
            "codex-account": 6,
            "openai-api": 20,
            "fast-api": 40,
        }
        for pool_name, cap in expected_pools.items():
            self.assertIn(pool_name, self.cfg.auth_pools)
            self.assertEqual(self.cfg.auth_pools[pool_name].max_concurrent, cap)

        expected_profiles = {
            "architect": ("primary-cli", "hard-think", None),
            "think-pro": ("codex-account", "think", "/.codex"),
            "think-pro-api": ("openai-api", "think", "/.codex-api"),
            "think-lite": ("codex-account", "think", "/.codex"),
            "think-lite-api": ("openai-api", "think", "/.codex-api"),
            "fast-exec": ("fast-api", "exec", "/.codex-fast"),
        }
        for prof_name, (pool_name, tier, codex_suffix) in expected_profiles.items():
            self.assertIn(prof_name, self.cfg.profiles)
            prof = self.cfg.profiles[prof_name]
            self.assertEqual(prof.auth_pool, pool_name)
            self.assertEqual(prof.tier, tier)
            if codex_suffix is None:
                self.assertNotIn("CODEX_HOME", prof.env)
            else:
                self.assertTrue(
                    prof.env.get("CODEX_HOME", "").endswith(codex_suffix),
                    f"{prof_name} CODEX_HOME={prof.env.get('CODEX_HOME')!r} should end with {codex_suffix!r}",
                )

        # Codex think profiles must never steal fast-exec spillover slots
        for prof_name in ("think-pro", "think-pro-api", "think-lite", "think-lite-api"):
            self.assertNotIn("fast-exec", self.cfg.profiles[prof_name].spillover_from)

        # When fast-exec and architect/architect-fast are at cap, fast-exec must NOT spill into think-*
        self.cfg.profiles["fast-exec"].max_concurrent = 1
        self.cfg.profiles["architect"].max_concurrent = 0
        self.cfg.profiles["architect-fast"].max_concurrent = 0
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("No codex spillover", "CROSS")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Exec 1", "repo": "core-app", "write_scope": ["a.cpp"], "profile": "fast-exec"},
                        {"id": "s2", "title": "Exec 2", "repo": "backend-svc", "write_scope": ["b.rs"], "profile": "fast-exec"},
                    ]
                },
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual([s["id"] for s in selected], ["T001-s1"])
            self.assertEqual(selected[0]["_effective_profile"], "fast-exec")
            self.assertEqual(len(held), 1)
            self.assertEqual(held[0][0], "T001-s2")

    def test_codex_account_api_least_loaded_balance(self) -> None:
        # Part 1: Batch of 6 think-pro subtasks balances across codex-account and openai-api
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Balance think-pro batch", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": f"s{i}",
                            "title": f"Think {i}",
                            "repo": "core-app",
                            "write_scope": [f"src/mod_{i}.cpp"],
                            "profile": "think-pro",
                        }
                        for i in range(1, 7)
                    ]
                },
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual(held, [])
            self.assertEqual(len(selected), 6)
            assigned = [s["_effective_profile"] for s in selected]
            self.assertIn("think-pro", assigned)
            self.assertIn("think-pro-api", assigned)
            self.assertLessEqual(assigned.count("think-pro"), self.cfg.profiles["think-pro"].max_concurrent)
            self.assertLessEqual(assigned.count("think-pro"), self.cfg.auth_pools["codex-account"].max_concurrent)

        # Part 2: Shared codex-account cap is enforced across mixed think-pro + think-lite subtasks
        self.cfg.auth_pools["codex-account"].max_concurrent = 2
        with FleetDB(self.cfg.db_path) as db:
            t2 = db.create_task("Shared pool cap", "core-app")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "P1", "repo": "core-app", "write_scope": ["a1.cpp"], "profile": "think-pro"},
                        {"id": "s2", "title": "P2", "repo": "core-app", "write_scope": ["a2.cpp"], "profile": "think-pro"},
                        {"id": "s3", "title": "P3", "repo": "core-app", "write_scope": ["a3.cpp"], "profile": "think-pro"},
                        {"id": "s4", "title": "L1", "repo": "core-app", "write_scope": ["s1.cpp"], "profile": "think-lite"},
                        {"id": "s5", "title": "L2", "repo": "core-app", "write_scope": ["s2.cpp"], "profile": "think-lite"},
                        {"id": "s6", "title": "L3", "repo": "core-app", "write_scope": ["s3.cpp"], "profile": "think-lite"},
                    ]
                },
            )
            selected2, held2 = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), task_id=t2["id"])
            self.assertEqual(held2, [])
            self.assertEqual(len(selected2), 6)
            acct_used = sum(
                1 for s in selected2 if self.cfg.profiles[s["_effective_profile"]].auth_pool == "codex-account"
            )
            api_used = sum(
                1 for s in selected2 if self.cfg.profiles[s["_effective_profile"]].auth_pool == "openai-api"
            )
            self.assertLessEqual(acct_used, 2)
            self.assertGreaterEqual(api_used, 4)

        # Part 3: When codex-account max_concurrent is 0, all codex tasks route cleanly to openai-api
        self.cfg.auth_pools["codex-account"].max_concurrent = 0
        with FleetDB(self.cfg.db_path) as db:
            t3 = db.create_task("Zero account cap", "core-app")
            apply_plan(
                self.cfg,
                db,
                t3["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Pro", "repo": "core-app", "write_scope": ["z1.cpp"], "profile": "think-pro"},
                        {"id": "s2", "title": "Lite", "repo": "core-app", "write_scope": ["z2.cpp"], "profile": "think-lite"},
                    ]
                },
            )
            selected3, held3 = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), task_id=t3["id"])
            self.assertEqual(held3, [])
            self.assertEqual(
                [s["_effective_profile"] for s in selected3],
                ["think-pro-api", "think-lite-api"],
            )

    def test_auth_pool_cooldown_auto_failover(self) -> None:
        self.assertIn("配额不足", detect_pane_error("You've hit your usage limit. Try again in 4 hours."))
        self.assertIn("API 限流", detect_pane_error("429 Too Many Requests: rate limit exceeded"))

        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w6", "label": "T001-cdx"}],
                "panes": [{"pane_id": "w6:p1", "workspace_id": "w6"}],
                "agents": [
                    {
                        "name": "t001-s1-codex-pro",
                        "pane_id": "w6:p1",
                        "workspace_id": "w6",
                        "agent": "codex",
                        "agent_status": "idle",
                    }
                ],
            }
        )
        herdr.pane_outputs["w6:p1"] = (
            "■ You've hit your usage limit (429 Too Many Requests). Please try again later.\n"
            "› Ask Codex to do anything"
        )

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Codex failover", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Hit limit", "repo": "core-app", "write_scope": ["a.cpp"], "profile": "think-pro"},
                        {"id": "s2", "title": "New Pro 1", "repo": "core-app", "write_scope": ["b.cpp"], "profile": "think-pro"},
                        {"id": "s3", "title": "New Lite 1", "repo": "core-app", "write_scope": ["c.cpp"], "profile": "think-lite"},
                        {"id": "s4", "title": "New Pro 2", "repo": "core-app", "write_scope": ["d.cpp"], "profile": "think-pro"},
                    ]
                },
            )
            db.update_subtask(
                "T001-s1",
                status="running",
                assigned_profile="think-pro",
                agent_name="t001-s1-codex-pro",
                pane_id="w6:p1",
                workspace_id="w6",
            )

            # Sync detects quota/429 error and puts codex-account pool into cooldown
            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertTrue(view.auth_pools["codex-account"]["in_cooldown"])
            self.assertGreater(view.auth_pools["codex-account"]["cooldown_remaining_sec"], 0)
            self.assertGreaterEqual(view.auth_pools["codex-account"]["error_count"], 1)
            self.assertTrue(db.get_pool_states()["codex-account"]["in_cooldown"])
            events = db.recent_events(limit=10, task_id=t["id"])
            self.assertTrue(any(ev["kind"] == "auth_pool_cooldown" for ev in events))

            # While codex-account is cooling down, ALL new think-pro & think-lite route to openai-api
            selected_cd, held_cd = select_dispatchable_subtasks(
                self.cfg,
                db.list_subtasks(),
                pool_states=db.get_pool_states(),
                profile_usage=db.get_profile_usage(),
            )
            self.assertEqual(held_cd, [])
            routed_cd = {s["id"]: s["_effective_profile"] for s in selected_cd}
            self.assertEqual(
                routed_cd,
                {
                    "T001-s2": "think-pro-api",
                    "T001-s3": "think-lite-api",
                    "T001-s4": "think-pro-api",
                },
            )

            # Clearing cooldown restores balanced routing across codex-account and openai-api
            cleared = db.clear_pool_cooldown("codex-account")
            self.assertEqual(cleared, 1)
            self.assertFalse(db.get_pool_states()["codex-account"]["in_cooldown"])
            db.update_subtask("T001-s1", status="done")

            selected_rec, held_rec = select_dispatchable_subtasks(
                self.cfg,
                db.list_subtasks(),
                pool_states=db.get_pool_states(),
                profile_usage=db.get_profile_usage(),
            )
            self.assertEqual(held_rec, [])
            rec_profiles = [s["_effective_profile"] for s in selected_rec]
            self.assertTrue(
                any(self.cfg.profiles[p].auth_pool == "codex-account" for p in rec_profiles),
                f"Expected codex-account to resume balancing after cooldown clear, got {rec_profiles}",
            )
            self.assertTrue(
                any(self.cfg.profiles[p].auth_pool == "openai-api" for p in rec_profiles),
                f"Expected openai-api to participate in balancing, got {rec_profiles}",
            )

    def test_difficulty_aware_planner_routing(self) -> None:
        from unittest import mock as _mock
        from herdr_fleet import cli as _cli

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            # 1. Cross-repo task defaults to architect planner
            cross_task = {"repo": "CROSS", "title": "Sync engine and backend", "description": "Align schema"}
            self.assertEqual(choose_planner_profile(self.cfg, cross_task, db=db), "architect")

            # 2. Single-repo task with architecture/refactor keyword defaults to architect planner
            hard_single = {"repo": "core-app", "title": "核心协议架构重构", "description": "调整模块边界"}
            self.assertEqual(choose_planner_profile(self.cfg, hard_single, db=db), "architect")

            # 3. Simple single-repo task defaults to think-pro and balances to think-pro-api
            simple_1 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Fix typo in logger",
                repo="core-app",
                description="Fix minor typo in log output",
                mode="planner",
            )
            self.assertEqual(herdr.started_agents[0]["kind"], "codex")
            self.assertIn("o3", herdr.started_agents[0]["args"])
            self.assertIn("codex-pro", simple_1["planner_agent_name"])
            pane_meta = [m for m in herdr.metadata_calls if m[0] == "pane"]
            self.assertEqual(pane_meta[-1][2]["tokens"]["profile"], "think-pro")

            simple_2 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Add helper unit test",
                repo="core-app",
                description="Cover edge case in helper",
                mode="planner",
            )
            self.assertEqual(herdr.started_agents[1]["kind"], "codex")
            self.assertIn("o3", herdr.started_agents[1]["args"])
            self.assertEqual(simple_2["planner_agent_name"], make_agent_name(simple_2["id"], "plan", "codex-pro-api"))
            pane_meta = [m for m in herdr.metadata_calls if m[0] == "pane"]
            self.assertEqual(pane_meta[-1][2]["tokens"]["profile"], "think-pro-api")

            # 4. Explicit planner_profile override via submit_task
            explicit_lite = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Cross-repo quick doc sync",
                repo="CROSS",
                description="Update README links",
                mode="planner",
                planner_profile="think-lite",
            )
            self.assertEqual(herdr.started_agents[2]["kind"], "codex")
            self.assertIn("gpt-5-mini", herdr.started_agents[2]["args"])
            self.assertIn("codex-lite", explicit_lite["planner_agent_name"])
            pane_meta = [m for m in herdr.metadata_calls if m[0] == "pane"]
            self.assertEqual(pane_meta[-1][2]["tokens"]["profile"], "think-lite")

            # 5. Explicit --planner-profile CLI flag overrides simple task to architect
            import io as _io
            from contextlib import redirect_stdout as _redirect_stdout

            buf = _io.StringIO()
            with (
                _mock.patch.object(_cli, "load_config", return_value=self.cfg),
                _mock.patch.object(_cli, "HerdrClient", return_value=herdr),
                _redirect_stdout(buf),
            ):
                rc = _cli.main(
                    [
                        "submit",
                        "--repo",
                        "core-app",
                        "--title",
                        "Simple CLI override",
                        "--planner-profile",
                        "architect",
                        "Tiny change",
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(herdr.started_agents[3]["kind"], "agy")
            self.assertIn("gemini-2.5-pro", herdr.started_agents[3]["args"])

    def test_web_and_cli_auth_pools_visibility(self) -> None:
        import io as _io
        import json as _json
        import threading as _threading
        import urllib.request as _req
        from contextlib import redirect_stdout as _redirect_stdout
        from unittest import mock as _mock
        from herdr_fleet import cli as _cli

        with FleetDB(self.cfg.db_path) as db:
            db.record_dispatch("think-pro-api", "openai-api")
            db.record_pool_cooldown(
                "codex-account",
                reason="API 限流: 429 Too Many Requests",
                cooldown_sec=600,
            )

        herdr = FakeHerdrClient()
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            # 1. GET /api/state exposes auth_pools & profiles
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                state = _json.loads(resp.read().decode("utf-8"))
            pools_by_name = {p["name"]: p for p in state["auth_pools"]}
            self.assertTrue(
                {"primary-cli", "codex-account", "openai-api", "fast-api"}.issubset(pools_by_name.keys())
            )
            self.assertTrue(pools_by_name["codex-account"]["in_cooldown"])
            self.assertGreater(pools_by_name["codex-account"]["cooldown_remaining_sec"], 0)
            self.assertEqual(pools_by_name["openai-api"]["dispatch_count"], 1)

            profiles_by_name = {p["name"]: p for p in state["profiles"]}
            self.assertTrue(
                {"architect", "think-pro", "think-pro-api", "think-lite", "think-lite-api", "fast-exec"}.issubset(
                    profiles_by_name.keys()
                )
            )
            self.assertEqual(profiles_by_name["think-pro-api"]["dispatch_count"], 1)
            self.assertEqual(profiles_by_name["think-pro"]["auth_pool"], "codex-account")

            # 2. POST /api/pool/reset-cooldown clears cooldown cleanly
            reset_req = _req.Request(
                f"http://127.0.0.1:{port}/api/pool/reset-cooldown",
                data=_json.dumps({"pool": "codex-account"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(reset_req, timeout=3) as resp:
                reset_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(reset_res["ok"])
            self.assertEqual(reset_res["pool"], "codex-account")
            self.assertEqual(reset_res["cleared"], 1)
            self.assertFalse(reset_res["pool_states"]["codex-account"]["in_cooldown"])

            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                state_after = _json.loads(resp.read().decode("utf-8"))
            pools_after = {p["name"]: p for p in state_after["auth_pools"]}
            self.assertFalse(pools_after["codex-account"]["in_cooldown"])
            self.assertEqual(pools_after["codex-account"]["cooldown_remaining_sec"], 0)
        finally:
            srv.shutdown()
            srv.server_close()

        # 3. CLI `herdr-fleet profiles --json` outputs complete auth_pools + profiles structure
        buf = _io.StringIO()
        with (
            _mock.patch.object(_cli, "load_config", return_value=self.cfg),
            _mock.patch.object(_cli, "HerdrClient", return_value=herdr),
            _redirect_stdout(buf),
        ):
            rc = _cli.main(["profiles", "--json"])
        self.assertEqual(rc, 0)
        cli_data = _json.loads(buf.getvalue())
        self.assertEqual(cli_data["planner_profile"], "architect")
        self.assertEqual(cli_data["simple_planner_profile"], "think-pro")
        cli_pools = {p["name"] for p in cli_data["auth_pools"]}
        cli_profiles = {p["name"] for p in cli_data["profiles"]}
        self.assertTrue({"primary-cli", "codex-account", "openai-api", "fast-api"}.issubset(cli_pools))
        self.assertTrue(
            {"architect", "think-pro", "think-pro-api", "think-lite", "think-lite-api", "fast-exec"}.issubset(
                cli_profiles
            )
        )

    def test_merge_push_detection_spawn_and_report_lifecycle(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import inspect_task_repo_changes
        from herdr_fleet.orchestrator import spawn_merge_push_agent

        bare_remote = self.tmp_path / "origin.git"
        repo_dir = self.tmp_path / "core-app"
        subprocess.run(["git", "init", "--bare", str(bare_remote)], check=True, capture_output=True)
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("hello\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "remote", "add", "origin", str(bare_remote)], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "push", "-u", "origin", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "branch", "dev", "main"], check=True, capture_output=True)

        self.cfg.repos["core-app"] = RepoConfig(
            name="core-app",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            # Task 1: Done task WITHOUT any repo changes
            t1 = db.create_task("Read-only research", "core-app")
            apply_plan(
                self.cfg,
                db,
                t1["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Read docs",
                            "repo": "core-app",
                            "write_scope": ["docs/"],
                            "profile": "architect",
                        }
                    ]
                },
            )
            db.update_subtask("T001-s1", status="done", summary="No code modified")
            db.recompute_task_status("T001")

            # Task 2: Done task WITH repo code changes on integration branch
            t2 = db.create_task("Add feature module", "core-app")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Implement feature",
                            "repo": "core-app",
                            "write_scope": ["src/feature.cpp"],
                            "profile": "fast-exec",
                        }
                    ]
                },
            )
            wt_sub = self.cfg.worktree_root / "T002" / "s1"
            create_worktree(
                repo_path=repo_dir,
                worktree_path=wt_sub,
                branch="fleet/t002-s1",
                base_ref="main",
            )
            (wt_sub / "src").mkdir(parents=True, exist_ok=True)
            (wt_sub / "src" / "feature.cpp").write_text("int answer() { return 42; }\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt_sub), "add", "src/feature.cpp"], check=True)
            subprocess.run(["git", "-C", str(wt_sub), "commit", "-m", "feat: add answer"], check=True, capture_output=True)
            db.update_subtask(
                "T002-s1",
                branch="fleet/t002-s1",
                worktree_path=str(wt_sub),
                integration_branch="fleet/t002-integration",
                status="running",
            )
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T002-s1",
                status="done",
                summary="Implemented answer()",
                artifacts=["src/feature.cpp"],
                auto_dispatch=False,
            )

            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            tasks_by_id = {t["id"]: t for t in view.tasks}
            self.assertFalse(tasks_by_id["T001"]["has_repo_changes"])
            self.assertTrue(tasks_by_id["T002"]["has_repo_changes"])
            self.assertEqual(tasks_by_id["T002"]["changed_repos"], ["core-app"])

            infos = inspect_task_repo_changes(self.cfg.repos, "T002", db.list_subtasks("T002"), include_branches=True)
            self.assertEqual(len(infos), 1)
            self.assertEqual(infos[0]["source_branch"], "fleet/t002-integration")
            self.assertEqual(infos[0]["default_target_branch"], "main")
            self.assertIn("main", infos[0]["branches"])
            self.assertIn("dev", infos[0]["branches"])
            self.assertTrue(all(not b.startswith("fleet/") for b in infos[0]["branches"]))

        # Verify HTTP info & launch endpoints while `main` is checked out in main repo
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _req.urlopen(f"http://127.0.0.1:{port}/api/task/merge-push/info?task_id=T002", timeout=5) as resp:
                info_payload = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(info_payload["ok"])
            self.assertEqual(len(info_payload["repos"]), 1)
            self.assertEqual(info_payload["repos"][0]["default_remote"], "origin")
            self.assertEqual(info_payload["repos"][0]["commits_count"], 1)

            mp_req = _req.Request(
                f"http://127.0.0.1:{port}/api/task/merge-push",
                data=_json.dumps(
                    {
                        "task_id": "T002",
                        "targets": [
                            {
                                "repo": "core-app",
                                "target_branch": "main",
                                "remote": "origin",
                            }
                        ],
                        "profile": "architect",
                        "note": "解决冲突后推送 main",
                        "focus": True,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(mp_req, timeout=5) as resp:
                mp_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(mp_res["ok"])
            launched = mp_res["result"]["launched"]
            self.assertEqual(len(launched), 1)
            mp_sid = launched[0]["subtask_id"]
            mp_wt = Path(launched[0]["worktree"])
            self.assertEqual(mp_sid, "T002-mp1")
            self.assertTrue(mp_wt.exists())

            brief_file = self.cfg.state_dir / "briefs" / f"{mp_sid}.md"
            brief_txt = brief_file.read_text(encoding="utf-8")
            self.assertIn("fleet/t002-integration", brief_txt)
            self.assertIn("git push origin HEAD:refs/heads/main", brief_txt)
            self.assertIn("解决冲突后推送 main", brief_txt)

            # Parent task remains `done` and `/api/state` exposes `active_merge_push`
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=5) as resp:
                state_now = _json.loads(resp.read().decode("utf-8"))
            t2_state = {t["id"]: t for t in state_now["tasks"]}["T002"]
            self.assertEqual(t2_state["status"], "done")
            self.assertEqual(t2_state["counts"]["total"], 1)
            self.assertIsNotNone(t2_state["active_merge_push"])
            self.assertEqual(t2_state["active_merge_push"]["subtask_id"], mp_sid)
        finally:
            srv.shutdown()
            srv.server_close()

        # Re-triggering while active reuses & focuses existing agent
        with FleetDB(self.cfg.db_path) as db:
            dup = spawn_merge_push_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T002",
                repo_name="core-app",
                target_branch="main",
                remote="origin",
            )
            self.assertEqual(len(dup["launched"]), 0)
            self.assertEqual(len(dup["reused"]), 1)
            self.assertEqual(dup["reused"][0]["subtask_id"], mp_sid)

            # Reporting merge_push done skips integration merge and auto-reclaims tab & worktree
            rep = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=mp_sid,
                status="done",
                summary="Merged fleet/t002-integration into main and pushed",
                artifacts=["main"],
                auto_dispatch=False,
            )
            self.assertEqual(rep["merge"], "")
            self.assertFalse(mp_wt.exists())
            self.assertIn(launched[0]["tab_id"], herdr.closed_tabs)

    def test_temp_commit_file_filter_and_merge_push_exclusions(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import (
            auto_commit_pending_work,
            classify_commit_file,
            inspect_task_repo_changes,
        )
        from herdr_fleet.orchestrator import spawn_merge_push_agent

        # 1. Classifier accuracy: exclude temp/scratch/debug/task-report, keep real code & tests
        should_exclude = [
            "local/T008-s1/verify.sh",
            "tmp/debug_dump.json",
            "tmp_verify.py",
            "test_tmp_sync.py",
            "repro_join_bug.py",
            "probe_realm.sh",
            "debug_trace.log",
            "docs/t007_android_join_rca/01_rca.md",
            "t009_quick_check.py",
            "src/client_debug.cpp",
            ".DS_Store",
        ]
        for p in should_exclude:
            excl, reason = classify_commit_file(p)
            self.assertTrue(excl, f"Expected excluded: {p}")
            self.assertTrue(bool(reason))

        should_keep = [
            "src/engine/network/session_service.cpp",
            "tests/contracts/modules/network/session.cpp",
            "tests/e2e_proxy.rs",
            "tests/test_export_receipt.py",
            "tools/test_native_behavior.py",
            "crates/app-api/tests/accounts.rs",
            "docs/architecture.md",
        ]
        for p in should_keep:
            excl, _ = classify_commit_file(p)
            self.assertFalse(excl, f"Expected kept: {p}")

        # 2. auto_commit_pending_work skips temp files while committing real source files
        repo_dir = self.tmp_path / "FILTER_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)

        wt = self.cfg.worktree_root / "T001" / "s1"
        create_worktree(repo_path=repo_dir, worktree_path=wt, branch="fleet/t001-s1", base_ref="main")
        (wt / "src").mkdir(parents=True, exist_ok=True)
        (wt / "src" / "real.rs").write_text("pub fn ok() -> bool { true }\n", encoding="utf-8")
        (wt / "tmp_test_runner.py").write_text("print('scratch')\n", encoding="utf-8")
        (wt / "local" / "T001-s1").mkdir(parents=True, exist_ok=True)
        (wt / "local" / "T001-s1" / "run.log").write_text("log\n", encoding="utf-8")

        committed, sha, n_files = auto_commit_pending_work(wt, "T001-s1", "add real code")
        self.assertTrue(committed)
        self.assertTrue(bool(sha))
        self.assertEqual(n_files, 1)
        committed_files = subprocess.run(
            ["git", "-C", str(wt), "diff", "--name-only", "main..HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.splitlines()
        self.assertEqual(committed_files, ["src/real.rs"])

        # 3. If a temp file WAS manually committed into a branch, inspect + merge-push auto-excludes it
        (wt / "repro_bug.py").write_text("print('repro')\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(wt), "add", "repro_bug.py"], check=True)
        subprocess.run(["git", "-C", str(wt), "commit", "-m", "accidental repro script"], check=True, capture_output=True)

        self.cfg.repos["FILTER_REPO"] = RepoConfig(
            name="FILTER_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Filter test", "FILTER_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Impl",
                            "repo": "FILTER_REPO",
                            "write_scope": ["src/real.rs"],
                            "profile": "architect",
                        }
                    ]
                },
            )
            db.update_subtask(
                "T001-s1",
                branch="fleet/t001-s1",
                worktree_path=str(wt),
                integration_branch="fleet/t001-integration",
                status="running",
            )
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="done",
                auto_dispatch=False,
            )

            infos = inspect_task_repo_changes(
                self.cfg.repos, "T001", db.list_subtasks("T001"), include_branches=True
            )
            self.assertEqual(len(infos), 1)
            self.assertEqual(infos[0]["auto_excluded_count"], 1)
            fi_map = {x["path"]: x for x in infos[0]["file_items"]}
            self.assertFalse(fi_map["src/real.rs"]["auto_excluded"])
            self.assertTrue(fi_map["repro_bug.py"]["auto_excluded"])

            mp = spawn_merge_push_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T001",
                repo_name="FILTER_REPO",
                target_branch="main",
                focus=False,
            )
            mp_sid = mp["launched"][0]["subtask_id"]
            brief_txt = (self.cfg.state_dir / "briefs" / f"{mp_sid}.md").read_text(encoding="utf-8")
            self.assertIn("已自动筛除/用户取消勾选的文件", brief_txt)
            self.assertIn("`repro_bug.py`", brief_txt)

    def test_already_pushed_or_temp_only_tasks_hide_merge_push_button(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import invalidate_repo_changes_cache

        bare_remote = self.tmp_path / "pushed_origin.git"
        repo_dir = self.tmp_path / "PUSHED_REPO"
        subprocess.run(["git", "init", "--bare", str(bare_remote)], check=True, capture_output=True)
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "remote", "add", "origin", str(bare_remote)], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "push", "-u", "origin", "main"], check=True, capture_output=True)

        self.cfg.repos["PUSHED_REPO"] = RepoConfig(
            name="PUSHED_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            # Case A: Committed on integration branch & pushed to origin/main (even though local main was NOT pulled)
            t1 = db.create_task("Pushed to origin only", "PUSHED_REPO")
            apply_plan(
                self.cfg,
                db,
                t1["id"],
                {"subtasks": [{"id": "s1", "title": "Impl A", "repo": "PUSHED_REPO", "write_scope": ["a.txt"], "profile": "architect"}]},
            )
            wt1 = self.cfg.worktree_root / "T001" / "s1"
            create_worktree(repo_path=repo_dir, worktree_path=wt1, branch="fleet/t001-s1", base_ref="main")
            (wt1 / "a.txt").write_text("hello A\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt1), "add", "a.txt"], check=True)
            subprocess.run(["git", "-C", str(wt1), "commit", "-m", "feat A"], check=True, capture_output=True)
            db.update_subtask("T001-s1", branch="fleet/t001-s1", worktree_path=str(wt1), integration_branch="fleet/t001-integration", status="running")
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s1", status="done", summary="done A", auto_dispatch=False)  # type: ignore[arg-type]

            # Before pushing to origin/main -> has_repo_changes is True
            invalidate_repo_changes_cache()
            v_before = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t1_before = {t["id"]: t for t in v_before.tasks}["T001"]
            self.assertTrue(t1_before["has_repo_changes"])
            self.assertEqual(t1_before["repo_delivery"]["state"], "pending_push")

            # Push fleet/t001-integration directly to origin/main WITHOUT fast-forwarding local main
            subprocess.run(["git", "-C", str(repo_dir), "push", "origin", "fleet/t001-integration:refs/heads/main"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo_dir), "fetch", "origin"], check=True, capture_output=True)
            invalidate_repo_changes_cache()
            v_after_push = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t1_after = {t["id"]: t for t in v_after_push.tasks}["T001"]
            self.assertFalse(t1_after["has_repo_changes"])
            self.assertEqual(t1_after["repo_delivery"]["state"], "pushed")
            self.assertEqual(t1_after["repo_delivery"]["target_branch"], "main")

            # Case B: Branch contains ONLY auto-excluded task report docs -> has_repo_changes is False
            t2 = db.create_task("Report only task", "PUSHED_REPO")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Audit", "repo": "PUSHED_REPO", "write_scope": ["docs/"], "profile": "architect"}]},
            )
            wt2 = self.cfg.worktree_root / "T002" / "s1"
            create_worktree(repo_path=repo_dir, worktree_path=wt2, branch="fleet/t002-s1", base_ref="origin/main")
            (wt2 / "docs" / "t002_audit").mkdir(parents=True, exist_ok=True)
            (wt2 / "docs" / "t002_audit" / "REPORT.md").write_text("# report\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt2), "add", "docs/t002_audit/REPORT.md"], check=True)
            subprocess.run(["git", "-C", str(wt2), "commit", "-m", "audit report"], check=True, capture_output=True)
            db.update_subtask("T002-s1", branch="fleet/t002-s1", worktree_path=str(wt2), integration_branch="fleet/t002-integration", status="running")
            report_subtask(self.cfg, db, herdr, subtask_id="T002-s1", status="done", summary="report done", auto_dispatch=False)  # type: ignore[arg-type]

            invalidate_repo_changes_cache()
            v_rep = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t2_rep = {t["id"]: t for t in v_rep.tasks}["T002"]
            self.assertFalse(t2_rep["has_repo_changes"])
            self.assertEqual(t2_rep["repo_delivery"]["state"], "no_code_changes")

            # Case C: Squash-merged / cherry-picked content already identical on origin/main -> has_repo_changes is False
            t3 = db.create_task("Squash merged task", "PUSHED_REPO")
            apply_plan(
                self.cfg,
                db,
                t3["id"],
                {"subtasks": [{"id": "s1", "title": "Impl C", "repo": "PUSHED_REPO", "write_scope": ["c.txt"], "profile": "architect"}]},
            )
            wt3 = self.cfg.worktree_root / "T003" / "s1"
            create_worktree(repo_path=repo_dir, worktree_path=wt3, branch="fleet/t003-s1", base_ref="origin/main")
            (wt3 / "c.txt").write_text("hello C\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt3), "add", "c.txt"], check=True)
            subprocess.run(["git", "-C", str(wt3), "commit", "-m", "feat C"], check=True, capture_output=True)
            db.update_subtask("T003-s1", branch="fleet/t003-s1", worktree_path=str(wt3), integration_branch="fleet/t003-integration", status="running")
            report_subtask(self.cfg, db, herdr, subtask_id="T003-s1", status="done", summary="done C", auto_dispatch=False)  # type: ignore[arg-type]

            # Land identical c.txt on origin/main via a brand-new unrelated commit (simulating squash merge)
            wt_sq = self.cfg.worktree_root / "sq_tmp"
            create_worktree(repo_path=repo_dir, worktree_path=wt_sq, branch="fleet/sq-tmp", base_ref="origin/main")
            (wt_sq / "c.txt").write_text("hello C\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt_sq), "add", "c.txt"], check=True)
            subprocess.run(["git", "-C", str(wt_sq), "commit", "-m", "squash: feat C"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(wt_sq), "push", "origin", "HEAD:refs/heads/main"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo_dir), "fetch", "origin"], check=True, capture_output=True)

            invalidate_repo_changes_cache()
            v_sq = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t3_sq = {t["id"]: t for t in v_sq.tasks}["T003"]
            self.assertFalse(t3_sq["has_repo_changes"])
            self.assertEqual(t3_sq["repo_delivery"]["state"], "pushed")

    def test_default_config_portable_and_tilde_expansion(self) -> None:
        raw = tomllib.loads(DEFAULT_CONFIG_TOML)
        for section in ("fleet", "repos", "auth_pools", "profiles"):
            self.assertIn(section, raw)
            self.assertTrue(raw[section], f"Expected non-empty [{section}] in DEFAULT_CONFIG_TOML")

        # DEFAULT_CONFIG_TOML must stay machine-independent without hardcoded user-home paths
        abs_home_re = re.compile(r"(?:/" + r"Users/|/home/|C:\\" + r"Users\\)")
        self.assertIsNone(abs_home_re.search(DEFAULT_CONFIG_TOML))
        self.assertNotIn(str(Path.home()), DEFAULT_CONFIG_TOML)

        # Raw template uses portable ~/ paths before expansion
        self.assertTrue(str(raw["fleet"]["worktree_root"]).startswith("~/"))
        for repo_sec in raw["repos"].values():
            self.assertTrue(str(repo_sec["path"]).startswith("~/"))
            if repo_sec.get("agents_md"):
                self.assertTrue(str(repo_sec["agents_md"]).startswith("~/"))
        self.assertTrue(str(raw["repos"]["backend-svc"]["env"]["CARGO_TARGET_DIR"]).startswith("~/"))
        for pname in ("think-pro", "think-pro-api", "think-lite", "think-lite-api", "fast-exec"):
            self.assertTrue(str(raw["profiles"][pname]["env"]["CODEX_HOME"]).startswith("~/"))

        # Fresh load_config() expands all ~/ paths to current Path.home()
        fresh_cfg = load_config(
            config_path=self.tmp_path / "portable_config.toml",
            state_dir=self.tmp_path / "portable_state",
        )
        home = Path.home()
        home_prefix = str(home) + os.sep
        self.assertEqual(fresh_cfg.worktree_root, home / ".herdr" / "worktrees" / "fleet")
        self.assertNotIn("~", str(fresh_cfg.worktree_root))

        for repo in fresh_cfg.repos.values():
            self.assertTrue(repo.path.is_absolute())
            self.assertTrue(str(repo.path).startswith(home_prefix))
            self.assertNotIn("~", str(repo.path))
            if repo.agents_md:
                self.assertTrue(repo.agents_md.startswith(home_prefix))
                self.assertNotIn("~", repo.agents_md)

        self.assertEqual(
            fresh_cfg.repos["core-app"].agents_md,
            str(home / "workspace" / "core-app" / "AGENTS.md"),
        )
        self.assertEqual(
            fresh_cfg.repos["backend-svc"].agents_md,
            str(home / "workspace" / "backend-svc" / "AGENTS.md"),
        )
        self.assertEqual(
            fresh_cfg.repos["backend-svc"].env["CARGO_TARGET_DIR"],
            str(home / "workspace" / "backend-svc" / "target"),
        )

        expected_codex_homes = {
            "think-pro": home / ".codex",
            "think-pro-api": home / ".codex-api",
            "think-lite": home / ".codex",
            "think-lite-api": home / ".codex-api",
            "fast-exec": home / ".codex-fast",
        }
        for pname, expected_path in expected_codex_homes.items():
            actual = fresh_cfg.profiles[pname].env["CODEX_HOME"]
            self.assertEqual(actual, str(expected_path))
            self.assertNotIn("~", actual)

    def test_prompts_portable_and_dynamic_profile_pool_rendering(self) -> None:
        from unittest import mock as _mock
        from herdr_fleet import prompts as _prompts

        abs_home_re = re.compile(r"(?:/" + r"Users/|/home/|C:\\" + r"Users\\)")
        prompts_src = Path(_prompts.__file__).read_text(encoding="utf-8")
        self.assertIsNone(abs_home_re.search(prompts_src))

        fake_home = Path("/opt/portable-home")
        portable_cfg = load_config(
            config_path=self.tmp_path / "prompt_cfg.toml",
            state_dir=self.tmp_path / "prompt_state",
        )
        for rname, repo in portable_cfg.repos.items():
            repo.path = fake_home / "workspace" / rname
            if repo.agents_md:
                repo.agents_md = str(fake_home / "workspace" / rname / "AGENTS.md")
        # Mark one auth pool disabled to verify dynamic disabled-pool notice
        portable_cfg.auth_pools["codex-account"].max_concurrent = 0

        sample_task = {
            "id": "T042",
            "repo": "CROSS",
            "title": "Portable prompt check",
            "description": "Verify dynamic profile and auth pool sections",
            "attachments": [],
        }
        with _mock.patch.object(Path, "home", return_value=fake_home):
            coord_prompt = _prompts.build_coordinator_bootstrap_prompt(portable_cfg)
            planner_prompt = _prompts.build_planner_prompt(sample_task, portable_cfg)

        expected_skill = str(fake_home / ".agents" / "skills" / "pstack-workflow" / "SKILL.md")
        for label, rendered in (("coordinator", coord_prompt), ("planner", planner_prompt)):
            self.assertIsNone(
                abs_home_re.search(rendered),
                f"{label} prompt should not contain hardcoded personal home paths",
            )
            self.assertIn(expected_skill, rendered)
            for pname in portable_cfg.profiles:
                self.assertIn(f"`{pname}`", rendered)
            for pool_name in portable_cfg.auth_pools:
                self.assertIn(f"`{pool_name}`", rendered)
            self.assertIn("[已停用]", rendered)
            self.assertIn("已停用凭证池提示", rendered)

    def test_pause_and_resume_task_preserves_worktree_and_blocks_dispatch(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import cleanup_subtasks, pause_task, resume_task

        repo_dir = self.tmp_path / "PAUSE_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["PAUSE_REPO"] = RepoConfig(
            name="PAUSE_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Pauseable feature", "PAUSE_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Part 1", "repo": "PAUSE_REPO", "write_scope": ["a.txt"], "profile": "architect"},
                        {"id": "s2", "title": "Part 2", "repo": "PAUSE_REPO", "write_scope": ["b.txt"], "depends_on": ["s1"], "profile": "architect"},
                        {"id": "s3", "title": "Part 3", "repo": "PAUSE_REPO", "write_scope": ["c.txt"], "profile": "architect"},
                    ]
                },
            )
            # Launch only s1 first
            disp1 = dispatch_ready(self.cfg, db, herdr, task_id="T001", max_workers=1)  # type: ignore[arg-type]
            self.assertEqual([x["subtask_id"] for x in disp1["launched"]], ["T001-s1"])
            s1_wt = Path(disp1["launched"][0]["worktree"])
            s1_tab = db.get_subtask("T001-s1")["tab_id"]  # type: ignore[index]
            # Write uncommitted progress in s1's worktree
            (s1_wt / "wip.txt").write_text("in-progress work\n", encoding="utf-8")

        # Pause & resume through live HTTP endpoints
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            def _post(path: str, payload: dict) -> dict:
                req = _req.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=_json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with _req.urlopen(req, timeout=5) as resp:
                    return _json.loads(resp.read().decode("utf-8"))

            pause_res = _post("/api/task/pause", {"task_id": "T001"})
            self.assertTrue(pause_res["ok"])
            self.assertEqual(pause_res["result"]["status"], "paused")
            self.assertEqual(pause_res["result"]["paused_subtasks"], ["T001-s1"])
            self.assertIn(s1_tab, herdr.closed_tabs)
            # Worktree and uncommitted edits MUST stay intact
            self.assertTrue((s1_wt / "wip.txt").exists())

            # Remove closed pane from FakeHerdrClient snapshot to mirror real Herdr
            herdr._snap["panes"] = []
            herdr._snap["agents"] = []

            # State remains paused, not counted in active_tasks, and dispatch holds s3
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=5) as resp:
                st = _json.loads(resp.read().decode("utf-8"))
            self.assertEqual(st["summary"]["active_tasks"], 0)
            t1_view = {x["id"]: x for x in st["tasks"]}["T001"]
            self.assertEqual(t1_view["status"], "paused")
            self.assertEqual(t1_view["display_status"], "paused")

            with FleetDB(self.cfg.db_path) as db:
                disp_while_paused = dispatch_ready(self.cfg, db, herdr)  # type: ignore[arg-type]
                self.assertEqual(disp_while_paused["launched"], [])
                self.assertIn(("T001-s3", "task paused"), disp_while_paused["held"])
                # cleanup --all-done must NEVER delete a paused subtask's worktree
                cleaned = cleanup_subtasks(self.cfg, db, herdr, all_done=True)  # type: ignore[arg-type]
                self.assertEqual(cleaned, [])
                self.assertTrue((s1_wt / "wip.txt").exists())

            # Resume task -> re-dispatches s1 & s3 and preserves wip.txt in s1's worktree
            resume_res = _post("/api/task/resume", {"task_id": "T001", "async_dispatch": False})
            self.assertTrue(resume_res["ok"])
            self.assertEqual(resume_res["result"]["status"], "running")
            self.assertEqual(resume_res["result"]["resumed_subtasks"], ["T001-s1"])
            self.assertTrue((s1_wt / "wip.txt").exists())
            brief_after = (self.cfg.state_dir / "briefs" / "T001-s1.md").read_text(encoding="utf-8")
            self.assertIn("任务已从暂停恢复", brief_after)
        finally:
            srv.shutdown()
            srv.server_close()

        # Also test pausing & resuming a task still in `planning`
        with FleetDB(self.cfg.db_path) as db:
            t2 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Planning pause test",
                repo="PAUSE_REPO",
                description="Need decomposition",
                mode="planner",
            )
            self.assertEqual(t2["status"], "planning")
            p2 = pause_task(self.cfg, db, herdr, t2["id"])  # type: ignore[arg-type]
            self.assertTrue(p2["closed_planner"])
            self.assertEqual(db.get_task(t2["id"])["status"], "paused")  # type: ignore[index]
            r2 = resume_task(self.cfg, db, herdr, t2["id"], auto_dispatch=True)  # type: ignore[arg-type]
            self.assertEqual(r2["status"], "planning")
            self.assertTrue(r2["dispatched"]["started"])

    def test_task_priority_scheduling_and_cli_bot_parity(self) -> None:
        from contextlib import redirect_stdout as _redirect_stdout
        import io as _io
        import json as _json
        import threading as _threading
        from unittest import mock as _mock
        import urllib.request as _req

        from herdr_fleet import cli as _cli
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import dispatch_planners, set_task_priority

        repo_path = self.tmp_path / "prio_repo"
        repo_path.mkdir()
        subprocess.run(["git", "-C", str(repo_path), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.email", "t@t.com"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.name", "T"], check=True)
        (repo_path / "a.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "checkout", "-b", "fleet/t002-integration"], check=True, capture_output=True)
        (repo_path / "SUMMARY.md").write_text("# Result Summary\nAll green.\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "SUMMARY.md"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "add summary"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "checkout", "main"], check=True, capture_output=True)

        self.cfg.repos["PRIO_REPO"] = RepoConfig(name="PRIO_REPO", path=repo_path, default_base="main")
        self.cfg.max_planners = 1

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t_low = db.create_task("Low prio", "PRIO_REPO", "desc", priority="P3")
            t_urg = db.create_task("Urgent fix", "PRIO_REPO", "desc", priority="P0")
            t_mid = db.create_task("Normal work", "PRIO_REPO", "desc", priority="P2")
            self.assertEqual(t_low["priority"], 3)
            self.assertEqual(t_urg["priority"], 0)
            self.assertEqual(t_mid["priority_label"], "P2")

            launched_p = dispatch_planners(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(len(launched_p), 1)
            self.assertEqual(launched_p[0]["task_id"], t_urg["id"])

            apply_plan(
                self.cfg,
                db,
                t_low["id"],
                {"subtasks": [{"id": "s1", "title": "low", "repo": "PRIO_REPO", "write_scope": ["a.txt"], "profile": "architect"}]},
            )
            apply_plan(
                self.cfg,
                db,
                t_urg["id"],
                {"subtasks": [{"id": "s1", "title": "urg", "repo": "PRIO_REPO", "write_scope": ["a.txt"], "profile": "architect"}]},
            )
            apply_plan(
                self.cfg,
                db,
                t_mid["id"],
                {"subtasks": [{"id": "s1", "title": "mid", "repo": "PRIO_REPO", "write_scope": ["a.txt"], "profile": "architect"}]},
            )
            all_tasks = db.list_tasks(include_done=True)
            prios = {t["id"]: (t["priority"], t["created_at"]) for t in all_tasks}
            selected, _ = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), max_workers=1, task_priorities=prios)
            self.assertEqual([s["id"] for s in selected], [f"{t_urg['id']}-s1"])

            set_task_priority(db, t_mid["id"], "P0")
            set_task_priority(db, t_urg["id"], "P3")
            all_tasks2 = db.list_tasks(include_done=True)
            prios2 = {t["id"]: (t["priority"], t["created_at"]) for t in all_tasks2}
            selected2, _ = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), max_workers=1, task_priorities=prios2)
            self.assertEqual([s["id"] for s in selected2], [f"{t_mid['id']}-s1"])

            db.update_subtask("T002-s1", status="done", integration_branch="fleet/t002-integration", artifacts=["SUMMARY.md"])
            db.recompute_task_status("T002")
            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T002",
                deliverable_path="",
                repo_name="PRIO_REPO",
                profile_name="architect",
                question="Initial",
                focus=False,
            )
            herdr.pane_outputs[fw["pane_id"]] = "Agent reply line 1\nAgent reply line 2\n"

        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            prio_req = _req.Request(
                f"http://127.0.0.1:{port}/api/task/priority",
                data=_json.dumps({"task_id": "T001", "priority": "P0"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(prio_req, timeout=5) as resp:
                prio_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(prio_res["ok"])
            self.assertEqual(prio_res["result"]["priority_label"], "P0")

            with _req.urlopen(f"http://127.0.0.1:{port}/api/agent/read?target=T002&lines=20", timeout=5) as resp:
                read_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(read_res["ok"])
            self.assertIn("Agent reply line 2", read_res["output"])
        finally:
            srv.shutdown()
            srv.server_close()

        def _run_cli(argv: list[str]) -> str:
            buf = _io.StringIO()
            with (
                _mock.patch.object(_cli, "load_config", return_value=self.cfg),
                _mock.patch.object(_cli, "HerdrClient", return_value=herdr),
                _redirect_stdout(buf),
            ):
                rc = _cli.main(argv)
            self.assertEqual(rc, 0)
            return buf.getvalue()

        send_out = _json.loads(_run_cli(["send", "T002", "请补充边界说明"]))
        self.assertEqual(send_out["target"], fw["agent_name"])
        self.assertIn("请补充边界说明", herdr.prompt_calls[-1][1])

        read_out = _json.loads(_run_cli(["read", "T002", "--lines", "20", "--json"]))
        self.assertIn("Agent reply line 1", read_out["output"])

        res_out = _json.loads(_run_cli(["results", "T002", "--json"]))
        self.assertTrue(any(d["name"] == "SUMMARY.md" for d in res_out["deliverables"]))

        art_text = _run_cli(["artifact", "T002", "SUMMARY.md"])
        self.assertIn("All green.", art_text)

        fw_close_out = _json.loads(_run_cli(["followup-close", "T002", "--summary", "done via bot"]))
        self.assertEqual(fw_close_out["status"], "done")

        sub1 = _json.loads(_run_cli(["submit", "--no-coordinator", "--repo", "PRIO_REPO", "--priority", "P0", "--request-id", "chat-msg-99", "--title", "Bot task", "desc"]))
        sub2 = _json.loads(_run_cli(["submit", "--no-coordinator", "--repo", "PRIO_REPO", "--priority", "P0", "--request-id", "chat-msg-99", "--title", "Bot task", "desc"]))
        self.assertEqual(sub1["id"], sub2["id"])
        self.assertEqual(sub1["priority"], 0)

    def test_context_hub_injection_test_review_and_scope_violations(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req

        from herdr_fleet.config import RepoConfig
        from herdr_fleet.contexts import (
            build_planner_context_bundle,
            build_worker_context_bundle,
            delete_context,
            list_contexts,
            save_context,
        )
        from herdr_fleet.orchestrator import (
            correct_subtask,
            record_test_review,
            submit_test_plan,
        )

        docs = list_contexts(self.cfg.contexts_dir)
        self.assertTrue(any(d.id == "global-principles" and d.layer == "global" for d in docs))
        self.assertTrue(any(d.id == "backend-architecture" and d.layer == "module" for d in docs))

        save_context(
            self.cfg.contexts_dir,
            {
                "id": "backend-runtime-boundary",
                "title": "后端控制面与隔离运行时边界",
                "layer": "module",
                "summary": "控制面负责调度鉴权，隔离运行时负责用户工作区执行",
                "repos": ["BACKEND_REPO"],
                "path_patterns": ["crates/sandbox/**"],
                "keywords": ["control-plane", "sandbox", "runtime"],
                "inject_to": "both",
                "priority": 15,
                "enabled": True,
                "content": "DO: 用户代码构建放隔离运行时；DON'T: 禁止在控制面直接执行用户构建。",
            },
        )

        planner_bundle = build_planner_context_bundle(
            self.cfg.contexts_dir,
            task_repo="BACKEND_REPO",
            title="改造沙箱执行链路",
            description="需要区分 control-plane 与 sandbox runtime 职责",
        )
        planner_ids = [c["id"] for c in planner_bundle["injected"]]
        self.assertIn("global-principles", planner_ids)
        self.assertIn("backend-runtime-boundary", planner_ids)
        self.assertIn("禁止在控制面直接执行用户构建", planner_bundle["markdown"])

        worker_bundle = build_worker_context_bundle(
            self.cfg.contexts_dir,
            repo="BACKEND_REPO",
            write_scope=["crates/sandbox/src/runner.rs"],
            declared_modules=["backend-runtime-boundary"],
            title="实现 sandbox runner",
            prompt_text="完成隔离运行时调用",
        )
        worker_ids = [c["id"] for c in worker_bundle["injected"]]
        self.assertIn("global-principles", worker_ids)
        self.assertIn("backend-runtime-boundary", worker_ids)

        repo_path = self.tmp_path / "backend_repo"
        repo_path.mkdir()
        subprocess.run(["git", "-C", str(repo_path), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.email", "t@t.com"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.name", "T"], check=True)
        (repo_path / "crates" / "sandbox" / "src").mkdir(parents=True)
        (repo_path / "crates" / "sandbox" / "src" / "runner.rs").write_text("// init\n", encoding="utf-8")
        (repo_path / "crates" / "other").mkdir(parents=True)
        (repo_path / "crates" / "other" / "unrelated.rs").write_text("// other\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["BACKEND_REPO"] = RepoConfig(name="BACKEND_REPO", path=repo_path, default_base="main")
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            task = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="后端沙箱改造",
                repo="BACKEND_REPO",
                description="区分 control-plane 与 sandbox runtime 逻辑",
                mode="planner",
            )
            planner_brief = (self.cfg.briefs_dir / f"{task['id']}-planner.md").read_text(encoding="utf-8")
            self.assertIn("backend-runtime-boundary", planner_brief)
            self.assertIn("禁止在控制面直接执行用户构建", planner_brief)

            apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "实现 sandbox runner",
                            "repo": "BACKEND_REPO",
                            "modules": ["backend-runtime-boundary"],
                            "scope_summary": "仅修改 crates/sandbox/src/runner.rs，不碰 crates/other",
                            "write_scope": ["crates/sandbox/src/runner.rs"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "实现 runner",
                            "test_cases": [
                                {
                                    "id": "TC-01",
                                    "title": "任务路由至隔离运行时",
                                    "scenario": "提交用户代码任务",
                                    "expected": "调用隔离运行时 API 而非控制面本地执行",
                                    "kind": "unit",
                                }
                            ],
                        }
                    ]
                },
            )
            disp = dispatch_ready(self.cfg, db, herdr, task_id=task["id"])  # type: ignore[arg-type]
            self.assertEqual(len(disp["launched"]), 1)

            sub = db.get_subtask(f"{task['id']}-s1")
            assert sub is not None
            self.assertEqual(sub["modules"], ["backend-runtime-boundary"])
            self.assertIn("crates/sandbox/src/runner.rs", sub["scope_summary"])
            self.assertTrue(any(c["id"] == "backend-runtime-boundary" for c in sub["injected_contexts"]))
            worker_brief = (self.cfg.briefs_dir / f"{task['id']}-s1.md").read_text(encoding="utf-8")
            self.assertIn("禁止在控制面直接执行用户构建", worker_brief)
            self.assertIn("herdr-fleet test-plan", worker_brief)

            tp_res = submit_test_plan(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                test_cases=[
                    {
                        "id": "TC-02",
                        "title": "异常超时自动销毁隔离工作区",
                        "scenario": "运行时执行超时",
                        "expected": "清理工作区并返回超时错误",
                        "kind": "integration",
                    }
                ],
            )
            self.assertEqual(tp_res["test_cases_count"], 2)
            self.assertTrue(tp_res["review"]["started"])
            review_brief = (self.cfg.briefs_dir / f"{tp_res['review']['review_subtask_id']}.md").read_text(encoding="utf-8")
            self.assertIn("禁止在控制面直接执行用户构建", review_brief)
            self.assertIn("TC-02", review_brief)

            rev_res = record_test_review(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                status="needs_revision",
                comment="需补一条验证控制面不触发本地构建的负向测试",
                add_tests=[{"id": "TC-R1", "title": "控制面拒绝直接本地构建", "expected": "返回拒绝错误"}],
            )
            self.assertTrue(rev_res["delivered"])
            self.assertEqual(len(rev_res["closed_reviewers"]), 1)
            self.assertIn("控制面拒绝直接本地构建", herdr.prompt_calls[-1][1])

            cor_res = correct_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                message="再覆盖重试幂等性",
                add_tests=[{"id": "TC-U1", "title": "重复请求不创建重复隔离工作区", "expected": "复用已有 sandbox_id"}],
            )
            self.assertTrue(cor_res["delivered"])
            self.assertIn("TC-U1", herdr.prompt_calls[-1][1])

            wt = Path(sub["worktree_path"])
            (wt / "crates" / "sandbox" / "src" / "runner.rs").write_text("// updated\n", encoding="utf-8")
            (wt / "crates" / "other" / "unrelated.rs").write_text("// oops out of scope\n", encoding="utf-8")
            blk = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                status="blocked",
                summary="范围越界：需改 crates/other/unrelated.rs；原因：同步更新共享签名",
                auto_dispatch=False,
            )
            self.assertEqual(blk["subtask"]["scope_violations"], ["crates/other/unrelated.rs"])

            rep = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                status="done",
                summary="完成 sandbox runner",
                artifacts=["crates/sandbox/src/runner.rs"],
                test_results=[
                    {"id": "TC-01", "status": "pass", "evidence": "cargo test tc_01 ok"},
                    {"id": "TC-U1", "status": "pass", "evidence": "cargo test tc_u1 ok"},
                ],
                auto_dispatch=False,
            )
            sub_after = rep["subtask"]
            self.assertEqual(sub_after["scope_violations"], [])
            tc_map = {t["id"]: t for t in sub_after["test_cases"]}
            self.assertEqual(tc_map["TC-01"]["status"], "pass")
            self.assertEqual(tc_map["TC-U1"]["source"], "user")
            self.assertEqual(tc_map["TC-U1"]["status"], "pass")

        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _req.urlopen(f"http://127.0.0.1:{port}/api/contexts", timeout=5) as resp:
                ctx_list = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(ctx_list["ok"])
            self.assertTrue(any(c["id"] == "backend-runtime-boundary" for c in ctx_list["contexts"]))

            prev_req = _req.Request(
                f"http://127.0.0.1:{port}/api/context/preview",
                data=_json.dumps({"role": "planner", "repo": "BACKEND_REPO", "description": "sandbox runtime"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(prev_req, timeout=5) as resp:
                prev_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(prev_res["ok"])
            self.assertTrue(any(c["id"] == "backend-runtime-boundary" for c in prev_res["injected"]))

            del_req = _req.Request(
                f"http://127.0.0.1:{port}/api/context/delete",
                data=_json.dumps({"id": "backend-runtime-boundary"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(del_req, timeout=5) as resp:
                del_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(del_res["ok"])
            self.assertFalse(delete_context(self.cfg.contexts_dir, "backend-runtime-boundary"))
        finally:
            srv.shutdown()
            srv.server_close()

    def test_repo_matrix_add_edit_remove_hot_reload(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req

        from herdr_fleet.config import load_config

        herdr = FakeHerdrClient()
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            new_repo_dir = self.tmp_path / "custom_srv"
            new_repo_dir.mkdir()
            add_req = _req.Request(
                f"http://127.0.0.1:{port}/api/repo/save",
                data=_json.dumps(
                    {
                        "name": "custom_srv",
                        "path": str(new_repo_dir),
                        "default_base": "develop",
                        "build_hint": "cargo test",
                        "env": "CARGO_TARGET_DIR=/tmp/custom_target\nRUST_LOG=info",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(add_req, timeout=5) as resp:
                add_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(add_res["ok"])
            self.assertIn("custom_srv", self.cfg.repos)
            self.assertEqual(self.cfg.repos["custom_srv"].env["CARGO_TARGET_DIR"], "/tmp/custom_target")

            reloaded = load_config(self.cfg.config_path, self.cfg.state_dir)
            self.assertIn("custom_srv", reloaded.repos)
            self.assertIn("core-app", reloaded.repos)
            self.assertIn("architect", reloaded.profiles)
            self.assertIn("# herdr-fleet configuration", self.cfg.config_path.read_text(encoding="utf-8"))

            for target_repo in ("backend-svc", "custom_srv"):
                del_req = _req.Request(
                    f"http://127.0.0.1:{port}/api/repo/delete",
                    data=_json.dumps({"name": target_repo}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with _req.urlopen(del_req, timeout=5) as resp:
                    del_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(del_res["ok"])
                self.assertNotIn(target_repo, self.cfg.repos)

            self.assertTrue(new_repo_dir.exists())
            reloaded2 = load_config(self.cfg.config_path, self.cfg.state_dir)
            self.assertNotIn("backend-svc", reloaded2.repos)
            self.assertNotIn("custom_srv", reloaded2.repos)
            self.assertIn("core-app", reloaded2.repos)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
