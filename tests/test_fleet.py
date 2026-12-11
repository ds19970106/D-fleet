"""Unit tests for herdr-fleet DAG scheduler, conflict detection, DB, sync, and views."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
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
        self.created_panes: list[dict] = []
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
        self.created_panes.append(
            {"workspace_id": ws_id, "tab_id": tab_id, "pane_id": pane_id, "cwd": str(cwd), "label": label, "env": dict(env or {})}
        )
        self._snap.setdefault("workspaces", []).append({"workspace_id": ws_id, "label": label})
        self._snap.setdefault("panes", []).append({"pane_id": pane_id, "workspace_id": ws_id})
        return ws_id, tab_id, pane_id

    def tab_create(self, *, workspace_id: str, cwd, label: str, env=None, focus: bool = False):
        self._seq += 1
        tab_id = f"{workspace_id}:t{self._seq}"
        pane_id = f"{workspace_id}:p{self._seq}"
        self.created_panes.append(
            {"workspace_id": workspace_id, "tab_id": tab_id, "pane_id": pane_id, "cwd": str(cwd), "label": label, "env": dict(env or {})}
        )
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
        self.cfg.auto_qa_design = False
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
                            "write_scope": ["crates/bb-runtime/src/model.rs"],
                            "depends_on": [],
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": "Independent tool A",
                            "repo": "backend-svc",
                            "write_scope": ["crates/bb-runtime/src/tools/a.rs"],
                            "depends_on": [],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s3",
                            "title": "Overlapping tool A",
                            "repo": "backend-svc",
                            "write_scope": ["crates/bb-runtime/src/tools"],
                            "depends_on": [],
                            "profile": "fast-exec",
                        },
                        {
                            "id": "s4",
                            "title": "Dependent on s1",
                            "repo": "backend-svc",
                            "write_scope": ["crates/bb-runtime/src/tools/b.rs"],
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
                agent_name="t001-s1-gem",
                pane_id="w2:p1",
                workspace_id="w2",
            )
            db.update_subtask(
                "T001-s2",
                status="running",
                agent_name="t001-s2-ds",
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
                            "name": "t001-s1-gem",
                            "pane_id": "w2:p1",
                            "workspace_id": "w2",
                            "agent": "agy",
                            "agent_status": "working",
                        },
                        {
                            "name": "t001-s2-ds",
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
            self.assertIn("t001-s1-gem", table)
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
                            "repo": "client-app",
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
        # Shrink deepseek-flash cap to 1 so second subtask spills over to idle gemini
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
            db.update_subtask("T001-A", status="running", agent_name="t001-a-gem", pane_id="w2:p1")
            db.update_subtask("T001-B", status="running", agent_name="t001-b-ds", pane_id="w2:p2")
            db.update_subtask("T001-C", status="running", agent_name="t001-c-ds", pane_id="w2:p3")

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
            self.assertEqual(target, "t001-a-gem")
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
                self.assertEqual(len(sub_res["task"]["attachments"]), 1)
                snap_att = Path(sub_res["task"]["attachments"][0])
                self.assertEqual(snap_att.name, Path(up["path"]).name)
                self.assertTrue(snap_att.exists())
                self.assertEqual(snap_att.read_bytes(), Path(up["path"]).read_bytes())
            self.assertEqual(len(herdr.prompt_calls), 1)
            brief_file = self.cfg.briefs_dir / "T001-planner.md"
            self.assertTrue(brief_file.exists())
            self.assertIn(str(snap_att), brief_file.read_text(encoding="utf-8"))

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
                        "name": "t002-s0-gem",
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
            "● [11:35:45] core-scons-ccache ... running\n"
            "? for shortcuts   auto · Gemini 2.5 Pro · high · 1 task(s) · /tasks\n"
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
                agent_name="t002-s0-gem",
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
                        "name": "t001-s1-gem",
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
                agent_name="t001-s1-gem",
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
            # Must NOT trigger false stalled alert; normalizes post-turn interactive prompt to idle so idle_agents=1
            self.assertEqual(view.alerts, [])
            self.assertEqual(view.idle, 1)
            self.assertEqual(view.blocked, 0)
            self.assertEqual(view.agents[0]["role"], "followup")
            self.assertEqual(view.agents[0]["herdr_status"], "done")
            self.assertEqual(view.agents[0]["display_status"], "idle")
            self.assertEqual(view.tasks[0]["status"], "done")  # core task stays done
            self.assertEqual(view.tasks[0]["display_status"], "followup_idle")
            self.assertEqual(view.tasks[0]["counts"]["active_followups"], 1)
            self.assertEqual(view.tasks[0]["assigned_agents"], 1)
            self.assertEqual(view.tasks[0]["idle_agents"], 1)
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
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Done task with followup", "backend-svc")
            db.upsert_subtask(
                "T001-f1",
                t1["id"],
                "Followup chat",
                "backend-svc",
                write_scope=[],
                profile="architect",
                subtask_kind="followup",
            )
            db.update_subtask("T001-f1", status="verifying", agent_name="t001-f1-gem")

            t2 = db.create_task("New task on gateway-svc", "backend-svc")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Audit realm", "repo": "backend-svc", "write_scope": ["docs/a.md"], "profile": "architect"}]},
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
            "primary-cli": 40,
            "codex-account": 6,
            "openai-api": 20,
            "fast-api": 80,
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

        # Codex profiles must never steal deepseek-flash spillover slots
        for prof_name in ("think-pro", "think-pro-api", "think-lite", "think-lite-api"):
            self.assertNotIn("fast-exec", self.cfg.profiles[prof_name].spillover_from)

        # When deepseek-flash and gemini/gemini-fast are at cap, deepseek-flash must NOT spill into codex-*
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
        # Part 1: Batch of 6 think-pro subtasks balances across chatgpt-account and openai-api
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

        # Part 2: Shared chatgpt-account cap is enforced across mixed think-pro + think-lite subtasks
        self.cfg.auth_pools["codex-account"].max_concurrent = 2
        with FleetDB(self.cfg.db_path) as db:
            t2 = db.create_task("Shared pool cap", "core-app")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "A1", "repo": "core-app", "write_scope": ["a1.cpp"], "profile": "think-pro"},
                        {"id": "s2", "title": "A2", "repo": "core-app", "write_scope": ["a2.cpp"], "profile": "think-pro"},
                        {"id": "s3", "title": "A3", "repo": "core-app", "write_scope": ["a3.cpp"], "profile": "think-pro"},
                        {"id": "s4", "title": "S1", "repo": "core-app", "write_scope": ["s1.cpp"], "profile": "think-lite"},
                        {"id": "s5", "title": "S2", "repo": "core-app", "write_scope": ["s2.cpp"], "profile": "think-lite"},
                        {"id": "s6", "title": "S3", "repo": "core-app", "write_scope": ["s3.cpp"], "profile": "think-lite"},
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

        # Part 3: When chatgpt-account max_concurrent is 0, all codex tasks route cleanly to openai-api
        self.cfg.auth_pools["codex-account"].max_concurrent = 0
        with FleetDB(self.cfg.db_path) as db:
            t3 = db.create_task("Zero account cap", "core-app")
            apply_plan(
                self.cfg,
                db,
                t3["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "ThinkPro", "repo": "core-app", "write_scope": ["z1.cpp"], "profile": "think-pro"},
                        {"id": "s2", "title": "Sol", "repo": "core-app", "write_scope": ["z2.cpp"], "profile": "think-lite"},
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
                        "name": "t001-s1-cdx62a",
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
                        {"id": "s2", "title": "New ThinkPro 1", "repo": "core-app", "write_scope": ["b.cpp"], "profile": "think-pro"},
                        {"id": "s3", "title": "New Sol 1", "repo": "core-app", "write_scope": ["c.cpp"], "profile": "think-lite"},
                        {"id": "s4", "title": "New ThinkPro 2", "repo": "core-app", "write_scope": ["d.cpp"], "profile": "think-pro"},
                    ]
                },
            )
            db.update_subtask(
                "T001-s1",
                status="running",
                assigned_profile="think-pro",
                agent_name="t001-s1-cdx62a",
                pane_id="w6:p1",
                workspace_id="w6",
            )

            # Sync detects quota/429 error and puts chatgpt-account pool into cooldown
            view = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertTrue(view.auth_pools["codex-account"]["in_cooldown"])
            self.assertGreater(view.auth_pools["codex-account"]["cooldown_remaining_sec"], 0)
            self.assertGreaterEqual(view.auth_pools["codex-account"]["error_count"], 1)
            self.assertTrue(db.get_pool_states()["codex-account"]["in_cooldown"])
            events = db.recent_events(limit=10, task_id=t["id"])
            self.assertTrue(any(ev["kind"] == "auth_pool_cooldown" for ev in events))

            # While chatgpt-account is cooling down, ALL new think-pro & think-lite route to openai-api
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

            # Clearing cooldown restores balanced routing across chatgpt-account and openai-api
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
                f"Expected chatgpt-account to resume balancing after cooldown clear, got {rec_profiles}",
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
            # 1. Cross-repo task defaults to gemini planner
            cross_task = {"repo": "CROSS", "title": "Sync engine and backend", "description": "Align schema"}
            self.assertEqual(choose_planner_profile(self.cfg, cross_task, db=db), "architect")

            # 2. Single-repo task with architecture/refactor keyword defaults to gemini planner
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
            explicit_sol = submit_task(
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
            self.assertIn("codex-lite", explicit_sol["planner_agent_name"])
            pane_meta = [m for m in herdr.metadata_calls if m[0] == "pane"]
            self.assertEqual(pane_meta[-1][2]["tokens"]["profile"], "think-lite")

            # 5. Explicit --planner-profile CLI flag overrides simple task to gemini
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
            # 1. GET /api/state exposes auth_pools & new codex profiles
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
            "crates/core-api/tests/accounts.rs",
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
            self.assertEqual(t3_sq["repo_delivery"]["target_branch"], "main")

            # Case D: Pushed directly to a non-main remote branch (e.g. origin/hotfix-client-verify)
            # without any merge_push DB record -> hides button and reports actual branch name
            t4 = db.create_task("Pushed to feature branch directly", "PUSHED_REPO")
            apply_plan(
                self.cfg,
                db,
                t4["id"],
                {"subtasks": [{"id": "s1", "title": "Impl D", "repo": "PUSHED_REPO", "write_scope": ["d.txt"], "profile": "architect"}]},
            )
            wt4 = self.cfg.worktree_root / "T004" / "s1"
            create_worktree(repo_path=repo_dir, worktree_path=wt4, branch="fleet/t004-s1", base_ref="origin/main")
            (wt4 / "d.txt").write_text("hello D\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt4), "add", "d.txt"], check=True)
            subprocess.run(["git", "-C", str(wt4), "commit", "-m", "feat D"], check=True, capture_output=True)
            db.update_subtask("T004-s1", branch="fleet/t004-s1", worktree_path=str(wt4), integration_branch="fleet/t004-integration", status="running")
            report_subtask(self.cfg, db, herdr, subtask_id="T004-s1", status="done", summary="done D", auto_dispatch=False)  # type: ignore[arg-type]

            # Pushing to an internal origin/fleet/* working branch must NOT falsely count as landed
            subprocess.run(["git", "-C", str(repo_dir), "push", "origin", "fleet/t004-integration:refs/heads/fleet/t004-integration"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo_dir), "fetch", "origin"], check=True, capture_output=True)
            invalidate_repo_changes_cache()
            v_flt = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t4_flt = {t["id"]: t for t in v_flt.tasks}["T004"]
            self.assertTrue(t4_flt["has_repo_changes"])
            self.assertEqual(t4_flt["repo_delivery"]["state"], "pending_push")

            # Pushing to a real non-main remote branch hides merge-push button & reports that branch
            subprocess.run(["git", "-C", str(repo_dir), "push", "origin", "fleet/t004-integration:refs/heads/hotfix-client-verify"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo_dir), "fetch", "origin"], check=True, capture_output=True)
            invalidate_repo_changes_cache()
            v_feat = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t4_feat = {t["id"]: t for t in v_feat.tasks}["T004"]
            self.assertFalse(t4_feat["has_repo_changes"])
            self.assertEqual(t4_feat["repo_delivery"]["state"], "pushed")
            self.assertEqual(t4_feat["repo_delivery"]["target_branch"], "hotfix-client-verify")
            self.assertEqual(t4_feat["repo_delivery"]["repo_branches"], {"PUSHED_REPO": "hotfix-client-verify"})

            # Case E: Squash-merged / cherry-picked onto a non-main remote branch -> also recognized
            t5 = db.create_task("Squash merged onto feature branch", "PUSHED_REPO")
            apply_plan(
                self.cfg,
                db,
                t5["id"],
                {"subtasks": [{"id": "s1", "title": "Impl E", "repo": "PUSHED_REPO", "write_scope": ["e.txt"], "profile": "architect"}]},
            )
            wt5 = self.cfg.worktree_root / "T005" / "s1"
            create_worktree(repo_path=repo_dir, worktree_path=wt5, branch="fleet/t005-s1", base_ref="origin/main")
            (wt5 / "e.txt").write_text("hello E\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt5), "add", "e.txt"], check=True)
            subprocess.run(["git", "-C", str(wt5), "commit", "-m", "feat E"], check=True, capture_output=True)
            db.update_subtask("T005-s1", branch="fleet/t005-s1", worktree_path=str(wt5), integration_branch="fleet/t005-integration", status="running")
            report_subtask(self.cfg, db, herdr, subtask_id="T005-s1", status="done", summary="done E", auto_dispatch=False)  # type: ignore[arg-type]

            wt_e_sq = self.cfg.worktree_root / "sq_e_tmp"
            create_worktree(repo_path=repo_dir, worktree_path=wt_e_sq, branch="fleet/sq-e-tmp", base_ref="origin/main")
            (wt_e_sq / "e.txt").write_text("hello E\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt_e_sq), "add", "e.txt"], check=True)
            subprocess.run(["git", "-C", str(wt_e_sq), "commit", "-m", "squash: feat E"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(wt_e_sq), "push", "origin", "HEAD:refs/heads/feat/custom-drop"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo_dir), "fetch", "origin"], check=True, capture_output=True)
            invalidate_repo_changes_cache()
            v_e_sq = sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            t5_sq = {t["id"]: t for t in v_e_sq.tasks}["T005"]
            self.assertFalse(t5_sq["has_repo_changes"])
            self.assertEqual(t5_sq["repo_delivery"]["state"], "pushed")
            self.assertEqual(t5_sq["repo_delivery"]["target_branch"], "feat/custom-drop")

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
        import io as _io
        import json as _json
        import threading as _threading
        import urllib.request as _req
        from contextlib import redirect_stdout as _redirect_stdout
        from unittest import mock as _mock
        from herdr_fleet import cli as _cli
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import dispatch_planners, set_task_priority

        repo_dir = self.tmp_path / "PRIO_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "-b", "fleet/t002-integration"], check=True, capture_output=True)
        (repo_dir / "SUMMARY.md").write_text("# Result Summary\nAll green.\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "SUMMARY.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add summary"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "main"], check=True, capture_output=True)

        self.cfg.repos["PRIO_REPO"] = RepoConfig(
            name="PRIO_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            # 1. Cross-task overlapping write_scope runs in parallel (isolated worktrees/integration branches),
            #    while P0 priority beats FIFO when contending on concurrency cap.
            t_low = db.create_task("Low prio older task", "PRIO_REPO", priority="P3")
            t_high = db.create_task("Urgent newer task", "PRIO_REPO", priority="P0")
            apply_plan(
                self.cfg,
                db,
                t_low["id"],
                {"subtasks": [{"id": "s1", "title": "Low edit", "repo": "PRIO_REPO", "write_scope": ["shared/core.cpp"], "profile": "architect"}]},
            )
            apply_plan(
                self.cfg,
                db,
                t_high["id"],
                {"subtasks": [{"id": "s1", "title": "Urgent edit", "repo": "PRIO_REPO", "write_scope": ["shared/core.cpp"], "profile": "architect"}]},
            )
            # With ample concurrency, both cross-task subtasks dispatch in parallel (P0 ordered first)
            disp_parallel = dispatch_ready(self.cfg, db, herdr, dry_run=True)  # type: ignore[arg-type]
            self.assertEqual([x["subtask_id"] for x in disp_parallel["launched"]], ["T002-s1", "T001-s1"])

            # Under concurrency cap = 1, P0 strictly preempts older P3
            prev_cap = self.cfg.max_active_agents
            self.cfg.max_active_agents = 1
            try:
                disp_dry = dispatch_ready(self.cfg, db, herdr, dry_run=True)  # type: ignore[arg-type]
                self.assertEqual([x["subtask_id"] for x in disp_dry["launched"]], ["T002-s1"])
                self.assertIn("global cap", dict(disp_dry["held"])["T001-s1"])
            finally:
                self.cfg.max_active_agents = prev_cap

            # 2. Planner queue prioritizes P0 over older P2 when max_planners=1
            self.cfg.max_planners = 1
            t_p2 = db.create_task("Normal planning task", "PRIO_REPO", priority=2)
            t_p0 = db.create_task("Urgent planning task", "PRIO_REPO", priority=0)
            pl_launched = dispatch_planners(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual([x["task_id"] for x in pl_launched], [t_p0["id"]])

            # 3. Dynamic priority change via set_task_priority + HTTP /api/task/priority
            changed = set_task_priority(db, t_low["id"], "P1")
            self.assertEqual(changed["priority"], 1)
            self.assertEqual(changed["priority_label"], "P1")

            # Prepare T002 done + active followup to test CLI send / read / results / artifact / followup-close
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

        # 4. Verify HTTP /api/task/priority and /api/agent/read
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

        # 5. Verify CLI parity: send, read, results, artifact, followup-close, submit --request-id --priority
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

        sub1 = _json.loads(_run_cli(["submit", "--no-coordinator", "--repo", "PRIO_REPO", "--priority", "P0", "--request-id", "webhook-evt-99", "--title", "Bot task", "desc"]))
        sub2 = _json.loads(_run_cli(["submit", "--no-coordinator", "--repo", "PRIO_REPO", "--priority", "P0", "--request-id", "webhook-evt-99", "--title", "Bot task", "desc"]))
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

        # 1. Context Hub starter seeding, custom Docker vs Sandbox module, matching & preview
        docs = list_contexts(self.cfg.contexts_dir)
        self.assertTrue(any(d.id == "global-principles" and d.layer == "global" for d in docs))
        self.assertTrue(any(d.id == "backend-runtime" and d.layer == "module" for d in docs))

        save_context(
            self.cfg.contexts_dir,
            {
                "id": "backend-container-sandbox",
                "title": "后端 Docker vs Sandbox 边界",
                "layer": "module",
                "summary": "控制面放 Docker，用户工作区执行放 RemoteSandbox",
                "repos": ["BACKEND_REPO"],
                "path_patterns": ["crates/sandbox/**"],
                "keywords": ["docker", "remote-sandbox", "sandbox"],
                "inject_to": "both",
                "priority": 15,
                "enabled": True,
                "content": "DO: 用户代码构建放 RemoteSandbox；DON'T: 禁止在 Docker 控制面执行用户构建。",
            },
        )

        planner_bundle = build_planner_context_bundle(
            self.cfg.contexts_dir,
            task_repo="BACKEND_REPO",
            title="改造沙箱执行链路",
            description="需要区分哪些逻辑放 docker，哪些放 remote-sandbox",
        )
        planner_ids = [c["id"] for c in planner_bundle["injected"]]
        self.assertIn("global-principles", planner_ids)
        self.assertIn("backend-container-sandbox", planner_ids)
        self.assertIn("禁止在 Docker 控制面执行用户构建", planner_bundle["markdown"])

        worker_bundle = build_worker_context_bundle(
            self.cfg.contexts_dir,
            repo="BACKEND_REPO",
            write_scope=["crates/sandbox/src/runner.rs"],
            declared_modules=["backend-container-sandbox"],
            title="实现 RemoteSandbox runner",
            prompt_text="完成沙箱执行调用",
        )
        worker_ids = [c["id"] for c in worker_bundle["injected"]]
        self.assertIn("global-principles", worker_ids)
        self.assertIn("backend-container-sandbox", worker_ids)

        # 2. Create real git repo & verify Planner + Worker brief injection, test-plan, auto review, correction, scope violation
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
                description="区分 Docker 与 RemoteSandbox 逻辑",
                mode="planner",
            )
            planner_brief = (self.cfg.briefs_dir / f"{task['id']}-planner.md").read_text(encoding="utf-8")
            self.assertIn("backend-container-sandbox", planner_brief)
            self.assertIn("禁止在 Docker 控制面执行用户构建", planner_brief)
            self.assertNotIn("qa-test-framework", planner_brief)

            apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "实现 RemoteSandbox runner",
                            "repo": "BACKEND_REPO",
                            "modules": ["backend-container-sandbox"],
                            "scope_summary": "仅修改 crates/sandbox/src/runner.rs，不碰 crates/other",
                            "write_scope": ["crates/sandbox/src/runner.rs"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "实现 runner",
                            "test_cases": [
                                {
                                    "id": "TC-01",
                                    "title": "任务路由至 RemoteSandbox 沙箱",
                                    "scenario": "提交用户代码任务",
                                    "expected": "调用 RemoteSandbox API 而非本地 docker exec",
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
            self.assertEqual(sub["modules"], ["backend-container-sandbox"])
            self.assertIn("crates/sandbox/src/runner.rs", sub["scope_summary"])
            self.assertTrue(any(c["id"] == "backend-container-sandbox" for c in sub["injected_contexts"]))
            worker_brief = (self.cfg.briefs_dir / f"{task['id']}-s1.md").read_text(encoding="utf-8")
            self.assertIn("禁止在 Docker 控制面执行用户构建", worker_brief)
            self.assertNotIn("qa-test-framework", worker_brief)
            self.assertNotIn("herdr-fleet test-plan", worker_brief)
            self.assertIn("硬验收契约", worker_brief)

            # Worker submits refined test cases -> triggers non-blocking full-context reviewer
            tp_res = submit_test_plan(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                test_cases=[
                    {
                        "id": "TC-02",
                        "title": "异常超时自动销毁沙箱",
                        "scenario": "RemoteSandbox 执行超时",
                        "expected": "清理沙箱并返回超时错误",
                        "kind": "integration",
                    }
                ],
            )
            self.assertEqual(tp_res["test_cases_count"], 2)
            self.assertTrue(tp_res["review"]["started"])
            review_brief = (self.cfg.briefs_dir / f"{tp_res['review']['review_subtask_id']}.md").read_text(encoding="utf-8")
            self.assertIn("禁止在 Docker 控制面执行用户构建", review_brief)
            self.assertIn("TC-02", review_brief)

            # Reviewer responds with needs_revision -> pushes correction to worker & closes reviewer tab
            rev_res = record_test_review(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                status="needs_revision",
                comment="需补一条验证 Docker 控制面不触发构建的负向测试",
                add_tests=[{"id": "TC-R1", "title": "控制面禁止直接 docker build", "expected": "返回拒绝错误"}],
            )
            self.assertTrue(rev_res["delivered"])
            self.assertEqual(len(rev_res["closed_reviewers"]), 1)
            self.assertIn("控制面禁止直接 docker build", herdr.prompt_calls[-1][1])

            # User sends mid-flight correction + extra test case
            cor_res = correct_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                message="再覆盖重试幂等性",
                add_tests=[{"id": "TC-U1", "title": "重复请求不创建重复 RemoteSandbox 沙箱", "expected": "复用已有 sandbox_id"}],
            )
            self.assertTrue(cor_res["delivered"])
            self.assertIn("TC-U1", herdr.prompt_calls[-1][1])

            # Worker touches out-of-scope file and reports blocked -> scope violation detected!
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

            # Once confirmed and smoothly completed (status=done), anomaly scope_violations marker is cleared!
            rep = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                status="done",
                summary="完成 RemoteSandbox runner",
                artifacts=["crates/sandbox/src/runner.rs"],
                test_results=[
                    {"id": "TC-01", "status": "pass", "evidence": "cargo test tc_01 ok"},
                    {"id": "TC-02", "status": "pass", "evidence": "cargo test tc_02 timeout cleanup ok"},
                    {"id": "TC-R1", "status": "pass", "evidence": "cargo test tc_r1 control_plane_rejects_docker_build ok"},
                    {"id": "TC-U1", "status": "pass", "evidence": "cargo test tc_u1 ok"},
                ],
                auto_dispatch=False,
            )
            sub_after = rep["subtask"]
            self.assertEqual(sub_after["scope_violations"], [])
            tc_map = {t["id"]: t for t in sub_after["test_cases"]}
            self.assertEqual(tc_map["TC-01"]["status"], "pass")
            self.assertEqual(tc_map["TC-02"]["status"], "pass")
            self.assertEqual(tc_map["TC-R1"]["source"], "reviewer")
            self.assertEqual(tc_map["TC-R1"]["status"], "pass")
            self.assertEqual(tc_map["TC-U1"]["source"], "user")
            self.assertEqual(tc_map["TC-U1"]["status"], "pass")

        # 3. Verify HTTP Context Hub API (/api/contexts, /api/context/save, /api/context/preview, /api/context/delete)
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _req.urlopen(f"http://127.0.0.1:{port}/api/contexts", timeout=5) as resp:
                ctx_list = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(ctx_list["ok"])
            self.assertTrue(any(c["id"] == "backend-container-sandbox" for c in ctx_list["contexts"]))

            prev_req = _req.Request(
                f"http://127.0.0.1:{port}/api/context/preview",
                data=_json.dumps({"role": "planner", "repo": "BACKEND_REPO", "description": "remote-sandbox"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(prev_req, timeout=5) as resp:
                prev_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(prev_res["ok"])
            self.assertTrue(any(c["id"] == "backend-container-sandbox" for c in prev_res["injected"]))

            del_req = _req.Request(
                f"http://127.0.0.1:{port}/api/context/delete",
                data=_json.dumps({"id": "backend-container-sandbox"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(del_req, timeout=5) as resp:
                del_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(del_res["ok"])
            self.assertFalse(delete_context(self.cfg.contexts_dir, "backend-container-sandbox"))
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
            # 1. Add a new repo with env via HTTP API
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

            # Verify persisted config.toml reloads cleanly and keeps comments & other sections
            reloaded = load_config(self.cfg.config_path, self.cfg.state_dir)
            self.assertIn("custom_srv", reloaded.repos)
            self.assertIn("core-app", reloaded.repos)
            self.assertIn("architect", reloaded.profiles)
            self.assertIn("# herdr-fleet configuration", self.cfg.config_path.read_text(encoding="utf-8"))

            # 2. Remove an existing repo with .env subtable (e.g. asset_upload_opt) and custom_srv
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

            # Local directory must NOT be deleted on disk
            self.assertTrue(new_repo_dir.exists())
            reloaded2 = load_config(self.cfg.config_path, self.cfg.state_dir)
            self.assertNotIn("backend-svc", reloaded2.repos)
            self.assertNotIn("custom_srv", reloaded2.repos)
            self.assertIn("core-app", reloaded2.repos)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_extend_completed_task_reopens_status_increments_total_and_inherits_integration(self) -> None:
        import json as _json
        import threading as _threading
        import urllib.request as _req

        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import extend_task

        repo_path = self.tmp_path / "ext_repo"
        repo_path.mkdir()
        subprocess.run(["git", "-C", str(repo_path), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.email", "t@t.com"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.name", "T"], check=True)
        (repo_path / "base.txt").write_text("v0\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True)

        self.cfg.repos["EXT_REPO"] = RepoConfig(name="EXT_REPO", path=repo_path, default_base="main")
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Initial feature", "EXT_REPO", "Build part 1")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Part 1", "repo": "EXT_REPO", "write_scope": ["part1.txt"], "profile": "architect"}]},
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None
            wt1 = Path(s1["worktree_path"])
            (wt1 / "part1.txt").write_text("part1-done\n", encoding="utf-8")
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="done",
                summary="Completed part 1",
                artifacts=["part1.txt"],
                auto_dispatch=False,
            )
            self.assertEqual(db.get_task(t["id"])["status"], "done")  # type: ignore[index]

            # Follow-up brief must expose extension protocol (`herdr-fleet extend` & `--append`)
            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="EXT_REPO",
                profile_name="architect",
                question="继续聊聊",
                focus=False,
            )
            fw_brief = (self.cfg.briefs_dir / f"{fw['subtask_id']}.md").read_text(encoding="utf-8")
            self.assertIn(f"herdr-fleet extend {t['id']}", fw_brief)
            self.assertIn("--append", fw_brief)

        # Extend completed task via HTTP API -> status immediately leaves `done` into `planning` (`extending`)
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            ext_req = _req.Request(
                f"http://127.0.0.1:{port}/api/task/extend",
                data=_json.dumps(
                    {
                        "task_id": "T001",
                        "requirement": "追加 Part 2 与 Part 3 并行开发",
                        "async_planner": False,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(ext_req, timeout=5) as resp:
                ext_res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(ext_res["ok"])
            self.assertEqual(ext_res["result"]["previous_status"], "done")
            self.assertEqual(ext_res["result"]["task"]["status"], "planning")
            self.assertTrue(ext_res["result"]["planner"]["started"])

            # /api/state must show `extending` (NOT snapping back to `done`) while extension planner runs
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state?force=1", timeout=5) as resp:
                st_ext = _json.loads(resp.read().decode("utf-8"))
            t1_ext = [x for x in st_ext["tasks"] if x["id"] == "T001"][0]
            self.assertEqual(t1_ext["status"], "planning")
            self.assertEqual(t1_ext["display_status"], "extending")

            # Extension planner applies appended plan (even colliding with s1 -> safely auto-remapped to s2, s3)
            with FleetDB(self.cfg.db_path) as db:
                saved = apply_plan(
                    self.cfg,
                    db,
                    "T001",
                    {
                        "subtasks": [
                            {"id": "s1", "title": "Part 2", "repo": "EXT_REPO", "write_scope": ["part2.txt"], "depends_on": [], "profile": "architect"},
                            {"id": "s2", "title": "Part 3", "repo": "EXT_REPO", "write_scope": ["part3.txt"], "depends_on": ["s1"], "profile": "architect"},
                        ]
                    },
                    append=True,
                )
                self.assertEqual([s["id"] for s in saved], ["T001-s2", "T001-s3"])
                self.assertEqual(saved[1]["depends_on"], ["T001-s2"])
                # Completed s1 must remain untouched & done!
                self.assertEqual(db.get_subtask("T001-s1")["status"], "done")  # type: ignore[index]
                self.assertEqual(db.get_task("T001")["status"], "queued")  # type: ignore[index]

                # Dispatch new wave -> s2 inherits fleet/t001-integration (sees part1.txt!) & task becomes running
                disp2 = dispatch_ready(self.cfg, db, herdr, task_id="T001")  # type: ignore[arg-type]
                self.assertEqual([x["subtask_id"] for x in disp2["launched"]], ["T001-s2"])
                s2 = db.get_subtask("T001-s2")
                assert s2 is not None
                self.assertTrue((Path(s2["worktree_path"]) / "part1.txt").exists())

            with _req.urlopen(f"http://127.0.0.1:{port}/api/state?force=1", timeout=5) as resp:
                st_run = _json.loads(resp.read().decode("utf-8"))
            t1_run = [x for x in st_run["tasks"] if x["id"] == "T001"][0]
            self.assertEqual(t1_run["status"], "running")
            self.assertEqual(t1_run["display_status"], "running")
            self.assertEqual(t1_run["counts"]["done"], 1)
            self.assertEqual(t1_run["counts"]["total"], 3)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_followup_done_status_counts_as_idle_and_booting_pane_never_zero(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import spawn_followup_agent

        repo_dir = Path(self.tmp.name) / "fw_cnt_repo"
        repo_dir.mkdir(parents=True)
        subprocess.run(["git", "init", "-b", "main"], cwd=repo_dir, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.email", "t@t.local"], cwd=repo_dir, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo_dir, check=True, capture_output=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)

        self.cfg.repos["FW_REPO"] = RepoConfig(name="FW_REPO", path=repo_dir, default_base="main")

        observed_mid_start: dict[str, Any] = {}

        class _BootProbeHerdr(FakeHerdrClient):
            def __init__(self, db_path: Path) -> None:
                super().__init__()
                self._db_path = db_path

            def agent_start(self, name: str, kind: str, pane_id: str, **kwargs: Any) -> dict[str, Any]:
                # Before agent_start completes (pane exists in live_panes, agent not yet in live_agents),
                # DB must already bind pane_id & status='running' so sync_with_herdr never flashes 0 agents.
                with FleetDB(self._db_path) as probe_db:
                    sub = probe_db.get_subtask("T001-f1")
                    observed_mid_start["sub_status"] = sub["status"] if sub else None
                    observed_mid_start["sub_pane_id"] = sub["pane_id"] if sub else None
                    mid_view = sync_with_herdr(
                        test_cfg, probe_db, self, include_repo_changes=False  # type: ignore[arg-type]
                    )
                    t_mid = [x for x in mid_view.tasks if x["id"] == "T001"][0]
                    observed_mid_start["assigned"] = t_mid["assigned_agents"]
                    observed_mid_start["working"] = t_mid["working_agents"]
                return super().agent_start(name=name, kind=kind, pane_id=pane_id, **kwargs)

        test_cfg = self.cfg
        herdr = _BootProbeHerdr(self.cfg.db_path)

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Followup status check", "FW_REPO", "desc")
            db.upsert_subtask("T001-s1", t["id"], "Done step", "FW_REPO", profile="architect")
            db.update_subtask("T001-s1", status="done")
            db.recompute_task_status(t["id"], allow_leave_planning=True)

            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="FW_REPO",
                profile_name="architect",
                question="探讨 QA 方法论",
                focus=False,
            )

            # 1) During startup before agent_start returned, booting pane was already counted as 1 working agent
            self.assertEqual(observed_mid_start["sub_status"], "running")
            self.assertEqual(observed_mid_start["sub_pane_id"], fw["pane_id"])
            self.assertEqual(observed_mid_start["assigned"], 1)
            self.assertEqual(observed_mid_start["working"], 1)

            # 2) After agent finishes a turn and Herdr reports agent_status='done' at interactive prompt,
            #    followup must be displayed & counted as idle (NOT working=0, idle=0).
            for ag in herdr._snap["agents"]:
                if ag["name"] == fw["agent_name"]:
                    ag["agent_status"] = "done"
            view = sync_with_herdr(self.cfg, db, herdr, include_repo_changes=False)  # type: ignore[arg-type]
            t_view = [x for x in view.tasks if x["id"] == "T001"][0]
            self.assertEqual(t_view["display_status"], "followup_idle")
            self.assertEqual(t_view["assigned_agents"], 1)
            self.assertEqual(t_view["working_agents"], 0)
            self.assertEqual(t_view["idle_agents"], 1)
            self.assertEqual(t_view["active_followup"]["display_status"], "idle")
            self.assertEqual(view.idle, 1)
            self.assertEqual(view.by_model["arch-pro"]["idle"], 1)

    def test_qa_framework_global_context_and_test_case_fidelity_schema(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.contexts import (
            build_planner_context_bundle,
            build_qa_context_bundle,
            build_worker_context_bundle,
            list_contexts,
        )
        from herdr_fleet.db import merge_test_cases, normalize_test_cases
        from herdr_fleet.prompts import (
            build_correction_message,
            build_planner_prompt,
            build_qa_design_prompt,
            build_test_review_prompt,
            build_worker_prompt,
        )

        # 1. Starter global contexts include project-architecture (all) & qa-test-framework (qa-only)
        docs = list_contexts(self.cfg.contexts_dir)
        arch_docs = [d for d in docs if d.id == "project-architecture"]
        self.assertEqual(len(arch_docs), 1)
        self.assertEqual(arch_docs[0].layer, "global")
        self.assertEqual(arch_docs[0].priority, 12)
        qa_docs = [d for d in docs if d.id == "qa-test-framework"]
        self.assertEqual(len(qa_docs), 1)
        self.assertEqual(qa_docs[0].layer, "global")
        self.assertEqual(qa_docs[0].priority, 15)
        self.assertEqual(qa_docs[0].inject_to, "qa")

        p_bundle = build_planner_context_bundle(
            self.cfg.contexts_dir,
            task_repo="CROSS",
            title="多端热重载验收",
            description="验证双客户端热重载",
        )
        p_ids = [c["id"] for c in p_bundle["injected"]]
        self.assertIn("project-architecture", p_ids)
        self.assertNotIn("qa-test-framework", p_ids)
        self.assertIn("client-app", p_bundle["markdown"])
        self.assertNotIn("资深 QA 5 步分析法", p_bundle["markdown"])

        w_bundle = build_worker_context_bundle(
            self.cfg.contexts_dir,
            repo="client-app",
            write_scope=["src/core.rs"],
            title="客户端代理同步",
        )
        w_ids = [c["id"] for c in w_bundle["injected"]]
        self.assertIn("project-architecture", w_ids)
        self.assertNotIn("qa-test-framework", w_ids)
        self.assertIn("frontend-client", w_ids)

        qa_bundle = build_qa_context_bundle(
            self.cfg.contexts_dir,
            task_repo="CROSS",
            repo="client-app",
            write_scope=["src/core.rs"],
            title="多端热重载验收",
            description="验证双客户端热重载",
        )
        qa_ids = [c["id"] for c in qa_bundle["injected"]]
        self.assertIn("global-principles", qa_ids)
        self.assertIn("project-architecture", qa_ids)
        self.assertIn("qa-test-framework", qa_ids)
        self.assertIn("frontend-client", qa_ids)
        self.assertIn("资深 QA 5 步分析法", qa_bundle["markdown"])
        self.assertIn("只问缺失上下文", qa_bundle["markdown"])
        self.assertIn("L4", qa_bundle["markdown"])

        # 2. normalize_test_cases & merge_test_cases preserve fidelity / dimension / mocks cleanly
        norm = normalize_test_cases(
            [
                {
                    "id": "TC-01",
                    "title": "热重载视觉与遮罩验收",
                    "scenario": "双端进 V1 后触发回滚至 V2",
                    "expected": "V2 模型可见变化且遮罩消失",
                    "kind": "e2e",
                    "fidelity": "l4",
                    "dimension": "visual",
                    "mocks": "LocalOidcStub, storage=local",
                },
                {
                    "id": "TC-02",
                    "title": "异常 409 重试恢复",
                    "scenario": "注入 409 冲突",
                    "expected": "自动重试成功",
                    "kind": "integration",
                    "fidelity": "L3",
                    "dimension": "error",
                    "mocks": ["none"],
                },
                {
                    "id": "TC-03",
                    "title": "兼容旧格式无扩展字段",
                    "scenario": "仅传基础字段",
                    "expected": "通过",
                },
            ],
            default_source="planner",
        )
        self.assertEqual(norm[0]["fidelity"], "L4")
        self.assertEqual(norm[0]["dimension"], "ux_sec")
        self.assertEqual(norm[0]["mocks"], ["LocalOidcStub", "storage=local"])
        self.assertEqual(norm[1]["fidelity"], "L3")
        self.assertEqual(norm[1]["dimension"], "fault")
        self.assertEqual(norm[1]["mocks"], [])
        self.assertEqual(norm[2]["fidelity"], "")
        self.assertEqual(norm[2]["dimension"], "")
        self.assertEqual(norm[2]["mocks"], [])

        merged = merge_test_cases(
            norm,
            [
                {
                    "id": "TC-01",
                    "status": "pass",
                    "evidence": "captures/04_reloaded_v2.png",
                    "mocks": ["LocalOidcStub"],
                }
            ],
        )
        self.assertEqual(merged[0]["fidelity"], "L4")
        self.assertEqual(merged[0]["dimension"], "ux_sec")
        self.assertEqual(merged[0]["status"], "pass")
        self.assertEqual(merged[0]["mocks"], ["LocalOidcStub"])

        # 3. Planner, Worker, Test-Case Reviewer & Correction prompts carry QA framework + missing-context protocol
        task = {"id": "T900", "title": "双端热更", "repo": "CROSS", "description": "验证热更闭环"}
        sub = {
            "id": "T900-s1",
            "title": "客户端热更验收",
            "repo": "DEMO",
            "modules": ["frontend-client"],
            "scope_summary": "只改客户端热更状态机",
            "write_scope": ["src/reload.bp"],
            "depends_on": [],
            "prompt": "实现并验证热更",
            "test_cases": merged,
            "verify_cmd": "pytest",
        }
        repo = RepoConfig(name="DEMO", path=self.tmp_path, default_base="main")

        planner_p = build_planner_prompt(task, self.cfg, context_block=p_bundle["markdown"])
        self.assertNotIn("qa-test-framework", planner_p)
        self.assertIn("qa_mode", planner_p)
        self.assertIn("独立资深 QA Agent", planner_p)

        worker_p = build_worker_prompt(task, sub, repo, self.tmp_path / "r.md", context_block=w_bundle["markdown"])
        self.assertNotIn("qa-test-framework", worker_p)
        self.assertNotIn("herdr-fleet test-plan", worker_p)
        self.assertIn("缺失上下文：", worker_p)
        self.assertIn("测试真实度声明卡", worker_p)
        self.assertIn("L4", worker_p)
        self.assertIn("模拟/桩边界：LocalOidcStub", worker_p)

        qa_p = build_qa_design_prompt(
            task,
            [sub],
            self.cfg,
            mode="pre_impl",
            qa_subtask_id="T900-qa1",
            target_id="T900",
            context_block=qa_bundle["markdown"],
            all_subtasks=[sub],
        )
        self.assertIn("qa-test-framework", qa_p)
        self.assertIn("只问缺失上下文", qa_p)
        self.assertIn("herdr-fleet qa-publish", qa_p)

        review_p = build_test_review_prompt(task, sub, context_block=qa_bundle["markdown"], all_subtasks=[sub])
        self.assertIn("测试真实度与防作弊透明性", review_p)
        self.assertIn("上下文缺口识别", review_p)
        self.assertIn("模拟/桩边界：LocalOidcStub", review_p)

        corr_msg = build_correction_message(
            "T900-s1",
            author="reviewer",
            comment="补充视觉真实度用例",
            added_tests=[{"id": "TC-R1", "title": "V2截图校验", "fidelity": "L4", "dimension": "ux_sec", "expected": "像素变化"}],
        )
        self.assertIn("[L4 | ux_sec]", corr_msg)

    def test_p1a_build_lock_env_passthrough_precedence_and_mutex(self) -> None:
        import json as _json
        import os as _os
        import threading as _threading
        import time as _time
        from herdr_fleet.config import upsert_repo_in_config

        cfg_path = self.tmp_path / "p1a_lock_config.toml"
        cfg = load_config(config_path=cfg_path, state_dir=self.tmp_path / "p1a_lock_state")
        repo_dir = self.tmp_path / "lock_repo"
        repo_dir.mkdir()
        upsert_repo_in_config(
            cfg,
            name="LOCKREPO",
            path=str(repo_dir),
            env={"FOO_P1A": "from_repo", "BAR_P1A": "from_repo"},
        )

        out_fn = self.tmp_path / "env_fn.json"
        probe_code = (
            "import json, os, pathlib, sys; "
            "pathlib.Path(sys.argv[1]).write_text(json.dumps({"
            "'FOO_P1A': os.environ.get('FOO_P1A'), 'BAR_P1A': os.environ.get('BAR_P1A')"
            "}), encoding='utf-8')"
        )
        prev_foo = _os.environ.pop("FOO_P1A", None)
        prev_bar = _os.environ.get("BAR_P1A")
        _os.environ["BAR_P1A"] = "from_caller"
        try:
            rc = run_with_build_lock(
                cfg.locks_dir,
                "LOCKREPO",
                [sys.executable, "-c", probe_code, str(out_fn)],
                repo_env=cfg.repos["LOCKREPO"].env,
            )
            self.assertEqual(rc, 0)
            got_fn = _json.loads(out_fn.read_text(encoding="utf-8"))
            self.assertEqual(got_fn, {"FOO_P1A": "from_repo", "BAR_P1A": "from_caller"})
        finally:
            if prev_foo is not None:
                _os.environ["FOO_P1A"] = prev_foo
            if prev_bar is not None:
                _os.environ["BAR_P1A"] = prev_bar
            else:
                _os.environ.pop("BAR_P1A", None)

        # CLI `build-lock` subcommand end-to-end env passthrough & caller override
        out_cli = self.tmp_path / "env_cli.json"
        cli_env = {k: v for k, v in _os.environ.items() if k != "FOO_P1A"}
        cli_env["BAR_P1A"] = "from_caller_cli"
        cli_env["PYTHONPATH"] = str(ROOT)
        cli_env["HERDR_FLEET_STATE_DIR"] = str(cfg.state_dir)
        cli_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "herdr_fleet.cli",
                "--config",
                str(cfg_path),
                "build-lock",
                "LOCKREPO",
                "--",
                sys.executable,
                "-c",
                probe_code,
                str(out_cli),
            ],
            env=cli_env,
            capture_output=True,
            text=True,
        )
        self.assertEqual(cli_proc.returncode, 0, cli_proc.stderr)
        got_cli = _json.loads(out_cli.read_text(encoding="utf-8"))
        self.assertEqual(got_cli, {"FOO_P1A": "from_repo", "BAR_P1A": "from_caller_cli"})

        # Mutual exclusion: two concurrent build-lock calls on the same repo must not overlap
        trace_log = self.tmp_path / "mutex_trace.jsonl"
        mutex_code = (
            "import json, pathlib, sys, time; "
            "p = pathlib.Path(sys.argv[1]); tag = sys.argv[2]; "
            "t0 = time.monotonic(); "
            "time.sleep(0.25); "
            "t1 = time.monotonic(); "
            "open(p, 'a', encoding='utf-8').write(json.dumps({'tag': tag, 't0': t0, 't1': t1}) + '\\n')"
        )
        errs: list[int] = []

        def _worker(tag: str) -> None:
            r = run_with_build_lock(
                cfg.locks_dir,
                "LOCKREPO",
                [sys.executable, "-c", mutex_code, str(trace_log), tag],
                repo_env=cfg.repos["LOCKREPO"].env,
            )
            errs.append(r)

        t1 = _threading.Thread(target=_worker, args=("w1",))
        t2 = _threading.Thread(target=_worker, args=("w2",))
        t1.start()
        _time.sleep(0.05)
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)
        self.assertEqual(errs, [0, 0])
        records = [_json.loads(ln) for ln in trace_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self.assertEqual(len(records), 2)
        records.sort(key=lambda x: x["t0"])
        self.assertGreaterEqual(records[1]["t0"], records[0]["t1"] - 0.005)

    def test_p1a_upsert_repo_preserves_env_and_seed_fields(self) -> None:
        from herdr_fleet.config import upsert_repo_in_config

        cfg_path = self.tmp_path / "p1a_cfg.toml"
        cfg = load_config(config_path=cfg_path, state_dir=self.tmp_path / "p1a_state")
        repo_dir = self.tmp_path / "seed_repo"
        repo_dir.mkdir()

        saved = upsert_repo_in_config(
            cfg,
            name="SEEDREPO",
            path=str(repo_dir),
            default_base="main",
            build_hint="initial hint",
            env={"CCACHE_NOHASHDIR": "1", "GEOS_LIB_DIR": "/opt/geos"},
            init_submodules=True,
            seed_source="/tmp/seed-src",
            seed_copy_cow=["build/network-deps-cache", "godot-cpp/bin"],
            seed_symlinks=["readonly/assets"],
        )
        self.assertTrue(saved.init_submodules)
        self.assertEqual(saved.seed_source, "/tmp/seed-src")
        self.assertEqual(saved.seed_copy_cow, ["build/network-deps-cache", "godot-cpp/bin"])
        self.assertEqual(saved.seed_symlinks, ["readonly/assets"])
        self.assertEqual(saved.env, {"CCACHE_NOHASHDIR": "1", "GEOS_LIB_DIR": "/opt/geos"})

        # Reload from disk and update only build_hint with env=None & omitted P1-A fields -> must preserve all!
        cfg2 = load_config(config_path=cfg_path, state_dir=self.tmp_path / "p1a_state")
        updated = upsert_repo_in_config(
            cfg2,
            name="SEEDREPO",
            path=str(repo_dir),
            default_base="main",
            build_hint="updated hint",
            env=None,
        )
        self.assertEqual(updated.build_hint, "updated hint")
        self.assertEqual(updated.env, {"CCACHE_NOHASHDIR": "1", "GEOS_LIB_DIR": "/opt/geos"})
        self.assertTrue(updated.init_submodules)
        self.assertEqual(updated.seed_source, "/tmp/seed-src")
        self.assertEqual(updated.seed_copy_cow, ["build/network-deps-cache", "godot-cpp/bin"])
        self.assertEqual(updated.seed_symlinks, ["readonly/assets"])

        # Rename via original_name with env=None also preserves env & seed fields
        renamed = upsert_repo_in_config(
            cfg2,
            name="SEEDREPO_V2",
            original_name="SEEDREPO",
            path=str(repo_dir),
            default_base="main",
            build_hint="renamed hint",
            env=None,
        )
        cfg3 = load_config(config_path=cfg_path, state_dir=self.tmp_path / "p1a_state")
        self.assertNotIn("SEEDREPO", cfg3.repos)
        self.assertEqual(cfg3.repos["SEEDREPO_V2"].env, {"CCACHE_NOHASHDIR": "1", "GEOS_LIB_DIR": "/opt/geos"})
        self.assertTrue(cfg3.repos["SEEDREPO_V2"].init_submodules)
        self.assertEqual(cfg3.repos["SEEDREPO_V2"].seed_copy_cow, ["build/network-deps-cache", "godot-cpp/bin"])
        self.assertEqual(renamed.seed_symlinks, ["readonly/assets"])

        # Explicit env={} clears env while still preserving omitted seed fields
        cleared = upsert_repo_in_config(
            cfg3,
            name="SEEDREPO_V2",
            path=str(repo_dir),
            default_base="main",
            build_hint="cleared env",
            env={},
        )
        self.assertEqual(cleared.env, {})
        self.assertTrue(cleared.init_submodules)
        self.assertEqual(cleared.seed_copy_cow, ["build/network-deps-cache", "godot-cpp/bin"])

    def _create_git_repo_with_local_submodule(self, name: str) -> tuple[Path, Path]:
        sub_origin = self.tmp_path / f"{name}_sub_origin"
        sub_origin.mkdir(parents=True)
        subprocess.run(["git", "init", "-b", "main", str(sub_origin)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(sub_origin), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(sub_origin), "config", "user.name", "Tester"], check=True)
        (sub_origin / "hello.txt").write_text("from_sub\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(sub_origin), "add", "."], check=True)
        subprocess.run(["git", "-C", str(sub_origin), "commit", "-m", "sub init"], check=True, capture_output=True)

        main_repo = self.tmp_path / f"{name}_main"
        main_repo.mkdir(parents=True)
        subprocess.run(["git", "init", "-b", "main", str(main_repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(main_repo), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(main_repo), "config", "user.name", "Tester"], check=True)
        (main_repo / "root.txt").write_text("root\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(main_repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(main_repo), "commit", "-m", "root init"], check=True, capture_output=True)
        subprocess.run(
            ["git", "-c", "protocol.file.allow=always", "-C", str(main_repo), "submodule", "add", str(sub_origin), "deps/sub"],
            check=True,
            capture_output=True,
        )
        subprocess.run(["git", "-C", str(main_repo), "commit", "-m", "add submodule"], check=True, capture_output=True)
        return main_repo, sub_origin

    def test_p1a_submodule_reference_init_and_safe_force_remove_with_symlinks(self) -> None:
        import os as _os
        import time as _time
        from herdr_fleet.git_ops import init_worktree_submodules, remove_worktree
        from herdr_fleet.herdr_client import HerdrClient
        from herdr_fleet.orchestrator import _schedule_post_done_cleanup

        # 1. Repo without .gitmodules -> returns []
        plain_repo = self.tmp_path / "plain_repo"
        plain_repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(plain_repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(plain_repo), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(plain_repo), "config", "user.name", "Tester"], check=True)
        (plain_repo / "a.txt").write_text("a\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(plain_repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(plain_repo), "commit", "-m", "init"], check=True, capture_output=True)
        plain_wt = create_worktree(repo_path=plain_repo, worktree_path=self.tmp_path / "plain_wt", branch="br-plain", base_ref="main")
        self.assertEqual(init_worktree_submodules(plain_repo, plain_wt), [])

        # 2. Real local submodule with --reference reuse + protected symlinks + dirty submodule removal
        main_repo, _ = self._create_git_repo_with_local_submodule("tc03")
        wt1 = create_worktree(repo_path=main_repo, worktree_path=self.tmp_path / "tc03_wt1", branch="fleet/tc03-1", base_ref="main")
        self.assertFalse((wt1 / "deps/sub/hello.txt").exists())

        inited = init_worktree_submodules(main_repo, wt1)
        self.assertEqual(inited, ["deps/sub"])
        self.assertEqual((wt1 / "deps/sub/hello.txt").read_text(encoding="utf-8"), "from_sub\n")

        # Confirm --reference actually configured alternates pointing into main_repo
        alt_files = list((main_repo / ".git" / "worktrees").rglob("alternates"))
        self.assertTrue(len(alt_files) >= 1, "expected git --reference alternates file")

        # External protected directory pointed to by both registered seed_symlink and top-level cache symlink
        protected = self.tmp_path / "protected_external"
        protected.mkdir()
        (protected / "secret.txt").write_text("do-not-delete", encoding="utf-8")
        (wt1 / "ext_ro").mkdir(parents=True)
        _os.symlink(protected, wt1 / "ext_ro/link")
        _os.symlink(protected, wt1 / "build")
        # Dirty file inside submodule forces Git 2.50 to require --force --force
        (wt1 / "deps/sub/dirty.o").write_text("dirty", encoding="utf-8")

        remove_worktree(main_repo, wt1, force=True, seed_symlinks=["ext_ro/link"])
        self.assertFalse(wt1.exists())
        self.assertTrue((protected / "secret.txt").exists())
        self.assertEqual((protected / "secret.txt").read_text(encoding="utf-8"), "do-not-delete")

        # 3. Fallback when main repo submodule is NOT initialized (empty dir without .git)
        uninit_clone = self.tmp_path / "tc03_uninit_clone"
        subprocess.run(["git", "clone", str(main_repo), str(uninit_clone)], check=True, capture_output=True)
        wt_fb = create_worktree(repo_path=uninit_clone, worktree_path=self.tmp_path / "tc03_wt_fb", branch="fleet/tc03-fb", base_ref="main")
        self.assertEqual(init_worktree_submodules(uninit_clone, wt_fb), ["deps/sub"])
        self.assertEqual((wt_fb / "deps/sub/hello.txt").read_text(encoding="utf-8"), "from_sub\n")
        remove_worktree(uninit_clone, wt_fb, force=True)
        self.assertFalse(wt_fb.exists())

        # 4. Detached `_schedule_post_done_cleanup` with real HerdrClient (tab_id=None) safely unlinks symlinks & removes submodule wt
        wt2 = create_worktree(repo_path=main_repo, worktree_path=self.tmp_path / "tc03_wt2", branch="fleet/tc03-2", base_ref="main")
        init_worktree_submodules(main_repo, wt2)
        (wt2 / "deps/sub/dirty2.o").write_text("dirty2", encoding="utf-8")
        (wt2 / "ext_ro").mkdir(parents=True)
        _os.symlink(protected, wt2 / "ext_ro/link")
        _os.symlink(protected, wt2 / "target")
        _schedule_post_done_cleanup(
            HerdrClient(binary="/usr/bin/true"),
            tab_id=None,
            repo_path=str(main_repo),
            worktree_path=str(wt2),
            delay_sec=0.0,
            seed_symlinks=["ext_ro/link"],
        )
        deadline = _time.monotonic() + 8.0
        while wt2.exists() and _time.monotonic() < deadline:
            _time.sleep(0.1)
        self.assertFalse(wt2.exists())
        self.assertEqual((protected / "secret.txt").read_text(encoding="utf-8"), "do-not-delete")

    def test_p1a_seed_worktree_caches_cow_isolation_merge_and_path_traversal_guard(self) -> None:
        import fcntl as _fcntl
        import os as _os
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import _validate_safe_relpath, seed_worktree_caches

        for bad in ("", "   ", "/etc/passwd", "../escape", "a/../b", ".", "./", "~/secret", "ok\x00bad"):
            with self.assertRaises(ValueError):
                _validate_safe_relpath(bad)

        src_root = self.tmp_path / "cow_src"
        wt_path = self.tmp_path / "cow_wt"
        outside_file = self.tmp_path / "outside_secret.txt"
        outside_file.write_text("OUTSIDE_SECRET", encoding="utf-8")

        (src_root / "build/network-deps-cache").mkdir(parents=True)
        (src_root / "build/network-deps-cache/libssl.a").write_text("ORIGINAL_SSL", encoding="utf-8")
        (src_root / "godot-cpp/src/nested").mkdir(parents=True)
        (src_root / "godot-cpp/src/tracked.cpp").write_text("SRC_OLD_CPP", encoding="utf-8")
        (src_root / "godot-cpp/src/tracked.o").write_text("PREBUILT_OBJ", encoding="utf-8")
        (src_root / "godot-cpp/src/nested/sub.o").write_text("NESTED_OBJ", encoding="utf-8")
        (src_root / "ro_data").mkdir(parents=True)
        (src_root / "ro_data/info.txt").write_text("READONLY_DATA", encoding="utf-8")
        _os.symlink(outside_file, src_root / "escape_link")

        (wt_path / "godot-cpp/src").mkdir(parents=True)
        (wt_path / "godot-cpp/src/tracked.cpp").write_text("WT_CHECKED_OUT_CPP", encoding="utf-8")

        repo_cfg = RepoConfig(
            name="COW_REPO",
            path=src_root,
            seed_copy_cow=[
                "build/network-deps-cache",
                "godot-cpp/src",
                "../outside_secret.txt",
                "/etc/passwd",
                "a/../b",
                "",
                "escape_link",
            ],
            seed_symlinks=["ro_data", "../outside_secret.txt", "/etc/hosts"],
        )

        # Hold a concurrent LOCK_SH on <repo>.seed.lock -> seed_worktree_caches also uses LOCK_SH so it must succeed
        self.cfg.locks_dir.mkdir(parents=True, exist_ok=True)
        seed_lock = self.cfg.locks_dir / "cow_repo.seed.lock"
        with seed_lock.open("a+", encoding="utf-8") as lock_fh:
            _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_SH)
            try:
                res = seed_worktree_caches(repo_cfg, wt_path, self.cfg.locks_dir)
            finally:
                _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)

        self.assertTrue(seed_lock.exists())
        self.assertIn("build/network-deps-cache", res["copied"])
        self.assertIn("godot-cpp/src", res["copied"])
        self.assertEqual(res["symlinked"], ["ro_data"])
        for bad_entry in ("../outside_secret.txt", "/etc/passwd", "a/../b", "", "escape_link", "/etc/hosts"):
            self.assertIn(bad_entry, res["rejected"])

        # CoW write isolation: modifying cloned file never affects source
        cloned_ssl = wt_path / "build/network-deps-cache/libssl.a"
        self.assertEqual(cloned_ssl.read_text(encoding="utf-8"), "ORIGINAL_SSL")
        cloned_ssl.write_text("MUTATED_IN_WT", encoding="utf-8")
        self.assertEqual((src_root / "build/network-deps-cache/libssl.a").read_text(encoding="utf-8"), "ORIGINAL_SSL")

        # Existing tracked file in dst directory is NOT overwritten; missing .o files ARE CoW-cloned
        self.assertEqual((wt_path / "godot-cpp/src/tracked.cpp").read_text(encoding="utf-8"), "WT_CHECKED_OUT_CPP")
        self.assertEqual((wt_path / "godot-cpp/src/tracked.o").read_text(encoding="utf-8"), "PREBUILT_OBJ")
        self.assertEqual((wt_path / "godot-cpp/src/nested/sub.o").read_text(encoding="utf-8"), "NESTED_OBJ")
        (wt_path / "godot-cpp/src/tracked.o").write_text("MUTATED_OBJ", encoding="utf-8")
        self.assertEqual((src_root / "godot-cpp/src/tracked.o").read_text(encoding="utf-8"), "PREBUILT_OBJ")

        # Symlink created cleanly
        self.assertTrue((wt_path / "ro_data").is_symlink())
        self.assertEqual((wt_path / "ro_data/info.txt").read_text(encoding="utf-8"), "READONLY_DATA")
        # Escaped files untouched & never created in wt
        self.assertFalse((wt_path / "escape_link").exists())
        self.assertEqual(outside_file.read_text(encoding="utf-8"), "OUTSIDE_SECRET")

    def test_p1a_seed_worktree_caches_cross_volume_and_missing_source(self) -> None:
        import os as _os
        from types import SimpleNamespace
        from unittest.mock import patch
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import seed_worktree_caches

        src_root = self.tmp_path / "xdev_src"
        wt_path = self.tmp_path / "xdev_wt"
        (src_root / "existing_dir").mkdir(parents=True)
        (src_root / "existing_dir/file.bin").write_text("data", encoding="utf-8")
        wt_path.mkdir(parents=True)

        repo_cfg = RepoConfig(
            name="XDEV_REPO",
            path=src_root,
            seed_copy_cow=["existing_dir", "missing_dir"],
            seed_symlinks=["missing_sym"],
        )

        real_stat = _os.stat
        src_resolved = str((src_root / "existing_dir").resolve())

        def _fake_stat(path, *args, **kwargs):
            st = real_stat(path, *args, **kwargs)
            if str(Path(path).resolve()) == src_resolved:
                return SimpleNamespace(st_dev=st.st_dev + 999)
            return st

        with patch("herdr_fleet.git_ops.os.stat", side_effect=_fake_stat):
            res = seed_worktree_caches(repo_cfg, wt_path, self.cfg.locks_dir)

        self.assertEqual(res["copied"], [])
        self.assertEqual(res["symlinked"], [])
        self.assertIn("existing_dir", res["skipped"])
        self.assertIn("missing_dir", res["skipped"])
        self.assertIn("missing_sym", res["skipped"])
        self.assertTrue(any("cross-volume" in w for w in res["warnings"]))
        self.assertFalse((wt_path / "existing_dir").exists())

    def test_p1a_orchestrator_dispatch_hooks_and_cleanup_symlink_passthrough(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import cleanup_subtasks, delete_task_and_resources

        main_repo, _ = self._create_git_repo_with_local_submodule("tc06")
        # Populate untracked CoW cache & read-only symlink source inside main_repo
        (main_repo / "build/net-cache").mkdir(parents=True)
        (main_repo / "build/net-cache/pkg.a").write_text("NET_PKG", encoding="utf-8")
        (main_repo / "ro_cache").mkdir(parents=True)
        (main_repo / "ro_cache/keep.txt").write_text("KEEP_SAFE", encoding="utf-8")

        self.cfg.repos["P1A_REPO"] = RepoConfig(
            name="P1A_REPO",
            path=main_repo,
            default_base="main",
            init_submodules=True,
            seed_copy_cow=["build/net-cache", "missing/optional_cache", "../bad_escape"],
            seed_symlinks=["ro_cache"],
        )

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("P1-A orchestrator hook test", "P1A_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Task 1", "repo": "P1A_REPO", "write_scope": ["a.txt"], "profile": "architect"},
                        {"id": "s2", "title": "Task 2", "repo": "P1A_REPO", "write_scope": ["b.txt"], "profile": "architect"},
                    ]
                },
            )
            disp = dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            self.assertEqual(len(disp["launched"]), 2)

            s1 = db.get_subtask("T001-s1")
            s2 = db.get_subtask("T001-s2")
            assert s1 is not None and s2 is not None
            wt1 = Path(s1["worktree_path"])
            wt2 = Path(s2["worktree_path"])

            # Task worktrees have submodule initialized, CoW copied, symlink created; missing/bad did NOT crash dispatch
            self.assertEqual((wt1 / "deps/sub/hello.txt").read_text(encoding="utf-8"), "from_sub\n")
            self.assertEqual((wt1 / "build/net-cache/pkg.a").read_text(encoding="utf-8"), "NET_PKG")
            self.assertTrue((wt1 / "ro_cache").is_symlink())
            # Warning event logged for rejected ../bad_escape
            events = db.recent_events(limit=30)
            self.assertTrue(any(ev["kind"] == "worktree_seed_warning" for ev in events))

            # report_subtask auto-cleans wt1 (submodule + symlink) without harming main_repo/ro_cache
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="done s1",
                auto_dispatch=False,
            )
            self.assertFalse(wt1.exists())
            self.assertEqual((main_repo / "ro_cache/keep.txt").read_text(encoding="utf-8"), "KEEP_SAFE")

            # Followup worktree does NOT trigger CoW seeding and cleans up safely via close_followup_agent
            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="P1A_REPO",
                profile_name="architect",
                question="check",
                focus=False,
            )
            fw_sub = db.get_subtask(fw["subtask_id"])
            assert fw_sub is not None and fw_sub.get("worktree_path")
            fw_wt = Path(fw_sub["worktree_path"])
            self.assertFalse((fw_wt / "build/net-cache/pkg.a").exists())
            close_followup_agent(self.cfg, db, herdr, fw["subtask_id"])  # type: ignore[arg-type]
            self.assertFalse(fw_wt.exists())
            self.assertEqual((main_repo / "ro_cache/keep.txt").read_text(encoding="utf-8"), "KEEP_SAFE")

            # cleanup_subtasks removes wt2 cleanly while keeping ro_cache intact
            db.update_subtask("T001-s2", status="done")
            cleanup_subtasks(self.cfg, db, herdr, subtask_id="T001-s2", force=True)  # type: ignore[arg-type]
            self.assertFalse(wt2.exists())
            self.assertEqual((main_repo / "ro_cache/keep.txt").read_text(encoding="utf-8"), "KEEP_SAFE")

            # delete_task_and_resources on a fresh task removes submodule+symlink worktree safely
            t2 = db.create_task("P1-A delete hook test", "P1A_REPO")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Del 1", "repo": "P1A_REPO", "write_scope": ["c.txt"], "profile": "architect"}]},
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t2["id"])  # type: ignore[arg-type]
            s_del = db.get_subtask(f"{t2['id']}-s1")
            assert s_del is not None
            wt_del = Path(s_del["worktree_path"])
            self.assertTrue((wt_del / "ro_cache").is_symlink())
            del_res = delete_task_and_resources(self.cfg, db, herdr, t2["id"])  # type: ignore[arg-type]
            self.assertEqual(del_res["warnings"], [])
            self.assertFalse(wt_del.exists())
            self.assertEqual((main_repo / "ro_cache/keep.txt").read_text(encoding="utf-8"), "KEEP_SAFE")

    def test_p1b_config_pool_fields_defaults_and_upsert(self) -> None:
        from herdr_fleet.config import FleetConfig, RepoConfig, upsert_repo_in_config

        # 1. FleetConfig defaults, InitVar pool_root, pool_root_override, and property setter
        fc_default = FleetConfig(worktree_root=self.tmp_path / "wt_base" / "fleet")
        self.assertEqual(fc_default.max_concurrent_builds, 2)
        self.assertEqual(fc_default.pool_root, self.tmp_path / "wt_base" / "pool")

        custom_pool = self.tmp_path / "custom_pool"
        fc_init = FleetConfig(worktree_root=self.tmp_path / "wt_base" / "fleet", pool_root=custom_pool)
        self.assertEqual(fc_init.pool_root, custom_pool)
        self.assertEqual(fc_init.pool_root_override, custom_pool)

        setter_pool = self.tmp_path / "setter_pool"
        fc_default.pool_root = setter_pool
        self.assertEqual(fc_default.pool_root, setter_pool)
        fc_default.pool_root = None
        self.assertEqual(fc_default.pool_root, self.tmp_path / "wt_base" / "pool")

        # 2. Legacy TOML without P1-B fields loads with backward-compatible defaults
        legacy_cfg_path = self.tmp_path / "legacy_p1b.toml"
        repo_dir = self.tmp_path / "cfg_repo"
        repo_dir.mkdir()
        legacy_cfg_path.write_text(
            f'[fleet]\nworktree_root = "{(self.tmp_path / "wts" / "fleet").as_posix()}"\n\n'
            f'[repos.OLD]\npath = "{repo_dir.as_posix()}"\ndefault_base = "main"\n',
            encoding="utf-8",
        )
        legacy_cfg = load_config(config_path=legacy_cfg_path, state_dir=self.tmp_path / "legacy_state")
        self.assertEqual(legacy_cfg.max_concurrent_builds, 2)
        self.assertEqual(legacy_cfg.pool_root, self.tmp_path / "wts" / "pool")
        self.assertEqual(legacy_cfg.repos["OLD"].pool_size, 0)
        self.assertEqual(legacy_cfg.repos["OLD"].pool_overflow, "wait")
        self.assertEqual(legacy_cfg.repos["OLD"].pool_preserve, [])

        # 3. Explicit [fleet] pool_root & max_concurrent_builds and repo pool_* round-trip via upsert
        p1b_cfg_path = self.tmp_path / "p1b_cfg.toml"
        p1b_cfg_path.write_text(
            f'[fleet]\nmax_concurrent_builds = 3\npool_root = "{custom_pool.as_posix()}"\n\n',
            encoding="utf-8",
        )
        cfg = load_config(config_path=p1b_cfg_path, state_dir=self.tmp_path / "p1b_state")
        self.assertEqual(cfg.max_concurrent_builds, 3)
        self.assertEqual(cfg.pool_root, custom_pool)

        saved = upsert_repo_in_config(
            cfg,
            name="POOLREPO",
            path=str(repo_dir),
            pool_size=3,
            pool_overflow="ephemeral_cow",
            pool_preserve=["build", "extensions/rmlui/build", "godot-cpp/bin"],
        )
        self.assertEqual(saved.pool_size, 3)
        self.assertEqual(saved.pool_overflow, "ephemeral_cow")
        self.assertEqual(saved.pool_preserve, ["build", "extensions/rmlui/build", "godot-cpp/bin"])

        # Reload & update without passing pool_* -> must preserve existing values
        cfg2 = load_config(config_path=p1b_cfg_path, state_dir=self.tmp_path / "p1b_state")
        self.assertEqual(cfg2.repos["POOLREPO"].pool_size, 3)
        self.assertEqual(cfg2.repos["POOLREPO"].pool_overflow, "ephemeral_cow")
        self.assertEqual(cfg2.repos["POOLREPO"].pool_preserve, ["build", "extensions/rmlui/build", "godot-cpp/bin"])

        updated = upsert_repo_in_config(
            cfg2,
            name="POOLREPO",
            path=str(repo_dir),
            build_hint="updated hint",
        )
        self.assertEqual(updated.pool_size, 3)
        self.assertEqual(updated.pool_overflow, "ephemeral_cow")
        self.assertEqual(updated.pool_preserve, ["build", "extensions/rmlui/build", "godot-cpp/bin"])

        # Rename preserves pool_* fields
        upsert_repo_in_config(
            cfg2,
            name="POOLREPO_V2",
            original_name="POOLREPO",
            path=str(repo_dir),
        )
        cfg3 = load_config(config_path=p1b_cfg_path, state_dir=self.tmp_path / "p1b_state")
        self.assertNotIn("POOLREPO", cfg3.repos)
        self.assertEqual(cfg3.repos["POOLREPO_V2"].pool_size, 3)
        self.assertEqual(cfg3.repos["POOLREPO_V2"].pool_overflow, "ephemeral_cow")
        self.assertEqual(cfg3.repos["POOLREPO_V2"].pool_preserve, ["build", "extensions/rmlui/build", "godot-cpp/bin"])

        # Fail-closed validation on invalid pool_overflow or negative pool_size
        with self.assertRaises(ValueError):
            upsert_repo_in_config(cfg3, name="BAD1", path=str(repo_dir), pool_overflow="invalid_mode")
        with self.assertRaises(ValueError):
            upsert_repo_in_config(cfg3, name="BAD2", path=str(repo_dir), pool_size=-1)

        # RepoConfig default check
        rc_def = RepoConfig(name="DEF", path=repo_dir)
        self.assertEqual(rc_def.pool_size, 0)
        self.assertEqual(rc_def.pool_overflow, "wait")
        self.assertEqual(rc_def.pool_preserve, [])

    def test_p1b_sqlite_legacy_migration_and_worktree_slots_mru_state_machine(self) -> None:
        import json as _json
        import os as _os
        import sqlite3 as _sqlite3
        import time as _time
        from herdr_fleet.git_ops import compute_pool_slot_paths

        # 1. Create a legacy DB WITHOUT worktree_slots table and seed existing tasks/subtasks
        legacy_db = self.tmp_path / "legacy_fleet.db"
        conn = _sqlite3.connect(str(legacy_db))
        conn.executescript(
            """
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'planning',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE subtasks (
                id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                base_branch TEXT NOT NULL DEFAULT 'main',
                pane_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                updated_at TEXT NOT NULL
            );
            INSERT INTO tasks (id, title, repo, description, status, created_at, updated_at)
            VALUES ('T099', 'Legacy Task', 'CORE', 'Keep intact', 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            INSERT INTO subtasks (id, task_id, title, repo, base_branch, status, updated_at)
            VALUES ('T099-s1', 'T099', 'Legacy Sub', 'CORE', 'main', 'running', '2026-01-01T00:00:00Z');
            """
        )
        conn.commit()
        conn.close()

        # 2. Open with new FleetDB -> seamless migration, legacy data 100% intact
        with FleetDB(legacy_db) as db:
            t_old = db.get_task("T099")
            s_old = db.get_subtask("T099-s1")
            self.assertIsNotNone(t_old)
            self.assertIsNotNone(s_old)
            assert t_old is not None and s_old is not None
            self.assertEqual(t_old["title"], "Legacy Task")
            self.assertEqual(s_old["status"], "running")

            tbl = db.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='worktree_slots'"
            ).fetchone()
            idx = db.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_worktree_slots_repo_state'"
            ).fetchone()
            self.assertIsNotNone(tbl)
            self.assertIsNotNone(idx)

            # 3. Register 3 slots, lease all 3, verify idempotent ensure_pool_slots does not overwrite state
            pool_root = self.tmp_path / "pool"
            entries = compute_pool_slot_paths(pool_root, "core-app", 3)
            ensured = db.ensure_pool_slots("core-app", entries)
            self.assertEqual([s["slot_id"] for s in ensured], ["core-app:01", "core-app:02", "core-app:03"])
            self.assertTrue(all(s["state"] == "idle" for s in ensured))

            l1 = db.lease_idle_slot("core-app", subtask_id="T100-s1", task_id="T100", branch="fleet/t100-s1")
            l2 = db.lease_idle_slot("core-app", subtask_id="T100-s2", task_id="T100", branch="fleet/t100-s2")
            l3 = db.lease_idle_slot("core-app", subtask_id="T100-s3", task_id="T100", branch="fleet/t100-s3")
            l4 = db.lease_idle_slot("core-app", subtask_id="T100-s4", task_id="T100", branch="fleet/t100-s4")
            assert l1 is not None and l2 is not None and l3 is not None
            self.assertEqual([l1["slot_id"], l2["slot_id"], l3["slot_id"]], ["core-app:01", "core-app:02", "core-app:03"])
            self.assertIsNone(l4)

            # Re-registering with resolved aliases must NOT reset leased state or duplicate rows
            resolved_entries = [(sid, p.resolve()) for sid, p in entries]
            after_reensure = db.ensure_pool_slots("core-app", resolved_entries)
            self.assertEqual(len(after_reensure), 3)
            self.assertTrue(all(s["state"] == "leased" for s in after_reensure))

            # 4. MRU ordering: release slot-01 first, then slot-02 later -> next lease MUST pick slot-02!
            r1 = db.release_slot("core-app:01", last_branch="fleet/t100-s1")
            _time.sleep(0.01)
            r2 = db.release_slot(entries[1][1].resolve(), last_branch="fleet/t100-s2")
            assert r1 is not None and r2 is not None
            self.assertEqual(r1["state"], "idle")
            self.assertIsNone(r1["subtask_id"])
            self.assertEqual(r2["state"], "idle")
            self.assertGreater(r2["updated_at"], r1["updated_at"])

            mru1 = db.lease_idle_slot("core-app", subtask_id="T101-s1", task_id="T101", branch="fleet/t101-s1")
            mru2 = db.lease_idle_slot("core-app", subtask_id="T101-s2", task_id="T101", branch="fleet/t101-s2")
            assert mru1 is not None and mru2 is not None
            self.assertEqual(mru1["slot_id"], "core-app:02")
            self.assertEqual(mru2["slot_id"], "core-app:01")
            self.assertIsNone(db.lease_idle_slot("core-app", subtask_id="T101-s3", task_id="T101"))

            # 5. pin_paused_slot -> resume_pinned_slot -> release_slot & mark_slot_broken
            pinned = db.pin_paused_slot("T101-s1")
            assert pinned is not None
            self.assertEqual(pinned["slot_id"], "core-app:02")
            self.assertEqual(pinned["state"], "paused_pinned")
            self.assertEqual(pinned["subtask_id"], "T101-s1")
            # Cannot double-pin or lease a paused_pinned slot
            self.assertIsNone(db.pin_paused_slot("T101-s1"))
            self.assertIsNone(db.lease_idle_slot("core-app", subtask_id="T101-s9", task_id="T101"))

            found_by_sub = db.get_pool_slot_by_subtask("T101-s1")
            assert found_by_sub is not None
            self.assertEqual(found_by_sub["slot_id"], "core-app:02")

            resumed = db.resume_pinned_slot("T101-s1", branch="fleet/t101-s1-resumed")
            assert resumed is not None
            self.assertEqual(resumed["state"], "leased")
            self.assertEqual(resumed["last_branch"], "fleet/t101-s1-resumed")
            self.assertIsNone(db.resume_pinned_slot("T101-s1"))

            # Canonical path lookups (raw, resolved, and non-normalized '..')
            raw_p = entries[1][1]
            self.assertEqual(db.get_pool_slot_by_path(raw_p)["slot_id"], "core-app:02")  # type: ignore[index]
            self.assertEqual(db.get_pool_slot_by_path(raw_p.resolve())["slot_id"], "core-app:02")  # type: ignore[index]
            alias_p = raw_p.parent / "dummy" / ".." / raw_p.name
            self.assertEqual(db.get_pool_slot_by_path(alias_p)["slot_id"], "core-app:02")  # type: ignore[index]

            # mark_slot_broken clears ownership and prevents leasing until explicitly released to idle
            broken = db.mark_slot_broken(alias_p)
            assert broken is not None
            self.assertEqual(broken["state"], "broken")
            self.assertIsNone(broken["subtask_id"])
            self.assertIsNone(broken["task_id"])
            self.assertIsNone(db.lease_idle_slot("core-app", subtask_id="T102-s1", task_id="T102"))

            with self.assertRaises(ValueError):
                db.release_slot("core-app:02", state="invalid_state")

            recovered = db.release_slot("core-app:02", state="idle")
            assert recovered is not None
            self.assertEqual(recovered["state"], "idle")

            # 6. Multi-process BEGIN IMMEDIATE atomicity: 4 real processes race for 2 idle slots
            race_entries = compute_pool_slot_paths(pool_root, "RACE_REPO", 2)
            db.ensure_pool_slots("RACE_REPO", race_entries)

        race_code = (
            "import json, pathlib, sys\n"
            f"sys.path.insert(0, {str(ROOT)!r})\n"
            "from herdr_fleet.db import FleetDB\n"
            "db_path, idx = pathlib.Path(sys.argv[1]), sys.argv[2]\n"
            "with FleetDB(db_path) as db:\n"
            "    s = db.lease_idle_slot('RACE_REPO', subtask_id=f'T200-s{idx}', task_id='T200', branch=f'b{idx}')\n"
            "print(json.dumps(s['slot_id'] if s else None))\n"
        )
        procs = [
            subprocess.Popen(
                [sys.executable, "-c", race_code, str(legacy_db), str(i)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={**_os.environ, "PYTHONPATH": str(ROOT)},
            )
            for i in range(4)
        ]
        results = []
        race_outs: list[tuple[int, str, str]] = []
        try:
            for p in procs:
                out, err = p.communicate(timeout=15)
                race_outs.append((p.returncode, out, err))
        finally:
            for p in procs:
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=5)
        for rc, out, err in race_outs:
            self.assertEqual(rc, 0, f"race worker failed: {err}")
            results.append(_json.loads(out.strip()))
        leased_ids = [r for r in results if r is not None]
        self.assertEqual(len(leased_ids), 2)
        self.assertEqual(len(set(leased_ids)), 2)
        self.assertEqual(results.count(None), 2)

    def test_p1b_git_pool_lifecycle_preserve_whitelist_mtime_and_detach(self) -> None:
        import os as _os
        import time as _time
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import (
            acquire_pool_slot,
            compute_pool_slot_paths,
            is_pool_slot_path,
            release_pool_slot,
        )

        # Build a real git repo with local submodule `godot-cpp`, tracked nested dir `extensions/rmlui`,
        # and CoW seed caches in main repo.
        sub_origin = self.tmp_path / "p1b_godot_cpp_origin"
        sub_origin.mkdir(parents=True)
        subprocess.run(["git", "init", "-b", "main", str(sub_origin)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(sub_origin), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(sub_origin), "config", "user.name", "Tester"], check=True)
        (sub_origin / "src").mkdir()
        (sub_origin / "src/core.cpp").write_text("int core() { return 1; }\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(sub_origin), "add", "."], check=True)
        subprocess.run(["git", "-C", str(sub_origin), "commit", "-m", "sub init"], check=True, capture_output=True)

        main_repo = self.tmp_path / "p1b_core_main"
        main_repo.mkdir(parents=True)
        subprocess.run(["git", "init", "-b", "main", str(main_repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(main_repo), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(main_repo), "config", "user.name", "Tester"], check=True)
        (main_repo / "root.txt").write_text("v1\n", encoding="utf-8")
        (main_repo / "unchanged.txt").write_text("stable\n", encoding="utf-8")
        (main_repo / "extensions/rmlui").mkdir(parents=True)
        (main_repo / "extensions/rmlui/SConscript").write_text("# rmlui\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(main_repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(main_repo), "commit", "-m", "root init"], check=True, capture_output=True)
        subprocess.run(
            ["git", "-c", "protocol.file.allow=always", "-C", str(main_repo), "submodule", "add", str(sub_origin), "godot-cpp"],
            check=True,
            capture_output=True,
        )
        subprocess.run(["git", "-C", str(main_repo), "commit", "-m", "add godot-cpp"], check=True, capture_output=True)

        # Create a second base branch `feature_base` touching only `other.txt` (not `unchanged.txt`)
        subprocess.run(["git", "-C", str(main_repo), "checkout", "-b", "feature_base"], check=True, capture_output=True)
        (main_repo / "other.txt").write_text("from feature_base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(main_repo), "add", "other.txt"], check=True)
        subprocess.run(["git", "-C", str(main_repo), "commit", "-m", "add other"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(main_repo), "checkout", "main"], check=True, capture_output=True)

        # Populate CoW seed caches in main repo
        (main_repo / "build/network-deps-cache").mkdir(parents=True)
        (main_repo / "build/network-deps-cache/libssl.a").write_text("SEED_SSL", encoding="utf-8")
        (main_repo / "godot-cpp/bin").mkdir(parents=True)
        (main_repo / "godot-cpp/bin/libgodot.a").write_text("SEED_GODOT", encoding="utf-8")
        (main_repo / "extensions/rmlui/build").mkdir(parents=True)
        (main_repo / "extensions/rmlui/build/librml.a").write_text("SEED_RML", encoding="utf-8")

        pool_root = self.tmp_path / "pool"
        slot_entries = compute_pool_slot_paths(pool_root, "core-app", 2)
        self.assertEqual(slot_entries[0][0], "core-app:01")
        slot_path = slot_entries[0][1]
        self.assertTrue(is_pool_slot_path(slot_path, pool_root))
        self.assertTrue(is_pool_slot_path(slot_path.resolve(), pool_root))
        self.assertFalse(is_pool_slot_path(pool_root, pool_root))
        self.assertFalse(is_pool_slot_path(pool_root / ".." / "fleet" / "T001", pool_root))
        self.assertFalse(is_pool_slot_path(None, pool_root))
        self.assertFalse(is_pool_slot_path("", pool_root))

        repo_cfg = RepoConfig(
            name="core-app",
            path=main_repo,
            default_base="main",
            init_submodules=True,
            pool_size=2,
            pool_preserve=[
                "build",
                "target",
                ".sconsign.dblite",
                "extensions/rmlui/build",
                "untracked_ext/sub/build",
                "godot-cpp/bin",
                "godot-cpp/gen",
                "godot-cpp/src",
            ],
            seed_copy_cow=[
                "build/network-deps-cache",
                "godot-cpp/bin",
                "extensions/rmlui/build",
            ],
        )

        # 1. First acquire initializes worktree, submodule (--reference), CoW seeds, and checks out b1
        acq1 = acquire_pool_slot(
            repo_cfg,
            slot_path,
            branch="fleet/t021-b1",
            base_ref="main",
            locks_dir=self.cfg.locks_dir,
        )
        self.assertTrue(acq1["initialized"])
        self.assertEqual((slot_path / "godot-cpp/src/core.cpp").read_text(encoding="utf-8"), "int core() { return 1; }\n")
        self.assertEqual((slot_path / "build/network-deps-cache/libssl.a").read_text(encoding="utf-8"), "SEED_SSL")
        self.assertEqual((slot_path / "godot-cpp/bin/libgodot.a").read_text(encoding="utf-8"), "SEED_GODOT")
        self.assertEqual((slot_path / "extensions/rmlui/build/librml.a").read_text(encoding="utf-8"), "SEED_RML")
        alt_files = list((main_repo / ".git" / "worktrees").rglob("alternates"))
        self.assertGreaterEqual(len(alt_files), 1)

        # Record mtime & inode of unchanged.txt before sleep and reuse
        st_before = _os.stat(slot_path / "unchanged.txt")
        _time.sleep(0.02)

        # 2. Inject dirty tracked mods, untracked junk, whitelisted build artifacts, and stale gitdir locks
        (slot_path / "root.txt").write_text("DIRTY_ROOT\n", encoding="utf-8")
        (slot_path / "root_junk.tmp").write_text("junk", encoding="utf-8")
        (slot_path / "build/a.o").write_text("OBJ_A", encoding="utf-8")
        (slot_path / "target").mkdir(parents=True)
        (slot_path / "target/dep.rlib").write_text("RLIB", encoding="utf-8")
        (slot_path / ".sconsign.dblite").write_text("SCONSIGN", encoding="utf-8")
        (slot_path / "extensions/rmlui/build/sdk.a").write_text("SDK_A", encoding="utf-8")
        (slot_path / "extensions/rmlui/junk.tmp").write_text("rml_junk", encoding="utf-8")
        (slot_path / "untracked_ext/sub/build").mkdir(parents=True)
        (slot_path / "untracked_ext/sub/build/keep.a").write_text("KEEP_UNTRACKED_NESTED", encoding="utf-8")
        (slot_path / "untracked_ext/junk.tmp").write_text("untracked_junk", encoding="utf-8")
        (slot_path / "godot-cpp/src/core.cpp").write_text("DIRTY_SUB\n", encoding="utf-8")
        (slot_path / "godot-cpp/src/s.o").write_text("SUB_OBJ", encoding="utf-8")
        (slot_path / "godot-cpp/bin/lib.a").write_text("SUB_LIB", encoding="utf-8")
        (slot_path / "godot-cpp/gen").mkdir(parents=True)
        (slot_path / "godot-cpp/gen/g.cpp").write_text("SUB_GEN", encoding="utf-8")
        (slot_path / "godot-cpp/junk.tmp").write_text("sub_junk", encoding="utf-8")

        # Resolve real gitdir (note .git in linked worktree is a file!) and plant stale index.lock + MERGE_HEAD
        gd_out = subprocess.run(
            ["git", "-C", str(slot_path), "rev-parse", "--git-dir"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        gd = Path(gd_out) if Path(gd_out).is_absolute() else (slot_path / gd_out).resolve()
        (gd / "index.lock").write_text("stale", encoding="utf-8")
        head_full = subprocess.run(
            ["git", "-C", str(slot_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        (gd / "MERGE_HEAD").write_text(head_full + "\n", encoding="utf-8")

        # 3. Release pool slot -> clears locks/dirty/junk, preserves ALL whitelist items, detaches HEAD
        rel = release_pool_slot(repo_cfg, slot_path, min_free_disk_gb=0.0, max_slot_cache_gb=25.0)
        self.assertTrue(rel["detached"])
        self.assertFalse(rel["pruned"])
        self.assertFalse((gd / "index.lock").exists())
        self.assertFalse((gd / "MERGE_HEAD").exists())

        # Tracked files restored, junk deleted
        self.assertEqual((slot_path / "root.txt").read_text(encoding="utf-8"), "v1\n")
        self.assertEqual((slot_path / "godot-cpp/src/core.cpp").read_text(encoding="utf-8"), "int core() { return 1; }\n")
        self.assertFalse((slot_path / "root_junk.tmp").exists())
        self.assertFalse((slot_path / "extensions/rmlui/junk.tmp").exists())
        self.assertFalse((slot_path / "untracked_ext/junk.tmp").exists())
        self.assertFalse((slot_path / "godot-cpp/junk.tmp").exists())

        # All pool_preserve artifacts preserved (top-level, nested tracked/untracked, and submodule)
        self.assertEqual((slot_path / "build/a.o").read_text(encoding="utf-8"), "OBJ_A")
        self.assertEqual((slot_path / "target/dep.rlib").read_text(encoding="utf-8"), "RLIB")
        self.assertEqual((slot_path / ".sconsign.dblite").read_text(encoding="utf-8"), "SCONSIGN")
        self.assertEqual((slot_path / "extensions/rmlui/build/sdk.a").read_text(encoding="utf-8"), "SDK_A")
        self.assertEqual((slot_path / "untracked_ext/sub/build/keep.a").read_text(encoding="utf-8"), "KEEP_UNTRACKED_NESTED")
        self.assertEqual((slot_path / "godot-cpp/bin/lib.a").read_text(encoding="utf-8"), "SUB_LIB")
        self.assertEqual((slot_path / "godot-cpp/gen/g.cpp").read_text(encoding="utf-8"), "SUB_GEN")
        self.assertEqual((slot_path / "godot-cpp/src/s.o").read_text(encoding="utf-8"), "SUB_OBJ")

        # HEAD is detached (symbolic-ref HEAD fails), and main repo can delete fleet/t021-b1 without error
        sym = subprocess.run(["git", "-C", str(slot_path), "symbolic-ref", "HEAD"], capture_output=True, text=True)
        self.assertNotEqual(sym.returncode, 0, "expected detached HEAD after release_pool_slot")
        del_br = subprocess.run(
            ["git", "-C", str(main_repo), "branch", "-D", "fleet/t021-b1"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(del_br.returncode, 0, del_br.stderr)

        # 4. Re-acquire warm slot on new branch based on feature_base -> mtime & inode of unchanged.txt preserved!
        acq2 = acquire_pool_slot(
            repo_cfg,
            slot_path,
            branch="fleet/t021-b2",
            base_ref="feature_base",
            locks_dir=self.cfg.locks_dir,
        )
        self.assertFalse(acq2["initialized"])
        self.assertEqual((slot_path / "other.txt").read_text(encoding="utf-8"), "from feature_base\n")
        self.assertEqual((slot_path / "build/a.o").read_text(encoding="utf-8"), "OBJ_A")
        st_after = _os.stat(slot_path / "unchanged.txt")
        self.assertEqual(st_after.st_ino, st_before.st_ino)
        self.assertEqual(st_after.st_mtime_ns, st_before.st_mtime_ns)

    def test_p1b_release_pool_slot_disk_and_cache_watermark_prune(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import acquire_pool_slot, release_pool_slot

        repo = self.tmp_path / "wm_repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Tester"], check=True)
        (repo / "main.rs").write_text("fn main() {}\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        (repo / "build/net-cache").mkdir(parents=True)
        (repo / "build/net-cache/pkg.a").write_text("NET_SEED", encoding="utf-8")

        repo_cfg = RepoConfig(
            name="WMREPO",
            path=repo,
            default_base="main",
            pool_size=1,
            pool_preserve=["build", "target", ".sconsign.dblite"],
            seed_copy_cow=["build/net-cache"],
        )
        slot_path = self.tmp_path / "pool" / "wmrepo" / "slot-01"
        acquire_pool_slot(repo_cfg, slot_path, branch="fleet/wm-1", base_ref="main", locks_dir=self.cfg.locks_dir)

        def _populate_caches() -> None:
            (slot_path / "build").mkdir(parents=True, exist_ok=True)
            (slot_path / "build/obj.bin").write_bytes(b"A" * (128 * 1024))
            (slot_path / "target").mkdir(parents=True, exist_ok=True)
            (slot_path / "target/dep.rlib").write_bytes(b"B" * (128 * 1024))
            (slot_path / ".sconsign.dblite").write_bytes(b"C" * (16 * 1024))

        _populate_caches()

        # 1. Normal watermarks -> no prune
        res_ok = release_pool_slot(repo_cfg, slot_path, min_free_disk_gb=0.0, max_slot_cache_gb=25.0)
        self.assertTrue(res_ok["detached"])
        self.assertFalse(res_ok["pruned"])
        self.assertEqual(res_ok["pruned_items"], [])
        self.assertGreater(res_ok["cache_gb"], 0.0)
        self.assertGreater(res_ok["free_gb"], 0.0)
        self.assertTrue((slot_path / "build/obj.bin").exists())
        self.assertTrue((slot_path / "target/dep.rlib").exists())

        # 2. Tiny max_slot_cache_gb -> triggers prune_build_caches, slot stays reusable
        res_cache = release_pool_slot(repo_cfg, slot_path, min_free_disk_gb=0.0, max_slot_cache_gb=0.0001)
        self.assertTrue(res_cache["detached"])
        self.assertTrue(res_cache["pruned"])
        self.assertIn("build", res_cache["pruned_items"])
        self.assertIn("target", res_cache["pruned_items"])
        self.assertIn(".sconsign.dblite", res_cache["pruned_items"])
        self.assertFalse((slot_path / "build").exists())
        self.assertFalse((slot_path / "target").exists())
        self.assertFalse((slot_path / ".sconsign.dblite").exists())
        wt_chk = subprocess.run(
            ["git", "-C", str(slot_path), "rev-parse", "--is-inside-work-tree"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(wt_chk.returncode, 0)
        self.assertEqual(wt_chk.stdout.strip(), "true")

        # 3. Re-acquiring pruned slot rehydrates missing seed_copy_cow caches automatically
        acq_re = acquire_pool_slot(repo_cfg, slot_path, branch="fleet/wm-2", base_ref="main", locks_dir=self.cfg.locks_dir)
        self.assertFalse(acq_re["initialized"])
        self.assertEqual((slot_path / "build/net-cache/pkg.a").read_text(encoding="utf-8"), "NET_SEED")

        # 4. Huge min_free_disk_gb simulates low disk -> triggers prune_build_caches
        _populate_caches()
        res_disk = release_pool_slot(repo_cfg, slot_path, min_free_disk_gb=999999.0, max_slot_cache_gb=25.0)
        self.assertTrue(res_disk["detached"])
        self.assertTrue(res_disk["pruned"])
        self.assertIn("build", res_disk["pruned_items"])
        self.assertIn("target", res_disk["pruned_items"])
        self.assertFalse((slot_path / "build").exists())
        self.assertFalse((slot_path / "target").exists())

        # Still reusable after low-disk prune
        acq_final = acquire_pool_slot(repo_cfg, slot_path, branch="fleet/wm-3", base_ref="main", locks_dir=self.cfg.locks_dir)
        self.assertEqual(acq_final["branch"], "fleet/wm-3")

    def test_p1b_build_lock_slot_mutex_and_global_concurrency_semaphore(self) -> None:
        import json as _json
        import os as _os

        locks_dir = self.tmp_path / "sem_locks"
        pool_root = self.tmp_path / "sem_pool"
        s1_dir = pool_root / "core" / "slot-01"
        s1_sub = s1_dir / "crates" / "mod"
        s2_dir = pool_root / "core" / "slot-02"
        s3_sub = pool_root / "core" / "slot-03" / "nested" / "dir"
        for d in (s1_sub, s2_dir, s3_sub):
            d.mkdir(parents=True, exist_ok=True)

        runner_code = (
            "import json, os, pathlib, sys, time; "
            f"sys.path.insert(0, {str(ROOT)!r}); "
            "from herdr_fleet.git_ops import run_with_build_lock; "
            "locks_dir = pathlib.Path(sys.argv[1]); "
            "trace_file = pathlib.Path(sys.argv[2]); "
            "tag = sys.argv[3]; "
            "max_conc = int(sys.argv[4]); "
            "slot_key = sys.argv[5] or None; "
            "pool_root = pathlib.Path(sys.argv[6]) if sys.argv[6] else None; "
            "hold_sec = float(sys.argv[7]); "
            "exit_code = int(sys.argv[8]); "
            "inner = ("
            "  'import json, pathlib, sys, time; '"
            "  't0 = time.monotonic(); '"
            "  'time.sleep(float(sys.argv[3])); '"
            "  't1 = time.monotonic(); '"
            "  'open(sys.argv[1], \"a\", encoding=\"utf-8\").write(json.dumps({\"tag\": sys.argv[2], \"t0\": t0, \"t1\": t1}) + chr(10)); '"
            "  'sys.exit(int(sys.argv[4]))'"
            "); "
            "rc = run_with_build_lock("
            "  locks_dir, 'CORE', "
            "  [sys.executable, '-c', inner, str(trace_file), tag, str(hold_sec), str(exit_code)], "
            "  max_concurrent_builds=max_conc, "
            "  slot_lock_key=slot_key, "
            "  pool_root=pool_root, "
            "); "
            "sys.exit(rc)"
        )

        def _max_overlap(records: list[dict[str, float]]) -> int:
            events: list[tuple[float, int]] = []
            for r in records:
                # Apply tiny 15ms margin so boundary handoffs don't create false overlap
                events.append((r["t0"] + 0.015, 1))
                events.append((r["t1"] - 0.015, -1))
            events.sort(key=lambda x: (x[0], x[1]))
            cur = 0
            best = 0
            for _, delta in events:
                cur += delta
                if cur > best:
                    best = cur
            return best

        base_env = {k: v for k, v in _os.environ.items() if k != "HERDR_FLEET_POOL_SLOT"}
        base_env["PYTHONPATH"] = str(ROOT)

        # 1. Three distinct slots (explicit key, env HERDR_FLEET_POOL_SLOT, and pool_root+nested cwd)
        #    with max_concurrent_builds=2 -> peak concurrency MUST be exactly 2!
        trace_sem = self.tmp_path / "sem_trace.jsonl"
        p1 = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_sem), "s1", "2", "core-slot-01", "", "0.35", "0"],
            cwd=str(self.tmp_path),
            env=base_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        p2 = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_sem), "s2", "2", "", "", "0.35", "0"],
            cwd=str(self.tmp_path),
            env={**base_env, "HERDR_FLEET_POOL_SLOT": "core-slot-02"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        p3 = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_sem), "s3", "2", "", str(pool_root), "0.35", "0"],
            cwd=str(s3_sub),
            env=base_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        outs: list[tuple[int, str]] = []
        try:
            for p in (p1, p2, p3):
                _, err = p.communicate(timeout=15)
                outs.append((p.returncode, err))
        finally:
            for p in (p1, p2, p3):
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=5)
        for rc, err in outs:
            self.assertEqual(rc, 0, err)

        sem_records = [_json.loads(ln) for ln in trace_sem.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self.assertEqual(len(sem_records), 3)
        self.assertEqual(_max_overlap(sem_records), 2, f"expected peak concurrency == 2, got records={sem_records}")
        # Verify per-slot lock files and global semaphore files were created (not repo-wide lock!)
        self.assertTrue((locks_dir / "slot-core-slot-01.build.lock").exists())
        self.assertTrue((locks_dir / "slot-core-slot-02.build.lock").exists())
        self.assertTrue((locks_dir / "slot-core-slot-03.build.lock").exists())
        self.assertTrue((locks_dir / "global-build-slot-0.lock").exists())
        self.assertTrue((locks_dir / "global-build-slot-1.lock").exists())
        self.assertFalse((locks_dir / "core.build.lock").exists())

        # 2. Same slot-01 (slot root vs nested subdir via pool_root) with max_concurrent_builds=2 -> STRICTLY serial!
        trace_same = self.tmp_path / "same_slot_trace.jsonl"
        q1 = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_same), "a", "2", "", str(pool_root), "0.30", "0"],
            cwd=str(s1_dir),
            env=base_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        q2 = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_same), "b", "2", "", str(pool_root), "0.30", "0"],
            cwd=str(s1_sub),
            env=base_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        same_outs: list[tuple[int, str]] = []
        try:
            for q in (q1, q2):
                _, err = q.communicate(timeout=15)
                same_outs.append((q.returncode, err))
        finally:
            for q in (q1, q2):
                if q.poll() is None:
                    q.kill()
                    q.wait(timeout=5)
        for rc, err in same_outs:
            self.assertEqual(rc, 0, err)

        same_records = [_json.loads(ln) for ln in trace_same.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self.assertEqual(len(same_records), 2)
        same_records.sort(key=lambda r: r["t0"])
        self.assertEqual(_max_overlap(same_records), 1, f"same slot overlapped: {same_records}")
        self.assertGreaterEqual(same_records[1]["t0"], same_records[0]["t1"] - 0.01)

        # 3. Fault recovery: non-zero exit releases both slot mutex and global semaphore cleanly
        trace_fail = self.tmp_path / "fail_trace.jsonl"
        pf = subprocess.run(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_fail), "fail", "1", "core-slot-01", "", "0.05", "42"],
            cwd=str(self.tmp_path),
            env=base_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(pf.returncode, 42)
        pafter = subprocess.run(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_fail), "after", "1", "core-slot-01", "", "0.05", "0"],
            cwd=str(self.tmp_path),
            env=base_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(pafter.returncode, 0, pafter.stderr)

    # --- P1-B Orchestrator & CLI integration tests (T021-s8) ---

    def _init_temp_git_repo(self, name: str, *, rust: bool = True) -> Path:
        repo = self.tmp_path / name
        repo.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@t.local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Tester"], check=True)
        (repo / "src").mkdir(exist_ok=True)
        (repo / "src" / "lib.rs").write_text("pub fn v() -> i32 { 1 }\n", encoding="utf-8")
        (repo / "docs").mkdir(exist_ok=True)
        (repo / "docs" / "README.md").write_text("# doc\n", encoding="utf-8")
        if rust:
            (repo / "Cargo.toml").write_text('[package]\nname = "demo"\nversion = "0.1.0"\n', encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        return repo

    def test_p1b_orch_smart_bypass_and_cargo_jobs_matrix(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import _compute_cargo_build_jobs, _subtask_needs_pool_slot

        repo_off = RepoConfig(name="NO_POOL", path=self.tmp_path / "np", pool_size=0)
        repo_on = RepoConfig(name="RUST_POOL", path=self.tmp_path / "rp", pool_size=2)

        self.assertFalse(_subtask_needs_pool_slot(repo_off, {"subtask_kind": "task", "write_scope": ["src/a.rs"]}))
        for non_task in ("followup", "merge_push", "test_review"):
            self.assertFalse(
                _subtask_needs_pool_slot(repo_on, {"subtask_kind": non_task, "write_scope": ["src/a.rs"]})
            )
        # Pure doc / local report scopes bypass pool slots
        for doc_scope in (
            ["docs"],
            ["docs/*"],
            ["docs/design.txt"],
            ["local"],
            ["local/t021-s8"],
            ["README.md"],
            ["README"],
            ["sub/README.txt"],
            ["CHANGELOG.md"],
            ["docs/*", "local/out", "README.md"],
        ):
            self.assertFalse(
                _subtask_needs_pool_slot(repo_on, {"subtask_kind": "task", "write_scope": doc_scope}),
                f"expected doc-only scope to bypass pool: {doc_scope}",
            )
        # Source or empty or mixed scopes MUST require pool slot
        for src_scope in ([], ["*"], ["."], ["src/a.rs"], ["docs/*", "src/a.rs"], ["Cargo.toml"]):
            self.assertTrue(
                _subtask_needs_pool_slot(repo_on, {"subtask_kind": "task", "write_scope": src_scope}),
                f"expected source/mixed scope to need pool: {src_scope}",
            )

        # Dynamic CARGO_BUILD_JOBS bounds
        self.assertEqual(_compute_cargo_build_jobs(0), 10)
        self.assertEqual(_compute_cargo_build_jobs(1), 10)
        self.assertEqual(_compute_cargo_build_jobs(2), 5)
        self.assertEqual(_compute_cargo_build_jobs(3), 3)
        self.assertEqual(_compute_cargo_build_jobs(4), 2)
        self.assertEqual(_compute_cargo_build_jobs(5), 2)
        self.assertEqual(_compute_cargo_build_jobs(10), 2)

    def test_p1b_orch_pool_admission_rust_env_and_mru_handoff(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import is_pool_slot_path

        repo_dir = self._init_temp_git_repo("rust_pool_repo", rust=True)
        self.cfg.repos["RUSTPOOL"] = RepoConfig(
            name="RUSTPOOL",
            path=repo_dir,
            default_base="main",
            env={"CARGO_TARGET_DIR": str(repo_dir / "target")},
            pool_size=2,
            pool_overflow="wait",
            pool_preserve=["target"],
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Rust Pool Admission", "RUSTPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s0-doc", "title": "Docs only", "repo": "RUSTPOOL", "write_scope": ["docs/*"], "profile": "architect"},
                        {"id": "s1-src", "title": "Src A", "repo": "RUSTPOOL", "write_scope": ["src/a.rs"], "profile": "architect"},
                        {"id": "s2-src", "title": "Src B", "repo": "RUSTPOOL", "write_scope": ["src/b.rs"], "profile": "architect"},
                        {"id": "s3-src", "title": "Src C", "repo": "RUSTPOOL", "write_scope": ["src/c.rs"], "profile": "architect"},
                    ]
                },
            )
            res = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(res["errors"], [])
            launched_by_id = {item["subtask_id"]: item for item in res["launched"]}
            self.assertEqual(set(launched_by_id.keys()), {f"{t['id']}-s0-doc", f"{t['id']}-s1-src", f"{t['id']}-s2-src"})

            # s3-src held due to pool_size=2 with pool_overflow='wait'
            held_map = dict(res["held"])
            self.assertIn(f"{t['id']}-s3-src", held_map)
            self.assertIn("waiting repo pool slot", held_map[f"{t['id']}-s3-src"])

            # Map pane_id -> injected env
            env_by_pane = {p["pane_id"]: p["env"] for p in herdr.created_panes}

            # s0-doc bypassed pool slot (ephemeral worktree, no HERDR_FLEET_POOL_SLOT, main repo env kept)
            s0_info = launched_by_id[f"{t['id']}-s0-doc"]
            self.assertFalse(is_pool_slot_path(s0_info["worktree"], self.cfg.pool_root))
            self.assertIsNone(s0_info["pool_mode"])
            self.assertNotIn("HERDR_FLEET_POOL_SLOT", env_by_pane[s0_info["pane_id"]])
            self.assertNotIn("CARGO_BUILD_JOBS", env_by_pane[s0_info["pane_id"]])

            # s1-src & s2-src leased slot-01 & slot-02 with independent <slot>/target & CARGO_BUILD_JOBS=5
            s1_info = launched_by_id[f"{t['id']}-s1-src"]
            s2_info = launched_by_id[f"{t['id']}-s2-src"]
            for sinfo in (s1_info, s2_info):
                self.assertTrue(is_pool_slot_path(sinfo["worktree"], self.cfg.pool_root))
                self.assertEqual(sinfo["pool_mode"], "pool")
                e = env_by_pane[sinfo["pane_id"]]
                self.assertEqual(e["CARGO_TARGET_DIR"], str(Path(sinfo["worktree"]) / "target"))
                self.assertEqual(e["CARGO_BUILD_JOBS"], "5")
                self.assertEqual(e["HERDR_FLEET_POOL_SLOT"], sinfo["slot_id"])
            self.assertNotEqual(s1_info["worktree"], s2_info["worktree"])

            # Report s1-src done -> synchronously releases its slot and auto-dispatches s3-src into that MRU slot!
            rep = report_subtask(
                self.cfg,
                db,
                herdr,
                subtask_id=f"{t['id']}-s1-src",
                status="done",
                summary="s1 finished",
            )
            self.assertIsNotNone(rep["dispatched"])
            s3_launched = [x for x in rep["dispatched"]["launched"] if x["subtask_id"] == f"{t['id']}-s3-src"]
            self.assertEqual(len(s3_launched), 1)
            self.assertEqual(s3_launched[0]["worktree"], s1_info["worktree"])
            self.assertEqual(s3_launched[0]["slot_id"], s1_info["slot_id"])
            env_by_pane = {p["pane_id"]: p["env"] for p in herdr.created_panes}
            s3_env = env_by_pane[s3_launched[0]["pane_id"]]
            self.assertEqual(s3_env["CARGO_TARGET_DIR"], str(Path(s1_info["worktree"]) / "target"))
            self.assertEqual(s3_env["CARGO_BUILD_JOBS"], "5")

            # Overflow ephemeral_cow mode: with both slots leased (s2, s3), s4 overflows to ephemeral worktree with 3-way jobs=3
            self.cfg.repos["RUSTPOOL"].pool_overflow = "ephemeral_cow"
            db.upsert_subtask(
                f"{t['id']}-s4-src",
                t["id"],
                "Src D overflow",
                "RUSTPOOL",
                write_scope=["src/d.rs"],
                profile="architect",
            )
            res4 = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res4["launched"]), 1)
            s4_info = res4["launched"][0]
            self.assertEqual(s4_info["subtask_id"], f"{t['id']}-s4-src")
            self.assertEqual(s4_info["pool_mode"], "ephemeral_cow")
            self.assertFalse(is_pool_slot_path(s4_info["worktree"], self.cfg.pool_root))
            env_by_pane = {p["pane_id"]: p["env"] for p in herdr.created_panes}
            s4_env = env_by_pane[s4_info["pane_id"]]
            self.assertEqual(s4_env["CARGO_TARGET_DIR"], str(Path(s4_info["worktree"]) / "target"))
            self.assertEqual(s4_env["CARGO_BUILD_JOBS"], "3")
            self.assertNotIn("HERDR_FLEET_POOL_SLOT", s4_env)

    def test_p1b_orch_pause_pin_resume_and_all_pinned_downgrade(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import is_pool_slot_path
        from herdr_fleet.orchestrator import pause_task, resume_task

        repo_dir = self._init_temp_git_repo("pin_pool_repo", rust=True)
        self.cfg.repos["PINPOOL"] = RepoConfig(
            name="PINPOOL",
            path=repo_dir,
            default_base="main",
            env={"CARGO_TARGET_DIR": str(repo_dir / "target")},
            pool_size=2,
            pool_overflow="wait",
            pool_preserve=["target"],
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Task 1", "PINPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t1["id"],
                {"subtasks": [{"id": "s1", "title": "Work 1", "repo": "PINPOOL", "write_scope": ["src/a.rs"], "profile": "architect"}]},
            )
            t2 = db.create_task("Task 2", "PINPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Work 2", "repo": "PINPOOL", "write_scope": ["src/b.rs"], "profile": "architect"}]},
            )
            res = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res["launched"]), 2)
            lmap = {x["subtask_id"]: x for x in res["launched"]}
            slot1_wt = Path(lmap[f"{t1['id']}-s1"]["worktree"])
            slot2_wt = Path(lmap[f"{t2['id']}-s1"]["worktree"])
            self.assertTrue(is_pool_slot_path(slot1_wt, self.cfg.pool_root))
            self.assertTrue(is_pool_slot_path(slot2_wt, self.cfg.pool_root))

            # Plant uncommitted modifications + build cache in both slots
            (slot1_wt / "src" / "lib.rs").write_text("pub fn v() -> i32 { 101 }\n", encoding="utf-8")
            (slot1_wt / "wip_t1.txt").write_text("uncommitted_t1", encoding="utf-8")
            (slot1_wt / "target").mkdir(exist_ok=True)
            (slot1_wt / "target" / "t1.rlib").write_text("CACHE_T1", encoding="utf-8")
            (slot2_wt / "src" / "lib.rs").write_text("pub fn v() -> i32 { 202 }\n", encoding="utf-8")
            (slot2_wt / "wip_t2.txt").write_text("uncommitted_t2", encoding="utf-8")

            # Pause both tasks -> both slots MUST become paused_pinned preserving edits
            pause_task(self.cfg, db, herdr, t1["id"])
            pause_task(self.cfg, db, herdr, t2["id"])

            slots_after_pause = {s["subtask_id"]: s for s in db.list_pool_slots("PINPOOL")}
            self.assertEqual(slots_after_pause[f"{t1['id']}-s1"]["state"], "paused_pinned")
            self.assertEqual(slots_after_pause[f"{t2['id']}-s1"]["state"], "paused_pinned")
            self.assertEqual((slot1_wt / "wip_t1.txt").read_text(encoding="utf-8"), "uncommitted_t1")
            self.assertEqual((slot2_wt / "wip_t2.txt").read_text(encoding="utf-8"), "uncommitted_t2")

            # All 2 slots pinned -> new task T3 MUST auto-downgrade to L2 ephemeral_cow without deadlock!
            t3 = db.create_task("Urgent Task 3", "PINPOOL", status="queued", priority="P0")
            apply_plan(
                self.cfg,
                db,
                t3["id"],
                {"subtasks": [{"id": "s1", "title": "Urgent Work", "repo": "PINPOOL", "write_scope": ["src/c.rs"], "profile": "architect"}]},
            )
            res3 = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res3["launched"]), 1, f"expected L2 downgrade launch, got {res3}")
            t3_info = res3["launched"][0]
            self.assertEqual(t3_info["subtask_id"], f"{t3['id']}-s1")
            self.assertEqual(t3_info["pool_mode"], "ephemeral_cow")
            self.assertFalse(is_pool_slot_path(t3_info["worktree"], self.cfg.pool_root))
            env_by_pane = {p["pane_id"]: p["env"] for p in herdr.created_panes}
            self.assertEqual(env_by_pane[t3_info["pane_id"]]["CARGO_TARGET_DIR"], str(Path(t3_info["worktree"]) / "target"))

            # Resume T1 -> reuses original slot1_wt (paused_pinned -> leased) with uncommitted edits intact!
            res_resume = resume_task(self.cfg, db, herdr, t1["id"], auto_dispatch=True)
            self.assertIsNotNone(res_resume["dispatched"])
            r_launched = res_resume["dispatched"]["launched"]
            self.assertEqual(len(r_launched), 1)
            self.assertEqual(r_launched[0]["subtask_id"], f"{t1['id']}-s1")
            self.assertEqual(r_launched[0]["pool_mode"], "resume_pinned")
            self.assertEqual(Path(r_launched[0]["worktree"]), slot1_wt)

            slot1_db = db.get_pool_slot_by_path(slot1_wt)
            assert slot1_db is not None
            self.assertEqual(slot1_db["state"], "leased")
            self.assertEqual(slot1_db["subtask_id"], f"{t1['id']}-s1")
            self.assertEqual((slot1_wt / "src" / "lib.rs").read_text(encoding="utf-8"), "pub fn v() -> i32 { 101 }\n")
            self.assertEqual((slot1_wt / "wip_t1.txt").read_text(encoding="utf-8"), "uncommitted_t1")
            self.assertEqual((slot1_wt / "target" / "t1.rlib").read_text(encoding="utf-8"), "CACHE_T1")

    def test_p1b_orch_large_artifacts_os_rename_and_reclaim_protection(self) -> None:
        import os as _os
        from unittest import mock
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import archive_untracked_artifacts as real_archive_fn
        from herdr_fleet.orchestrator import cleanup_subtasks, delete_task_and_resources

        repo_dir = self._init_temp_git_repo("reclaim_pool_repo", rust=True)
        self.cfg.repos["RECPOOL"] = RepoConfig(
            name="RECPOOL",
            path=repo_dir,
            default_base="main",
            pool_size=2,
            pool_overflow="wait",
            pool_preserve=["build", "target"],
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Large Artifact Pool Task", "RECPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t1["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Heavy output", "repo": "RECPOOL", "write_scope": ["src/a.rs"], "profile": "architect"},
                        {"id": "s2", "title": "Cleanup test", "repo": "RECPOOL", "write_scope": ["src/b.rs"], "profile": "architect"},
                        {"id": "s3-doc", "title": "Ephemeral doc", "repo": "RECPOOL", "write_scope": ["docs/*"], "profile": "architect"},
                    ]
                },
            )
            res = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res["launched"]), 3)
            lmap = {x["subtask_id"]: x for x in res["launched"]}
            slot1_wt = Path(lmap[f"{t1['id']}-s1"]["worktree"])
            slot2_wt = Path(lmap[f"{t1['id']}-s2"]["worktree"])
            doc_wt = Path(lmap[f"{t1['id']}-s3-doc"]["worktree"])

            # Create preserved build cache + oversized untracked local/ deliverable in slot1_wt
            (slot1_wt / "build").mkdir(exist_ok=True)
            (slot1_wt / "build" / "keep.o").write_text("KEEP_OBJ", encoding="utf-8")
            big_dir = slot1_wt / "local" / f"{t1['id']}-s1"
            big_dir.mkdir(parents=True, exist_ok=True)
            big_file = big_dir / "trace.log"
            big_file.write_bytes(b"X" * 4096)
            orig_ino = _os.stat(big_file).st_ino

            # Trigger real archive_untracked_artifacts with small threshold (1024 bytes) -> preserve_worktree=True
            def _archive_low_cap(**kwargs):
                kwargs["max_total_bytes"] = 1024
                return real_archive_fn(**kwargs)

            with mock.patch("herdr_fleet.orchestrator.archive_untracked_artifacts", side_effect=_archive_low_cap):
                report_subtask(
                    self.cfg,
                    db,
                    herdr,
                    subtask_id=f"{t1['id']}-s1",
                    status="done",
                    summary="done with large local artifact",
                    auto_dispatch=False,
                )

            # Verify same-volume os.rename moved local/ into artifacts/<TASK>/<SUB>/preserved_local
            preserved_file = (
                self.cfg.artifacts_dir / t1["id"] / f"{t1['id']}-s1" / "preserved_local" / f"{t1['id']}-s1" / "trace.log"
            )
            self.assertTrue(preserved_file.exists(), f"missing moved artifact at {preserved_file}")
            self.assertEqual(_os.stat(preserved_file).st_ino, orig_ino)
            self.assertEqual(preserved_file.read_bytes(), b"X" * 4096)
            self.assertFalse((slot1_wt / "local").exists())

            # Slot 1 MUST remain on disk, detached HEAD, idle in DB, and keep build/keep.o
            self.assertTrue(slot1_wt.is_dir())
            self.assertEqual((slot1_wt / "build" / "keep.o").read_text(encoding="utf-8"), "KEEP_OBJ")
            sym1 = subprocess.run(["git", "-C", str(slot1_wt), "symbolic-ref", "HEAD"], capture_output=True, text=True)
            self.assertNotEqual(sym1.returncode, 0)
            slot1_row = db.get_pool_slot_by_path(slot1_wt)
            assert slot1_row is not None
            self.assertEqual(slot1_row["state"], "idle")

            # cleanup_subtasks on s2 (in slot2_wt) MUST release slot2 without deleting directory
            (slot2_wt / "target").mkdir(exist_ok=True)
            (slot2_wt / "target" / "keep.rlib").write_text("KEEP_RLIB", encoding="utf-8")
            db.update_subtask(f"{t1['id']}-s2", status="done")
            cleanup_subtasks(self.cfg, db, herdr, subtask_id=f"{t1['id']}-s2", force=True)
            self.assertTrue(slot2_wt.is_dir())
            self.assertEqual((slot2_wt / "target" / "keep.rlib").read_text(encoding="utf-8"), "KEEP_RLIB")
            sym2 = subprocess.run(["git", "-C", str(slot2_wt), "symbolic-ref", "HEAD"], capture_output=True, text=True)
            self.assertNotEqual(sym2.returncode, 0)
            slot2_row = db.get_pool_slot_by_path(slot2_wt)
            assert slot2_row is not None
            self.assertEqual(slot2_row["state"], "idle")

            # delete_task_and_resources on a task with leased pool slot + ephemeral doc worktree:
            # pool slot MUST survive & become idle; ephemeral worktree MUST be deleted.
            t2 = db.create_task("Delete Protection Task", "RECPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t2["id"],
                {"subtasks": [{"id": "s1", "title": "Leased work", "repo": "RECPOOL", "write_scope": ["src/z.rs"], "profile": "architect"}]},
            )
            res2 = dispatch_ready(self.cfg, db, herdr, task_id=t2["id"])
            del_slot_wt = Path(res2["launched"][0]["worktree"])
            self.assertTrue(del_slot_wt.is_dir())
            delete_task_and_resources(self.cfg, db, herdr, t2["id"])
            self.assertTrue(del_slot_wt.is_dir())
            del_slot_row = db.get_pool_slot_by_path(del_slot_wt)
            assert del_slot_row is not None
            self.assertEqual(del_slot_row["state"], "idle")
            self.assertIsNone(del_slot_row["subtask_id"])

            # Delete t1 -> ephemeral doc_wt IS deleted while pool slots remain intact
            self.assertTrue(doc_wt.exists())
            delete_task_and_resources(self.cfg, db, herdr, t1["id"])
            self.assertFalse(doc_wt.exists())
            self.assertTrue(slot1_wt.is_dir())
            self.assertTrue(slot2_wt.is_dir())

    def test_p1b_orch_fault_injection_slot_rollback_and_real_herdr_cleanup_script(self) -> None:
        from unittest import mock
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import GitOpsError
        from herdr_fleet.herdr_client import HerdrClient
        from herdr_fleet.orchestrator import _schedule_post_done_cleanup, pause_task, resume_task

        repo_dir = self._init_temp_git_repo("fault_pool_repo", rust=True)
        self.cfg.repos["FLTPOOL"] = RepoConfig(
            name="FLTPOOL",
            path=repo_dir,
            default_base="main",
            pool_size=1,
            pool_overflow="wait",
            pool_preserve=["target"],
        )
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Fault Task", "FLTPOOL", status="queued")
            apply_plan(
                self.cfg,
                db,
                t1["id"],
                {"subtasks": [{"id": "s1", "title": "Will fail", "repo": "FLTPOOL", "write_scope": ["src/a.rs"], "profile": "architect"}]},
            )

            # 1. acquire_pool_slot failure -> slot marked broken (never leaked as leased)
            with mock.patch("herdr_fleet.orchestrator.acquire_pool_slot", side_effect=GitOpsError("simulated corrupt slot")):
                res1 = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res1["launched"]), 0)
            self.assertEqual(len(res1["errors"]), 1)
            slot = db.get_pool_slot("FLTPOOL:01")
            assert slot is not None
            self.assertEqual(slot["state"], "broken")
            self.assertIsNone(slot["subtask_id"])

            # Recover slot to idle
            db.release_slot("FLTPOOL:01", state="idle")

            # 2. agent_start failure on newly leased slot -> rolls back slot to idle (no leak)
            with mock.patch.object(herdr, "agent_start", side_effect=RuntimeError("pane boom")):
                res2 = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res2["launched"]), 0)
            self.assertEqual(len(res2["errors"]), 1)
            slot = db.get_pool_slot("FLTPOOL:01")
            assert slot is not None
            self.assertEqual(slot["state"], "idle")
            self.assertIsNone(slot["subtask_id"])

            # 3. Normal launch -> pause -> resume fails agent_start -> rolls back to paused_pinned & keeps edits
            res3 = dispatch_ready(self.cfg, db, herdr)
            self.assertEqual(len(res3["launched"]), 1)
            slot_wt = Path(res3["launched"][0]["worktree"])
            (slot_wt / "wip_fault.txt").write_text("must_survive", encoding="utf-8")
            pause_task(self.cfg, db, herdr, t1["id"])
            with mock.patch.object(herdr, "agent_start", side_effect=RuntimeError("resume boom")):
                resume_task(self.cfg, db, herdr, t1["id"], auto_dispatch=True)
            slot = db.get_pool_slot("FLTPOOL:01")
            assert slot is not None
            self.assertEqual(slot["state"], "paused_pinned")
            self.assertEqual(slot["subtask_id"], f"{t1['id']}-s1")
            self.assertEqual((slot_wt / "wip_fault.txt").read_text(encoding="utf-8"), "must_survive")

        # 4. Real HerdrClient delayed cleanup script for pool slot NEVER calls git worktree remove or rmtree
        captured: list[list[str]] = []

        def _fake_popen(cmd, **kwargs):
            captured.append(list(cmd))
            return mock.MagicMock()

        with mock.patch("herdr_fleet.orchestrator.subprocess.Popen", side_effect=_fake_popen):
            _schedule_post_done_cleanup(
                HerdrClient(binary="herdr"),
                tab_id="w1:t1",
                repo_path=str(repo_dir),
                worktree_path=str(self.cfg.pool_root / "fltpool" / "slot-01"),
                is_pool_slot=True,
                config_path=str(self.cfg.config_path),
                state_dir=str(self.cfg.state_dir),
                repo_name="FLTPOOL",
                last_branch="fleet/t001-s1",
                auto_dispatch=True,
            )
        self.assertEqual(len(captured), 1)
        script_body = captured[0][2]
        self.assertIn("reclaim_worktree", script_body)
        self.assertNotIn("worktree', 'remove'", script_body)
        self.assertNotIn("rmtree", script_body)

    def test_p1b_cli_pool_commands_and_build_lock_semaphore_wiring(self) -> None:
        import json as _json
        import os as _os

        repo_dir = self._init_temp_git_repo("cli_pool_repo", rust=True)
        cli_cfg_path = self.tmp_path / "cli_pool_config.toml"
        cli_state_dir = self.tmp_path / "cli_pool_state"
        cli_wt_root = self.tmp_path / "cli_wt" / "fleet"
        cli_pool_root = self.tmp_path / "cli_wt" / "pool"
        cli_cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    "max_concurrent_builds = 2",
                    f'worktree_root = "{cli_wt_root}"',
                    f'pool_root = "{cli_pool_root}"',
                    "",
                    "[repos.CLIREPO]",
                    f'path = "{repo_dir}"',
                    'default_base = "main"',
                    "pool_size = 2",
                    'pool_overflow = "wait"',
                    'pool_preserve = ["build", "target"]',
                    "",
                ]
            ),
            encoding="utf-8",
        )
        cli_bin = ROOT / "bin" / "herdr-fleet"
        cli_env = {k: v for k, v in _os.environ.items() if k != "HERDR_FLEET_POOL_SLOT"}
        cli_env["HERDR_FLEET_STATE_DIR"] = str(cli_state_dir)
        cli_env["PYTHONPATH"] = str(ROOT)

        def _run_cli(*args: str, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [sys.executable, str(cli_bin), "--config", str(cli_cfg_path), *args],
                cwd=str(cwd) if cwd else None,
                env=cli_env,
                capture_output=True,
                text=True,
                timeout=20,
            )

        # 1. pool status --json before init -> 2 idle slots, on_disk=False
        p_st0 = _run_cli("pool", "status", "--json")
        self.assertEqual(p_st0.returncode, 0, p_st0.stderr)
        st0 = _json.loads(p_st0.stdout)
        self.assertEqual(st0["max_concurrent_builds"], 2)
        self.assertEqual(len(st0["slots"]), 2)
        self.assertTrue(all(not s["on_disk"] and s["state"] == "idle" for s in st0["slots"]))

        # 2. pool init --repo CLIREPO --json -> creates both slots on disk
        p_init = _run_cli("pool", "init", "--repo", "CLIREPO", "--json")
        self.assertEqual(p_init.returncode, 0, p_init.stderr)
        init_data = _json.loads(p_init.stdout)
        self.assertEqual(len(init_data["slots"]), 2)
        self.assertTrue(all(s["status"] == "initialized" for s in init_data["slots"]))

        slot1 = Path(st0["slots"][0]["slot_path"])
        slot2 = Path(st0["slots"][1]["slot_path"])
        self.assertTrue((slot1 / ".git").exists())
        self.assertTrue((slot2 / ".git").exists())

        # Populate caches in both slots; lease slot2 in DB
        (slot1 / "target").mkdir(exist_ok=True)
        (slot1 / "target" / "a.rlib").write_bytes(b"A" * (64 * 1024))
        (slot2 / "target").mkdir(exist_ok=True)
        (slot2 / "target" / "b.rlib").write_bytes(b"B" * (64 * 1024))

        with FleetDB(cli_state_dir / "fleet.db") as db:
            # Make slot2 MRU or directly lease via slot1/slot2
            db.release_slot("CLIREPO:02")
            leased = db.lease_idle_slot("CLIREPO", subtask_id="T99-s1", task_id="T99", branch="fleet/t99-s1")
            assert leased is not None
            self.assertEqual(leased["slot_id"], "CLIREPO:02")

        # 3. pool status --json reflects on_disk=True and cache_bytes > 0
        p_st1 = _run_cli("pool", "status", "--repo", "CLIREPO", "--json")
        self.assertEqual(p_st1.returncode, 0, p_st1.stderr)
        st1 = _json.loads(p_st1.stdout)
        by_sid = {s["slot_id"]: s for s in st1["slots"]}
        self.assertTrue(by_sid["CLIREPO:01"]["on_disk"])
        self.assertGreater(by_sid["CLIREPO:01"]["cache_bytes"], 0)
        self.assertEqual(by_sid["CLIREPO:02"]["state"], "leased")

        # 4. pool prune prunes idle slot1, skips leased slot2, and preserves slot1 directory!
        p_pr = _run_cli("pool", "prune", "--repo", "CLIREPO", "--json")
        self.assertEqual(p_pr.returncode, 0, p_pr.stderr)
        pr_data = _json.loads(p_pr.stdout)
        self.assertEqual([x["slot_id"] for x in pr_data["pruned"]], ["CLIREPO:01"])
        self.assertIn("target", pr_data["pruned"][0]["removed_items"])
        self.assertGreater(pr_data["total_freed_bytes"], 0)
        self.assertEqual([x["slot_id"] for x in pr_data["skipped"]], ["CLIREPO:02"])
        self.assertTrue((slot1 / ".git").exists())
        self.assertFalse((slot1 / "target").exists())
        self.assertTrue((slot2 / "target" / "b.rlib").exists())

        # 5. Pin slot2 -> prune without --all skips it; prune --all prunes it while keeping directory!
        with FleetDB(cli_state_dir / "fleet.db") as db:
            db.pin_paused_slot("T99-s1")
        p_pr_noall = _run_cli("pool", "prune", "--repo", "CLIREPO", "--json")
        self.assertEqual(p_pr_noall.returncode, 0, p_pr_noall.stderr)
        self.assertIn("CLIREPO:02", [x["slot_id"] for x in _json.loads(p_pr_noall.stdout)["skipped"]])
        self.assertTrue((slot2 / "target" / "b.rlib").exists())

        p_pr_all = _run_cli("pool", "prune", "--repo", "CLIREPO", "--all", "--json")
        self.assertEqual(p_pr_all.returncode, 0, p_pr_all.stderr)
        self.assertIn("CLIREPO:02", [x["slot_id"] for x in _json.loads(p_pr_all.stdout)["pruned"]])
        self.assertFalse((slot2 / "target").exists())
        self.assertTrue((slot2 / ".git").exists())

        # 6. build-lock passes max_concurrent_builds & pool_root -> creates slot lock + global semaphore file
        p_bl = _run_cli("build-lock", "CLIREPO", "--", sys.executable, "-c", "print('ok')", cwd=slot1)
        self.assertEqual(p_bl.returncode, 0, p_bl.stderr)
        self.assertEqual(p_bl.stdout.strip(), "ok")
        locks_dir = cli_state_dir / "locks"
        self.assertTrue((locks_dir / "slot-clirepo-slot-01.build.lock").exists())
        self.assertTrue((locks_dir / "global-build-slot-0.lock").exists())
        self.assertFalse((locks_dir / "clirepo.build.lock").exists())

    # --- QA Integration & Anti-Cheat Regression Tests (T021-s9) ---

    def test_qa_p1a_seed_lock_ex_blocks_seed_and_dst_symlink_parent_escape_rejected(self) -> None:
        import os as _os
        import time as _time
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import seed_worktree_caches

        src_root = self.tmp_path / "qa_seed_src"
        wt_path = self.tmp_path / "qa_seed_wt"
        outside_dir = self.tmp_path / "qa_outside_dir"
        (src_root / "cache_ok").mkdir(parents=True)
        (src_root / "cache_ok" / "data.a").write_text("CACHE_OK", encoding="utf-8")
        (src_root / "escape_dir" / "nested").mkdir(parents=True)
        (src_root / "escape_dir" / "nested" / "payload.bin").write_text("PAYLOAD", encoding="utf-8")
        wt_path.mkdir(parents=True)
        outside_dir.mkdir(parents=True)
        # Plant a symlink parent inside wt_path pointing outside wt_path
        _os.symlink(outside_dir, wt_path / "escape_dir")

        repo_cfg = RepoConfig(
            name="QASEED",
            path=src_root,
            seed_copy_cow=["cache_ok", "escape_dir/nested"],
        )

        # Spawn a real subprocess holding LOCK_EX on qaseed.seed.lock for 0.30s;
        # seed_worktree_caches (LOCK_SH) MUST wait until LOCK_EX is released.
        self.cfg.locks_dir.mkdir(parents=True, exist_ok=True)
        lock_file = self.cfg.locks_dir / "qaseed.seed.lock"
        ready_flag = self.tmp_path / "lock_ex_ready"
        holder_code = (
            "import fcntl, pathlib, sys, time; "
            "lf, rf = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]); "
            "fh = lf.open('a+', encoding='utf-8'); "
            "fcntl.flock(fh.fileno(), fcntl.LOCK_EX); "
            "rf.write_text('locked', encoding='utf-8'); "
            "time.sleep(0.32); "
            "fcntl.flock(fh.fileno(), fcntl.LOCK_UN); "
            "fh.close()"
        )
        holder = subprocess.Popen(
            [sys.executable, "-c", holder_code, str(lock_file), str(ready_flag)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = _time.monotonic() + 5.0
            while not ready_flag.exists() and _time.monotonic() < deadline:
                _time.sleep(0.01)
            self.assertTrue(ready_flag.exists(), "LOCK_EX holder did not acquire lock in time")

            t0 = _time.monotonic()
            res = seed_worktree_caches(repo_cfg, wt_path, self.cfg.locks_dir)
            elapsed = _time.monotonic() - t0
        finally:
            holder.communicate(timeout=10)

        self.assertEqual(holder.returncode, 0)
        self.assertGreaterEqual(elapsed, 0.22, f"seed_worktree_caches was not blocked by LOCK_EX (elapsed={elapsed:.3f}s)")
        self.assertEqual(res["copied"], ["cache_ok"])
        self.assertEqual((wt_path / "cache_ok" / "data.a").read_text(encoding="utf-8"), "CACHE_OK")
        # Symlink parent escape rejected fail-closed; outside_dir remains clean
        self.assertIn("escape_dir/nested", res["rejected"])
        self.assertFalse((outside_dir / "nested").exists())

    def test_qa_p1b_slot_lock_key_canonical_env_vs_cwd_and_rust_target_override(self) -> None:
        import json as _json
        import os as _os
        from herdr_fleet.git_ops import _detect_pool_slot_lock_key

        pool_root = self.tmp_path / "canon_pool"
        slot_dir = pool_root / "core" / "slot-01"
        slot_sub = slot_dir / "modules" / "nav"
        slot_sub.mkdir(parents=True, exist_ok=True)
        locks_dir = self.tmp_path / "canon_locks"

        # Unit check: orchestrator slot_id format ("CORE:01") and cwd format ("core/slot-01") normalize identically
        self.assertEqual(_detect_pool_slot_lock_key(slot_lock_key="CORE:01"), "core-slot-01")
        self.assertEqual(_detect_pool_slot_lock_key(slot_lock_key="core-slot-01"), "core-slot-01")
        self.assertEqual(_detect_pool_slot_lock_key(slot_lock_key="CORE-EXT:02"), "core-ext-slot-02")

        # Multi-process proof: Process A uses HERDR_FLEET_POOL_SLOT="CORE:01" (outside pool cwd),
        # Process B runs inside <pool_root>/core/slot-01/modules/nav WITHOUT env -> MUST strictly serialize!
        trace_file = self.tmp_path / "canon_mutex.jsonl"
        runner_code = (
            "import json, pathlib, sys, time; "
            f"sys.path.insert(0, {str(ROOT)!r}); "
            "from herdr_fleet.git_ops import run_with_build_lock; "
            "locks_dir, trace_file, tag, pool_root_s = sys.argv[1:5]; "
            "inner = ("
            "  'import json, sys, time; '"
            "  't0 = time.monotonic(); time.sleep(0.28); t1 = time.monotonic(); '"
            "  'open(sys.argv[1], \"a\", encoding=\"utf-8\").write(json.dumps({\"tag\": sys.argv[2], \"t0\": t0, \"t1\": t1}) + chr(10))'"
            "); "
            "rc = run_with_build_lock("
            "  pathlib.Path(locks_dir), 'CORE', "
            "  [sys.executable, '-c', inner, trace_file, tag], "
            "  max_concurrent_builds=2, "
            "  pool_root=pathlib.Path(pool_root_s), "
            "); "
            "sys.exit(rc)"
        )
        base_env = {k: v for k, v in _os.environ.items() if k != "HERDR_FLEET_POOL_SLOT"}
        base_env["PYTHONPATH"] = str(ROOT)

        p_env = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_file), "env_slot_id", str(pool_root)],
            cwd=str(self.tmp_path),
            env={**base_env, "HERDR_FLEET_POOL_SLOT": "CORE:01"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        p_cwd = subprocess.Popen(
            [sys.executable, "-c", runner_code, str(locks_dir), str(trace_file), "cwd_nested", str(pool_root)],
            cwd=str(slot_sub),
            env=base_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        outs: list[tuple[int, str]] = []
        try:
            for p in (p_env, p_cwd):
                _, err = p.communicate(timeout=15)
                outs.append((p.returncode, err))
        finally:
            for p in (p_env, p_cwd):
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=5)
        for rc, err in outs:
            self.assertEqual(rc, 0, err)

        recs = [_json.loads(ln) for ln in trace_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self.assertEqual(len(recs), 2)
        recs.sort(key=lambda r: r["t0"])
        self.assertGreaterEqual(recs[1]["t0"], recs[0]["t1"] - 0.01, f"env vs cwd slot mutex overlapped: {recs}")
        self.assertTrue((locks_dir / "slot-core-slot-01.build.lock").exists())
        self.assertFalse((locks_dir / "slot-core-01.build.lock").exists())

        # CLI build-lock Rust CARGO_TARGET_DIR precedence: agent's <slot>/target MUST override config.toml main target
        rust_repo = self._init_temp_git_repo("qa_rust_env_repo", rust=True)
        cfg_path = self.tmp_path / "qa_rust_cfg.toml"
        state_dir = self.tmp_path / "qa_rust_state"
        cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    "max_concurrent_builds = 2",
                    f'pool_root = "{pool_root}"',
                    "",
                    "[repos.RUSTQA]",
                    f'path = "{rust_repo}"',
                    'default_base = "main"',
                    "pool_size = 2",
                    "",
                    "[repos.RUSTQA.env]",
                    f'CARGO_TARGET_DIR = "{rust_repo / "target"}"',
                    'RUST_SHARED_FLAG = "from_repo_toml"',
                    "",
                ]
            ),
            encoding="utf-8",
        )
        cli_bin = ROOT / "bin" / "herdr-fleet"
        slot_target = str(slot_dir / "target")
        probe_out = self.tmp_path / "rust_env_probe.json"
        probe_py = (
            "import json, os, pathlib, sys; "
            "pathlib.Path(sys.argv[1]).write_text(json.dumps({"
            "'CARGO_TARGET_DIR': os.environ.get('CARGO_TARGET_DIR'), "
            "'RUST_SHARED_FLAG': os.environ.get('RUST_SHARED_FLAG')"
            "}), encoding='utf-8')"
        )
        cli_env = {**base_env, "HERDR_FLEET_STATE_DIR": str(state_dir), "HERDR_FLEET_POOL_SLOT": "RUSTQA:01", "CARGO_TARGET_DIR": slot_target}
        cli_env.pop("RUST_SHARED_FLAG", None)
        proc = subprocess.run(
            [sys.executable, str(cli_bin), "--config", str(cfg_path), "build-lock", "RUSTQA", "--", sys.executable, "-c", probe_py, str(probe_out)],
            env=cli_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        got = _json.loads(probe_out.read_text(encoding="utf-8"))
        self.assertEqual(got, {"CARGO_TARGET_DIR": slot_target, "RUST_SHARED_FLAG": "from_repo_toml"})
        self.assertTrue((state_dir / "locks" / "slot-rustqa-slot-01.build.lock").exists())

    def test_qa_p1b_detached_real_herdr_pool_cleanup_corrupt_guard_and_followup_bypass(self) -> None:
        import os as _os
        import time as _time
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import GitOpsError
        from herdr_fleet.herdr_client import HerdrClient
        from herdr_fleet.orchestrator import (
            _preserve_pool_slot_large_artifacts,
            _schedule_post_done_cleanup,
            reclaim_worktree,
        )

        repo_dir = self._init_temp_git_repo("qa_detached_repo", rust=True)
        cfg_path = self.tmp_path / "qa_detached_cfg.toml"
        state_dir = self.tmp_path / "qa_detached_state"
        wt_root = self.tmp_path / "qa_wt" / "fleet"
        pool_root = self.tmp_path / "qa_wt" / "pool"
        cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    "max_concurrent_builds = 2",
                    f'worktree_root = "{wt_root}"',
                    f'pool_root = "{pool_root}"',
                    "",
                    "[repos.DETPOOL]",
                    f'path = "{repo_dir}"',
                    'default_base = "main"',
                    "pool_size = 2",
                    'pool_overflow = "wait"',
                    'pool_preserve = ["target", "build"]',
                    "",
                    "[profiles.architect]",
                    'kind = "agy"',
                    'label = "gem"',
                    "max_concurrent = 4",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        det_cfg = load_config(config_path=cfg_path, state_dir=state_dir)
        det_cfg.guard.enabled = False
        det_cfg.auto_qa_design = False
        herdr = FakeHerdrClient()

        with FleetDB(det_cfg.db_path) as db:
            # 1. Verify spawn_followup_agent on pool_size=2 repo NEVER leases any pool slot
            t = db.create_task("Detached Cleanup Task", "DETPOOL", status="queued")
            fw = spawn_followup_agent(
                det_cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="DETPOOL",
                profile_name="architect",
                question="read-only check",
                focus=False,
            )
            fw_sub = db.get_subtask(fw["subtask_id"])
            assert fw_sub is not None and fw_sub.get("worktree_path")
            self.assertFalse(Path(fw_sub["worktree_path"]).resolve().is_relative_to(pool_root.resolve()))
            self.assertTrue(all(s["state"] == "idle" for s in db.list_pool_slots("DETPOOL")))
            close_followup_agent(det_cfg, db, herdr, fw["subtask_id"])  # type: ignore[arg-type]

            # 2. Dispatch a real task subtask into a pool slot, plant cache + junk, then execute REAL detached cleanup
            apply_plan(
                det_cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Build task", "repo": "DETPOOL", "write_scope": ["src/lib.rs"], "profile": "architect"}]},
            )
            disp = dispatch_ready(det_cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            self.assertEqual(len(disp["launched"]), 1)
            slot_id = disp["launched"][0]["slot_id"]
            slot_wt = Path(disp["launched"][0]["worktree"])
            sub_row = db.get_subtask(f"{t['id']}-s1")
            assert sub_row is not None
            branch_name = sub_row["branch"]

            (slot_wt / "target").mkdir(exist_ok=True)
            (slot_wt / "target" / "cached.rlib").write_text("KEEP_DETACHED_CACHE", encoding="utf-8")
            (slot_wt / "junk.tmp").write_text("REMOVE_ME", encoding="utf-8")

            # Verify _preserve_pool_slot_large_artifacts rejects symlink-parent escape
            outside_secret_dir = self.tmp_path / "qa_outside_secret"
            outside_secret_dir.mkdir()
            outside_secret = outside_secret_dir / "keep_me.txt"
            outside_secret.write_text("MUST_NOT_MOVE", encoding="utf-8")
            _os.symlink(outside_secret_dir, slot_wt / "escape_link_dir")
            moved, _ = _preserve_pool_slot_large_artifacts(
                wt_path=slot_wt,
                archive_dir=det_cfg.artifacts_dir,
                task_id=t["id"],
                subtask_id=f"{t['id']}-s1",
                declared_artifacts=["escape_link_dir/keep_me.txt", "../outside.txt"],
            )
            self.assertEqual(moved, [])
            self.assertTrue(outside_secret.exists())
            self.assertEqual(outside_secret.read_text(encoding="utf-8"), "MUST_NOT_MOVE")
            (slot_wt / "escape_link_dir").unlink()

            # Execute REAL detached HerdrClient pool cleanup subprocess (delay_sec=0.0, binary=/usr/bin/true)
            _schedule_post_done_cleanup(
                HerdrClient(binary="/usr/bin/true"),
                tab_id=None,
                repo_path=str(repo_dir),
                worktree_path=str(slot_wt),
                delay_sec=0.0,
                is_pool_slot=True,
                config_path=str(cfg_path),
                state_dir=str(state_dir),
                repo_name="DETPOOL",
                last_branch=branch_name,
                auto_dispatch=False,
            )

            deadline = _time.monotonic() + 10.0
            slot_after = None
            while _time.monotonic() < deadline:
                slot_after = db.get_pool_slot(slot_id)
                if slot_after and slot_after["state"] == "idle":
                    break
                _time.sleep(0.1)

            assert slot_after is not None
            self.assertEqual(slot_after["state"], "idle", f"detached cleanup did not release slot: {slot_after}")
            self.assertIsNone(slot_after["subtask_id"])
            self.assertEqual(slot_after["last_branch"], branch_name)
            # Slot dir & whitelisted cache MUST survive, junk removed, HEAD detached, branch deletable!
            self.assertTrue(slot_wt.is_dir())
            self.assertEqual((slot_wt / "target" / "cached.rlib").read_text(encoding="utf-8"), "KEEP_DETACHED_CACHE")
            self.assertFalse((slot_wt / "junk.tmp").exists())
            sym = subprocess.run(["git", "-C", str(slot_wt), "symbolic-ref", "HEAD"], capture_output=True, text=True)
            self.assertNotEqual(sym.returncode, 0, "expected detached HEAD after real detached pool cleanup")
            del_br = subprocess.run(["git", "-C", str(repo_dir), "branch", "-D", branch_name], capture_output=True, text=True)
            self.assertEqual(del_br.returncode, 0, del_br.stderr)

            # 3. Direct reclaim_worktree on a corrupted pool slot marks slot broken and NEVER deletes directory
            (slot_wt / ".git").write_text("gitdir: /nonexistent/corrupt/path\n", encoding="utf-8")
            with self.assertRaises(GitOpsError):
                reclaim_worktree(det_cfg, db, "DETPOOL", slot_wt, force=True)
            self.assertTrue(slot_wt.is_dir(), "reclaim_worktree MUST NEVER delete pool slot directory even when corrupt")
            broken_row = db.get_pool_slot(slot_id)
            assert broken_row is not None
            self.assertEqual(broken_row["state"], "broken")

    def test_qa_p1b_cli_pool_human_output_broken_repair_and_fail_closed(self) -> None:
        import json as _json
        import os as _os

        repo_dir = self._init_temp_git_repo("qa_cli_pool_repo", rust=True)
        nopool_dir = self._init_temp_git_repo("qa_cli_nopool_repo", rust=False)
        cli_cfg_path = self.tmp_path / "qa_cli_pool.toml"
        cli_state_dir = self.tmp_path / "qa_cli_pool_state"
        cli_pool_root = self.tmp_path / "qa_cli_wt" / "pool"
        cli_cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    "max_concurrent_builds = 2",
                    f'pool_root = "{cli_pool_root}"',
                    "",
                    "[repos.QAPOOL]",
                    f'path = "{repo_dir}"',
                    'default_base = "main"',
                    "pool_size = 1",
                    'pool_preserve = ["target"]',
                    "",
                    "[repos.NOPOOL]",
                    f'path = "{nopool_dir}"',
                    'default_base = "main"',
                    "pool_size = 0",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        cli_bin = ROOT / "bin" / "herdr-fleet"
        cli_env = {k: v for k, v in _os.environ.items() if k != "HERDR_FLEET_POOL_SLOT"}
        cli_env["HERDR_FLEET_STATE_DIR"] = str(cli_state_dir)
        cli_env["PYTHONPATH"] = str(ROOT)

        def _run(*args: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [sys.executable, str(cli_bin), "--config", str(cli_cfg_path), *args],
                env=cli_env,
                capture_output=True,
                text=True,
                timeout=20,
            )

        # 1. Human-readable pool status / init / prune
        st_txt = _run("pool", "status")
        self.assertEqual(st_txt.returncode, 0, st_txt.stderr)
        self.assertIn("Worktree Pool (max_concurrent_builds=2", st_txt.stdout)
        self.assertIn("QAPOOL:01", st_txt.stdout)

        init_txt = _run("pool", "init", "--repo", "QAPOOL")
        self.assertEqual(init_txt.returncode, 0, init_txt.stderr)
        self.assertIn("QAPOOL:01", init_txt.stdout)
        self.assertIn("[initialized]", init_txt.stdout)

        slot_dir = cli_pool_root / "qapool" / "slot-01"
        (slot_dir / "target").mkdir(exist_ok=True)
        (slot_dir / "target" / "x.rlib").write_bytes(b"Z" * (32 * 1024))

        prune_txt = _run("pool", "prune", "--repo", "QAPOOL")
        self.assertEqual(prune_txt.returncode, 0, prune_txt.stderr)
        self.assertIn("QAPOOL:01", prune_txt.stdout)
        self.assertIn("Total freed:", prune_txt.stdout)

        # 2. Mark slot broken -> pool init repairs it back to idle
        with FleetDB(cli_state_dir / "fleet.db") as db:
            db.mark_slot_broken("QAPOOL:01")
            self.assertEqual(db.get_pool_slot("QAPOOL:01")["state"], "broken")  # type: ignore[index]
        rep_proc = _run("pool", "init", "--repo", "QAPOOL", "--json")
        self.assertEqual(rep_proc.returncode, 0, rep_proc.stderr)
        rep_data = _json.loads(rep_proc.stdout)
        self.assertEqual(rep_data["slots"][0]["status"], "rehydrated")
        with FleetDB(cli_state_dir / "fleet.db") as db:
            self.assertEqual(db.get_pool_slot("QAPOOL:01")["state"], "idle")  # type: ignore[index]

        # 3. Fail-closed on unknown repo and pool_size=0 repo
        bad_repo = _run("pool", "status", "--repo", "DOES_NOT_EXIST")
        self.assertNotEqual(bad_repo.returncode, 0)
        self.assertIn("Unknown repository", bad_repo.stderr)

        zero_pool = _run("pool", "init", "--repo", "NOPOOL")
        self.assertNotEqual(zero_pool.returncode, 0)
        self.assertIn("pool_size=0", zero_pool.stderr)

    def test_agent_name_long_subtask_and_test_review_never_collide(self) -> None:
        # Short names stay unchanged and readable
        self.assertEqual(make_agent_name("T001", "s1-auth", "fast-exec"), "t001-s1-auth-fast-exec")

        # Exact T021-s9 repro: worker vs -tr1 vs -tr2 must never collide after 32-char limit
        worker = make_agent_name("T021", "s9-qa-tests-and-acceptance", "arch-pro")
        rev1 = make_agent_name("T021", "s9-qa-tests-and-acceptance-tr1", "arch-fast")
        rev2 = make_agent_name("T021", "s9-qa-tests-and-acceptance-tr2", "arch-fast")
        self.assertEqual(len({worker, rev1, rev2}), 3)
        self.assertIn("-tr1-", rev1)
        self.assertIn("-tr2-", rev2)

        # Long sibling subtasks sharing an identical 30+ char prefix must not collide
        sib_a = make_agent_name("T099", "s1-implement-multiplayer-sync-server", "arch-pro")
        sib_b = make_agent_name("T099", "s1-implement-multiplayer-sync-client", "arch-pro")
        self.assertNotEqual(sib_a, sib_b)

        # Extreme long -tr suffix stays valid and <= 32 chars
        huge_tr = make_agent_name("T099", "s1-very-long-subtask-name-tr123456789012345", "arch-fast")

        for name in (worker, rev1, rev2, sib_a, sib_b, huge_tr):
            self.assertLessEqual(len(name), 32, name)
            self.assertRegex(name, r"^[a-z][a-z0-9_-]{0,31}$", name)

    def test_spawn_test_review_long_subtask_id_and_live_name_collision_guard(self) -> None:
        from herdr_fleet.orchestrator import spawn_test_reviewer

        class StrictUniqueAgentHerdrClient(FakeHerdrClient):
            def __init__(self, snap: dict | None = None, *, fail_next: bool = False):
                super().__init__(snap)
                self.fail_next = fail_next

            def agent_start(self, *, name: str, kind: str, pane_id: str, agent_args=None, timeout_ms: int = 60000):
                if self.fail_next:
                    self.fail_next = False
                    raise RuntimeError("injected herdr agent_start error")
                live = {str(a.get("name") or "") for a in (self._snap.get("agents") or [])}
                if name in live:
                    raise RuntimeError(f"agent already exists: {name}")
                return super().agent_start(
                    name=name,
                    kind=kind,
                    pane_id=pane_id,
                    agent_args=agent_args,
                    timeout_ms=timeout_ms,
                )

        with FleetDB(self.cfg.db_path) as db:
            task = db.create_task("Long ID TestReview", "core-app")
            long_sid = f"{task['id']}-s9-qa-tests-and-acceptance"
            short_sid = "s9-qa-tests-and-acceptance"
            worker_agent = make_agent_name(task["id"], short_sid, "arch-pro")
            db.upsert_subtask(
                long_sid,
                task["id"],
                "Long QA acceptance subtask",
                "core-app",
                base_branch="main",
                write_scope=["local/qa"],
                depends_on=[],
                profile="architect",
                prompt="run qa",
            )
            db.update_subtask(
                long_sid,
                status="running",
                agent_name=worker_agent,
                pane_id="w4A:p6",
                test_cases=[{"id": "TC-01", "title": "verify", "scenario": "s", "expected": "e"}],
            )

            herdr = StrictUniqueAgentHerdrClient(
                {
                    "agents": [
                        {"name": worker_agent, "pane_id": "w4A:p6", "workspace_id": "w4A", "agent": "agy", "agent_status": "working"}
                    ],
                    "panes": [{"pane_id": "w4A:p6", "workspace_id": "w4A"}],
                    "workspaces": [{"workspace_id": "w4A", "label": f"{task['id']}-qa"}],
                    "tabs": [],
                }
            )

            # 1. Round 1 review succeeds with distinct agent name even while worker is live
            res1 = spawn_test_reviewer(self.cfg, db, herdr, long_sid)
            self.assertTrue(res1["started"])
            self.assertNotEqual(res1["agent_name"], worker_agent)
            self.assertIn("-tr1-", res1["agent_name"])
            self.assertLessEqual(len(res1["agent_name"]), 32)
            rev1_row = db.get_subtask(res1["review_subtask_id"])
            self.assertIsNotNone(rev1_row)
            self.assertEqual(rev1_row["status"], "running")  # type: ignore[index]

            # 2. Pre-occupy expected tr2 name in live snapshot -> live_names dedup picks fresh name
            rev_profile_label = self.cfg.profiles[res1["profile"]].label
            expected_tr2 = make_agent_name(task["id"], f"{short_sid}-tr2", rev_profile_label)
            herdr._snap["agents"].append(
                {"name": expected_tr2, "pane_id": "w99:p1", "workspace_id": "w99", "agent": "agy", "agent_status": "working"}
            )
            res2 = spawn_test_reviewer(self.cfg, db, herdr, long_sid)
            self.assertTrue(res2["started"])
            self.assertNotEqual(res2["agent_name"], expected_tr2)
            self.assertLessEqual(len(res2["agent_name"]), 32)
            self.assertRegex(res2["agent_name"], r"^[a-z][a-z0-9_-]{0,31}$")

            # 3. Negative fault path: agent_start error records summary + test_review_failed event
            herdr.fail_next = True
            with self.assertRaisesRegex(RuntimeError, "injected herdr agent_start error"):
                spawn_test_reviewer(self.cfg, db, herdr, long_sid)
            tr3_row = db.get_subtask(f"{long_sid}-tr3")
            self.assertIsNotNone(tr3_row)
            self.assertEqual(tr3_row["status"], "failed")  # type: ignore[index]
            self.assertIn("injected herdr agent_start error", tr3_row["summary"])  # type: ignore[index]
            events = db.recent_events(limit=10, task_id=task["id"])
            self.assertTrue(
                any(
                    e["kind"] == "test_review_failed"
                    and e["subtask_id"] == f"{long_sid}-tr3"
                    and "injected herdr agent_start error" in e["message"]
                    for e in events
                )
            )

    def test_stale_test_review_failed_suppressed_when_target_or_task_done(self) -> None:
        from herdr_fleet.orchestrator import dismiss_subtask_alert

        with FleetDB(self.cfg.db_path) as db:
            task = db.create_task("Completed Task With Failed TestReview", "core-app", status="running")
            main_sid = f"{task['id']}-s9-qa-tests-and-acceptance"
            rev_sid = f"{main_sid}-tr1"
            db.upsert_subtask(
                main_sid,
                task["id"],
                "Main QA subtask",
                "core-app",
                base_branch="main",
                write_scope=["local/qa"],
                depends_on=[],
                profile="architect",
                prompt="run qa",
            )
            db.update_subtask(main_sid, status="running", agent_name="t1-s9-worker", pane_id="w1:p1")
            db.upsert_subtask(
                rev_sid,
                task["id"],
                f"验收测试用例: {main_sid}",
                "core-app",
                base_branch="main",
                profile="architect-fast",
                prompt=f"target={main_sid}",
                subtask_kind="test_review",
            )
            db.update_subtask(
                rev_sid,
                status="failed",
                agent_name="t1-s9-worker",
                pane_id="w1:p1",
                tab_id="w1:t1",
                herdr_status="working",
            )

            herdr = FakeHerdrClient(
                {
                    "agents": [
                        {"name": "t1-s9-worker", "pane_id": "w1:p1", "workspace_id": "w1", "agent": "agy", "agent_status": "working"}
                    ],
                    "panes": [{"pane_id": "w1:p1", "workspace_id": "w1"}],
                    "workspaces": [{"workspace_id": "w1", "label": "T001-qa"}],
                    "tabs": [],
                }
            )

            # While target main subtask is still running, failed test_review surfaces as alert (with can_resume=False)
            view_running = sync_with_herdr(self.cfg, db, herdr)
            rev_alerts = [a for a in view_running.alerts if a["subtask_id"] == rev_sid]
            self.assertEqual(len(rev_alerts), 1)
            self.assertFalse(rev_alerts[0]["can_resume"])

            # Once main subtask finishes, stale failed test_review must no longer pollute global alerts
            db.update_subtask(main_sid, status="done", pane_id=None, tab_id=None)
            db.recompute_task_status(task["id"])
            view_done = sync_with_herdr(self.cfg, db, herdr)
            self.assertEqual([a for a in view_done.alerts if a["subtask_id"] == rev_sid], [])

            # Manual dismiss also cleans up cleanly without closing shared tabs
            res = dismiss_subtask_alert(self.cfg, db, herdr, rev_sid, reason="cleanup")
            self.assertEqual(res["status"], "dismissed")
            self.assertEqual(db.get_subtask(rev_sid)["status"], "dismissed")  # type: ignore[index]

    def test_dismiss_subtask_alert_http_and_shared_pane_guard(self) -> None:
        import json
        import threading
        import urllib.request
        from herdr_fleet.web_server import create_server

        with FleetDB(self.cfg.db_path) as db:
            task = db.create_task("Dismiss Alert HTTP", "core-app", status="running")
            active_sid = f"{task['id']}-s1"
            failed_rev_sid = f"{task['id']}-s1-tr1"
            queued_sid = f"{task['id']}-s2"

            db.upsert_subtask(active_sid, task["id"], "Active worker", "core-app", base_branch="main", profile="architect")
            db.update_subtask(active_sid, status="running", agent_name="active-w", pane_id="w2:p1", tab_id="w2:t1")

            db.upsert_subtask(
                failed_rev_sid,
                task["id"],
                "Failed reviewer",
                "core-app",
                base_branch="main",
                profile="architect-fast",
                prompt=f"target={active_sid}",
                subtask_kind="test_review",
            )
            db.update_subtask(
                failed_rev_sid,
                status="failed",
                agent_name="active-w",
                pane_id="w2:p1",
                tab_id="w2:t1",
            )

            db.upsert_subtask(queued_sid, task["id"], "Queued worker", "core-app", base_branch="main", profile="architect")
            db.update_subtask(queued_sid, status="ready")
            db.add_event("dispatch_error", "quota hit", task_id=task["id"], subtask_id=queued_sid)

        herdr = FakeHerdrClient({"agents": [], "panes": [], "workspaces": [], "tabs": []})
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            def _post(path: str, payload: dict) -> dict:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            def _get(path: str) -> dict:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            # Before dismiss, both alerts are present
            st0 = _get("/api/state?force=1")
            alert_ids0 = {a["subtask_id"] for a in st0["alerts"]}
            self.assertIn(failed_rev_sid, alert_ids0)
            self.assertIn(queued_sid, alert_ids0)

            # Dismiss failed_rev_sid: must NOT close w2:t1 because active_sid shares pane w2:p1 / tab w2:t1
            r1 = _post("/api/subtask/dismiss", {"subtask_id": failed_rev_sid})
            self.assertTrue(r1["ok"])
            self.assertEqual(r1["result"]["status"], "dismissed")
            self.assertFalse(r1["result"]["closed_tab"])
            self.assertNotIn("w2:t1", herdr.closed_tabs)

            # Dismiss dispatch_error alert on queued_sid: keeps status=ready while clearing alert
            r2 = _post("/api/subtask/dismiss", {"subtask_id": queued_sid})
            self.assertTrue(r2["ok"])
            self.assertTrue(r2["result"]["cleared_dispatch_alert"])
            self.assertEqual(r2["result"]["status"], "ready")

            st1 = _get("/api/state?force=1")
            alert_ids1 = {a["subtask_id"] for a in st1["alerts"]}
            self.assertNotIn(failed_rev_sid, alert_ids1)
            self.assertNotIn(queued_sid, alert_ids1)
        finally:
            server.shutdown()
            server.server_close()

    def test_merge_push_auto_excludes_test_files_when_only_branch_selected(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.git_ops import is_test_file
        from herdr_fleet.orchestrator import spawn_merge_push_agent

        for tp in (
            "tests/test_fleet.py",
            "crates/core-api/tests/accounts.rs",
            "src/engine/session_test.cpp",
            "web/components/panel.spec.ts",
            "web/__tests__/sdk.test.js",
            "tools/test_native_behavior.py",
            "fixtures/sample.json",
        ):
            self.assertTrue(is_test_file(tp), f"Expected test file: {tp}")

        for prod in (
            "src/engine/session.cpp",
            "herdr_fleet/orchestrator.py",
            "web/dashboard.html",
            "docs/architecture.md",
            "crates/core-api/src/latest.rs",
        ):
            self.assertFalse(is_test_file(prod), f"Expected production file: {prod}")

        repo_dir = self.tmp_path / "MP_AUTO_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)

        wt = self.cfg.worktree_root / "T009" / "s1"
        create_worktree(repo_path=repo_dir, worktree_path=wt, branch="fleet/t009-s1", base_ref="main")
        (wt / "src").mkdir(parents=True, exist_ok=True)
        (wt / "tests").mkdir(parents=True, exist_ok=True)
        (wt / "src" / "feature.py").write_text("VALUE = 42\n", encoding="utf-8")
        (wt / "tests" / "test_feature.py").write_text("def test_v(): assert True\n", encoding="utf-8")
        (wt / "src" / "feature_test.rs").write_text("#[test] fn ok() {}\n", encoding="utf-8")
        (wt / "tmp_check.py").write_text("print(1)\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(wt), "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(wt), "commit", "-m", "feature with tests and temp"], check=True, capture_output=True)

        self.cfg.repos["MP_AUTO_REPO"] = RepoConfig(
            name="MP_AUTO_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Auto-select merge files", "MP_AUTO_REPO", task_id="T009")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Impl",
                            "repo": "MP_AUTO_REPO",
                            "write_scope": ["src/feature.py"],
                            "profile": "architect",
                        }
                    ]
                },
            )
            db.update_subtask(
                "T009-s1",
                branch="fleet/t009-s1",
                worktree_path=str(wt),
                integration_branch="fleet/t009-integration",
                status="running",
            )
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T009-s1",
                status="done",
                summary="done",
                auto_dispatch=False,
            )

            # Frontend only picks target branch (no exclude_files field passed)
            mp = spawn_merge_push_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                "T009",
                targets=[{"repo": "MP_AUTO_REPO", "target_branch": "main", "remote": ""}],
                focus=False,
            )
            mp_sid = mp["launched"][0]["subtask_id"]
            brief_txt = (self.cfg.state_dir / "briefs" / f"{mp_sid}.md").read_text(encoding="utf-8")
            self.assertIn("`tests/test_feature.py`", brief_txt)
            self.assertIn("`src/feature_test.rs`", brief_txt)
            self.assertIn("`tmp_check.py`", brief_txt)
            self.assertNotIn("- `src/feature.py`", brief_txt)
            self.assertIn("所有测试文件", brief_txt)

    def test_waiting_on_other_task_shows_waiting_not_blocked(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Active writer task", "core-app", status="running")
            t2 = db.create_task("Waiting task", "core-app", status="queued")
            db.upsert_subtask(
                f"{t1['id']}-s1",
                t1["id"],
                "Writer",
                "core-app",
                base_branch="main",
                write_scope=["src/shared.cpp"],
                profile="architect",
            )
            db.update_subtask(f"{t1['id']}-s1", status="running", agent_name="t1-s1-gem", pane_id="w1:p1")

            # Case 1a: Cross-task overlapping write_scope runs in parallel (NOT held)
            db.upsert_subtask(
                f"{t2['id']}-s1",
                t2["id"],
                "Cross-task parallel editor",
                "core-app",
                base_branch="main",
                write_scope=["src/shared.cpp"],
                profile="architect",
            )
            db.update_subtask(f"{t2['id']}-s1", status="ready")
            sel_cross, held_cross = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual([s["id"] for s in sel_cross], [f"{t2['id']}-s1"])
            self.assertEqual(held_cross, [])

            # Case 1b: Same-task overlapping write_scope IS held as "waiting" (not "blocked")
            db.upsert_subtask(
                f"{t1['id']}-s2",
                t1["id"],
                "Same-task waiter on write scope",
                "core-app",
                base_branch="main",
                write_scope=["src/shared.cpp"],
                profile="architect",
            )
            db.update_subtask(f"{t1['id']}-s2", status="ready")

            herdr = FakeHerdrClient(
                {
                    "agents": [
                        {"name": "t1-s1-gem", "pane_id": "w1:p1", "workspace_id": "w1", "agent": "agy", "agent_status": "working"}
                    ],
                    "panes": [{"pane_id": "w1:p1", "workspace_id": "w1"}],
                    "workspaces": [{"workspace_id": "w1", "label": "T001-w"}],
                    "tabs": [],
                }
            )
            view1 = sync_with_herdr(self.cfg, db, herdr)
            t1_view = {t["id"]: t for t in view1.tasks}[t1["id"]]
            t1_s2_view = {s["id"]: s for s in t1_view["subtasks"]}[f"{t1['id']}-s2"]
            self.assertEqual(t1_s2_view["display_status"], "waiting")
            self.assertIn(f"{t1['id']}-s1", t1_s2_view["waiting_reason"])
            self.assertEqual(t1_view["counts"]["blocked"], 0)
            self.assertEqual(t1_view["counts"]["waiting"], 1)
            self.assertEqual(view1.alerts, [])

            # Case 2: T2-s1 explicitly waiting_on T1-s1 via wait_for_dependencies -> still "waiting", NOT "blocked"
            db.update_subtask(f"{t2['id']}-s1", status="running", agent_name="t2-s1-gem", pane_id="w2:p1")
            wait_for_dependencies(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=f"{t2['id']}-s1",
                dep_ids=[f"{t1['id']}-s1"],
                reason="Wait for T1-s1",
            )
            herdr._snap["agents"].append(
                {"name": "t2-s1-gem", "pane_id": "w2:p1", "workspace_id": "w2", "agent": "agy", "agent_status": "idle"}
            )
            herdr._snap["panes"].append({"pane_id": "w2:p1", "workspace_id": "w2"})
            view2 = sync_with_herdr(self.cfg, db, herdr)
            t2_view2 = {t["id"]: t for t in view2.tasks}[t2["id"]]
            self.assertNotEqual(t2_view2["status"], "blocked")
            self.assertEqual(t2_view2["display_status"], "waiting")
            self.assertEqual(t2_view2["counts"]["blocked"], 0)
            self.assertEqual(t2_view2["counts"]["waiting"], 1)
            self.assertEqual(t2_view2["blocked_agents"], 0)
            self.assertEqual(view2.blocked, 0)
            self.assertEqual(view2.alerts, [])
            ag_t2 = [a for a in view2.agents if a["name"] == "t2-s1-gem"][0]
            self.assertEqual(ag_t2["display_status"], "waiting")

            # Case 3: Explicit report_blocked summary is preserved when agent goes idle (not overwritten by generic stalled text)
            db.update_subtask(
                f"{t1['id']}-s1",
                status="blocked",
                summary="范围越界：需改 migrations/0026/",
                started_at="2020-01-01T00:00:00Z",
            )
            herdr._snap["agents"][0]["agent_status"] = "idle"
            view3 = sync_with_herdr(self.cfg, db, herdr)
            t1_alerts = [a for a in view3.alerts if a["subtask_id"] == f"{t1['id']}-s1"]
            self.assertEqual(len(t1_alerts), 1)
            self.assertEqual(t1_alerts[0]["kind"], "blocked")
            self.assertIn("范围越界", t1_alerts[0]["reason"])
            ag_t1 = [a for a in view3.agents if a["name"] == "t1-s1-gem"][0]
            self.assertEqual(ag_t1["display_status"], "blocked")
            self.assertEqual(view3.blocked, 1)
            self.assertIn("等待关闭 CLI 启动提示框", detect_pane_error("Auto is now the default agent mode\nesc to dismiss"))

    def test_idle_planner_waiting_for_user_surfaces_need_input_alert(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("realm ingress", "CROSS", status="planning")
            db.update_task(
                t["id"],
                planner_agent_name="t001-plan-arch-pro",
                planner_pane_id="w4X:p4",
                planner_tab_id="w4X:t4",
                planner_workspace_id="w4X",
            )
            herdr = FakeHerdrClient(
                {
                    "agents": [
                        {
                            "name": "t001-plan-arch-pro",
                            "pane_id": "w4X:p4",
                            "workspace_id": "w4X",
                            "agent": "agy",
                            "agent_status": "idle",
                        }
                    ],
                    "panes": [{"pane_id": "w4X:p4", "workspace_id": "w4X"}],
                    "workspaces": [{"workspace_id": "w4X", "label": "fleet-planners"}],
                    "tabs": [],
                }
            )
            herdr.pane_outputs["w4X:p4"] = (
                "  缺失上下文\n"
                "  请直接回复补充「ingress」的具体含义与边界，收到后我将立即完成拆解并启动派发。\n"
                "────────────────────────\n"
                ">\n"
                "? for shortcuts   auto · Gemini 2.5 Pro · high\n"
            )
            view = sync_with_herdr(self.cfg, db, herdr)
            t_view = {x["id"]: x for x in view.tasks}[t["id"]]
            self.assertEqual(t_view["display_status"], "planning_need_input")
            self.assertIsNotNone(t_view["planner_alert"])
            self.assertEqual(t_view["planner_alert"]["kind"], "need_input")
            self.assertTrue(t_view["planner_alert"]["can_reply"])
            self.assertIn("ingress", t_view["planner_alert"]["reason"])
            plan_alerts = [a for a in view.alerts if a["task_id"] == t["id"]]
            self.assertEqual(len(plan_alerts), 1)
            self.assertEqual(plan_alerts[0]["kind"], "need_input")
            ag = [a for a in view.agents if a["name"] == "t001-plan-arch-pro"][0]
            self.assertEqual(ag["display_status"], "need_input")

            # Negative case A: Planner waiting on its own background subagents (with Agent footer) -> working, NOT need_input
            herdr.pane_outputs["w4X:p4"] = (
                "  正在等待 core-app 及 proxy-svc/client-app 的基线审计返回。\n"
                "────────────────────────\n"
                ">\n"
                "  ● Agent(research: Proxy & Clients Auditor) · Gemini 2.5 Pro  Messaged Parent Agent · 3m14s\n"
                "────────────────────────\n"
                "? for shortcuts   auto · Gemini 2.5 Pro · high\n"
            )
            view_bg = sync_with_herdr(self.cfg, db, herdr)
            t_bg = {x["id"]: x for x in view_bg.tasks}[t["id"]]
            self.assertEqual(t_bg["display_status"], "planning")
            self.assertIsNone(t_bg["planner_alert"])
            self.assertEqual(view_bg.alerts, [])
            ag_bg = [a for a in view_bg.agents if a["name"] == "t001-plan-arch-pro"][0]
            self.assertEqual(ag_bg["display_status"], "working")

            # Negative case B: Plain status statement waiting on subagents without footer -> NOT need_input
            herdr.pane_outputs["w4X:p4"] = (
                "  已完成 backend-svc 基线审计，正在等待三个只读调研子代理完成审计。\n"
                "────────────────────────\n"
                ">\n"
                "? for shortcuts   auto · Gemini 2.5 Pro · high\n"
            )
            view_bg2 = sync_with_herdr(self.cfg, db, herdr)
            t_bg2 = {x["id"]: x for x in view_bg2.tasks}[t["id"]]
            self.assertEqual(t_bg2["display_status"], "planning")
            self.assertIsNone(t_bg2["planner_alert"])
            self.assertEqual(view_bg2.alerts, [])

    def test_async_followup_launch_queue_retry_delete_and_auto_hide(self) -> None:
        import json
        import threading
        import time as _time
        import urllib.request
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.web_server import create_server

        repo_dir = self.tmp_path / "LQ_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("hi\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        self.cfg.repos["LQ_REPO"] = RepoConfig(name="LQ_REPO", path=repo_dir, default_base="main")

        with FleetDB(self.cfg.db_path) as db:
            t1 = db.create_task("Task one", "LQ_REPO", status="done")
            t2 = db.create_task("Task two", "LQ_REPO", status="done")

        class FlakyHerdr(FakeHerdrClient):
            def __init__(self):
                super().__init__()
                self.fail_starts = 1

            def agent_start(self, *, name, kind, pane_id, agent_args=None, timeout_ms=60000):
                if self.fail_starts > 0:
                    self.fail_starts -= 1
                    raise RuntimeError("simulated herdr timeout")
                return super().agent_start(
                    name=name, kind=kind, pane_id=pane_id, agent_args=agent_args, timeout_ms=timeout_ms
                )

        herdr = FlakyHerdr()
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            def _post(path: str, payload: dict) -> dict:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            def _get(path: str) -> dict:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            # Empty queue initially
            st0 = _get("/api/state")
            self.assertEqual(st0["launch_queue"], [])

            # Enqueue T001 async -> returns immediately with queued=True, then fails on first attempt
            r_enq = _post(
                "/api/task/followup",
                {"task_id": t1["id"], "repo": "LQ_REPO", "question": "check bug", "focus": False, "async_launch": True},
            )
            self.assertTrue(r_enq["ok"])
            self.assertTrue(r_enq["result"]["queued"])
            qid = r_enq["result"]["queue_item"]["id"]

            # Wait briefly for background worker to hit simulated failure
            deadline = _time.monotonic() + 5.0
            failed_item = None
            while _time.monotonic() < deadline:
                lq = _get("/api/state")["launch_queue"]
                if lq and lq[0]["status"] == "failed":
                    failed_item = lq[0]
                    break
                _time.sleep(0.05)
            self.assertIsNotNone(failed_item)
            self.assertIn("simulated herdr timeout", failed_item["error"])  # type: ignore[index]

            # Retry failed item -> succeeds and disappears from launch_queue (auto-hide)
            r_retry = _post("/api/launch-queue/retry", {"id": qid})
            self.assertTrue(r_retry["ok"])
            self.assertEqual(r_retry["item"]["attempts"], 2)

            deadline = _time.monotonic() + 5.0
            while _time.monotonic() < deadline:
                if _get("/api/state")["launch_queue"] == []:
                    break
                _time.sleep(0.05)
            self.assertEqual(_get("/api/state")["launch_queue"], [])

            # Enqueue T002 with failure, then delete it from queue
            herdr.fail_starts = 1
            r_enq2 = _post(
                "/api/task/followup",
                {"task_id": t2["id"], "repo": "LQ_REPO", "focus": False, "async_launch": True},
            )
            qid2 = r_enq2["result"]["queue_item"]["id"]
            deadline = _time.monotonic() + 5.0
            while _time.monotonic() < deadline:
                lq = _get("/api/state")["launch_queue"]
                if lq and lq[0]["id"] == qid2 and lq[0]["status"] == "failed":
                    break
                _time.sleep(0.05)
            r_del = _post("/api/launch-queue/delete", {"id": qid2})
            self.assertTrue(r_del["ok"])
            self.assertEqual(_get("/api/state")["launch_queue"], [])
        finally:
            server.shutdown()
            server.server_close()

    def test_task_reference_snapshot_survives_predecessor_deletion_and_detaches_done_deps(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import delete_task_and_resources

        repo_dir = self.tmp_path / "SNAP_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        # Create predecessor integration branch with a design doc
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "-b", "fleet/t001-integration"], check=True, capture_output=True)
        (repo_dir / "docs").mkdir(exist_ok=True)
        (repo_dir / "docs" / "design.md").write_text("# Design From T001\ncontent\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "docs/design.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add design doc"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "main"], check=True, capture_output=True)

        self.cfg.repos["SNAP_REPO"] = RepoConfig(name="SNAP_REPO", path=repo_dir, default_base="main")
        self.cfg.reports_dir.mkdir(parents=True, exist_ok=True)
        rep1 = self.cfg.reports_dir / "T001-final-proposal.md"
        rep1.write_text("# T001 Final Proposal\nkey decision\n", encoding="utf-8")
        orig_att = self.tmp_path / "orig_spec.md"
        orig_att.write_text("user spec\n", encoding="utf-8")

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Predecessor architecture design",
                repo="SNAP_REPO",
                description="Produce architecture proposal",
                mode="none",
            )
            self.assertEqual(t1["id"], "T001")
            db.upsert_subtask("T001-s1", "T001", "Write proposal", "SNAP_REPO", base_branch="main", profile="architect")
            db.update_subtask(
                "T001-s1",
                status="done",
                summary="Wrote proposal",
                integration_branch="fleet/t001-integration",
                artifacts=["docs/design.md", str(rep1)],
            )
            db.recompute_task_status("T001")

            # Submit T002 referencing T001 in description + external attachment
            t2 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Implement based on T001",
                repo="SNAP_REPO",
                description="Follow the proposal produced by T001",
                attachments=[str(orig_att)],
                mode="none",
            )
            self.assertEqual(t2["id"], "T002")
            t2_refs = self.cfg.tasks_dir / "T002" / "refs"
            self.assertTrue((t2_refs / "T001" / "DIGEST.md").is_file())
            self.assertTrue((t2_refs / "T001" / "reports" / "T001-final-proposal.md").is_file())
            self.assertTrue((t2_refs / "T001" / "repo-snap_repo" / "docs" / "design.md").is_file())
            self.assertTrue((t2_refs / "attachments" / "orig_spec.md").is_file())

            # Attach a downstream subtask on T002 that explicitly depends on T001-s1 (already done)
            apply_plan(
                self.cfg,
                db,
                "T002",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Impl",
                            "repo": "SNAP_REPO",
                            "write_scope": ["src/a.py"],
                            "depends_on": ["T001-s1"],
                            "profile": "architect",
                        }
                    ]
                },
            )

            # Now delete predecessor T001 AND remove original external attachment file
            orig_att.unlink()
            delete_task_and_resources(self.cfg, db, herdr, "T001")  # type: ignore[arg-type]

            # T002's snapshotted files must remain 100% intact and readable
            self.assertIn("T001 Final Proposal", (t2_refs / "T001" / "reports" / "T001-final-proposal.md").read_text(encoding="utf-8"))
            self.assertIn("Design From T001", (t2_refs / "T001" / "repo-snap_repo" / "docs" / "design.md").read_text(encoding="utf-8"))
            self.assertIn("user spec", (t2_refs / "attachments" / "orig_spec.md").read_text(encoding="utf-8"))

            # T002-s1's satisfied dependency on deleted T001-s1 was safely detached -> immediately dispatchable
            t2_s1 = db.get_subtask("T002-s1")
            self.assertEqual(t2_s1["depends_on"], [])  # type: ignore[index]
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks(), task_id="T002")
            self.assertEqual([s["id"] for s in selected], ["T002-s1"])
            self.assertEqual(held, [])

    def test_state_api_nonblocking_background_cache_and_preencoded_gzip(self) -> None:
        import gzip as _gzip
        import json as _json
        import threading as _threading
        import time as _time
        import urllib.request as _req
        from herdr_fleet.herdr_client import HerdrClient

        class _SlowRefreshHerdrClient(HerdrClient):
            def __init__(self) -> None:
                super().__init__()
                self.calls = 0
                self.gate = _threading.Event()
                self.in_slow_refresh = _threading.Event()

            def snapshot(self) -> dict:
                self.calls += 1
                # First call (fast cold-start warmup) returns immediately; subsequent refreshes simulate high-CPU slowness
                if self.calls >= 2:
                    self.in_slow_refresh.set()
                    self.gate.wait(timeout=3.0)
                return {
                    "connected": True,
                    "workspaces": [{"id": "ws-1", "label": "Fleet"}],
                    "agents": [],
                }

            def report_workspace_metadata(self, *args, **kwargs) -> bool:
                return True

        client = _SlowRefreshHerdrClient()
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=client)
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            # Wait until background refresher enters the slow full refresh (meaning warmup snapshot is already cached)
            self.assertTrue(client.in_slow_refresh.wait(timeout=4.0))

            # Normal polling /api/state MUST return immediately from pre-encoded memory cache (never blocked by slow refresh)
            req = _req.Request(f"http://127.0.0.1:{port}/api/state", headers={"Accept-Encoding": "gzip"})
            t0 = _time.monotonic()
            with _req.urlopen(req, timeout=3) as resp:
                raw = resp.read()
                age_hdr = resp.headers.get("X-State-Age")
                ref_hdr = resp.headers.get("X-State-Refreshing")
                enc = resp.headers.get("Content-Encoding")
            dt = _time.monotonic() - t0
            self.assertLess(dt, 0.5)
            self.assertIsNotNone(age_hdr)
            self.assertEqual(ref_hdr, "1")
            body = _gzip.decompress(raw) if enc == "gzip" else raw
            payload = _json.loads(body.decode("utf-8"))
            self.assertTrue(payload["herdr_connected"])
            self.assertIn("generated_at", payload)

            # Explicit ?force=1 must stay bounded by ~1.2s wait cap rather than stalling for full 3s
            t1 = _time.monotonic()
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state?force=1", timeout=3) as resp:
                payload2 = _json.loads(resp.read().decode("utf-8"))
            dt_force = _time.monotonic() - t1
            self.assertLess(dt_force, 2.0)
            self.assertTrue(payload2["herdr_connected"])
        finally:
            client.gate.set()
            srv.shutdown()
            srv.server_close()

    def test_auto_reference_discovery_from_proposal_text_and_snapshot_ref_cli(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import snapshot_refs_for_task
        from herdr_fleet.prompts import build_followup_prompt, build_planner_prompt

        repo_dir = self.tmp_path / "AUTO_REF_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "-b", "fleet/t001-integration"], check=True, capture_output=True)
        (repo_dir / "docs").mkdir(exist_ok=True)
        (repo_dir / "docs" / "quantum_billing_architecture.md").write_text("# Quantum Billing\nCore rules\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "docs/quantum_billing_architecture.md"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add billing doc"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "main"], check=True, capture_output=True)

        self.cfg.repos["AUTO_REF_REPO"] = RepoConfig(
            name="AUTO_REF_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        mentioned_local = self.tmp_path / "extra_spec_note.md"
        mentioned_local.write_text("# Extra Local Spec\nMust preserve backward compat.\n", encoding="utf-8")

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Billing architecture design",
                repo="AUTO_REF_REPO",
                description="Design billing",
                mode="none",
            )
            db.upsert_subtask("T001-s1", "T001", "Write billing doc", "AUTO_REF_REPO", base_branch="main", profile="architect")
            db.update_subtask(
                "T001-s1",
                status="done",
                summary="Wrote billing doc",
                integration_branch="fleet/t001-integration",
                artifacts=["docs/quantum_billing_architecture.md"],
            )
            db.recompute_task_status("T001")

            # Submit T002 WITHOUT specifying ref_tasks and WITHOUT writing "T001" —
            # only mentioning the unique doc filename + an existing local file path in the proposal text!
            t2 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Implement billing engine",
                repo="AUTO_REF_REPO",
                description=f"请按照 quantum_billing_architecture.md 以及补充说明 {mentioned_local} 落地计费核心。",
                mode="none",
            )
            t2_refs = self.cfg.tasks_dir / t2["id"] / "refs"
            self.assertTrue((t2_refs / "T001" / "DIGEST.md").is_file())
            self.assertTrue((t2_refs / "T001" / "repo-auto_ref_repo" / "docs" / "quantum_billing_architecture.md").is_file())
            self.assertTrue((t2_refs / "mentioned" / "extra_spec_note.md").is_file())

            # Also verify mid-flight snapshot_refs_for_task (used by Planner when discovering semantic deps)
            t3 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Followup billing audit",
                repo="AUTO_REF_REPO",
                description="基于之前做的计费方案做审计",
                mode="none",
            )
            snap_res = snapshot_refs_for_task(self.cfg, db, t3["id"], ["T001"])
            self.assertIn("T001", snap_res["ref_tasks"])
            self.assertTrue((self.cfg.tasks_dir / t3["id"] / "refs" / "T001" / "DIGEST.md").is_file())

            # Verify prompts guide Planner (snapshot-ref) and Follow-up agent (submit --ref-task)
            pl_prompt = build_planner_prompt(t3, self.cfg)
            self.assertIn(f"herdr-fleet snapshot-ref {t3['id']}", pl_prompt)
            fw_prompt = build_followup_prompt(t1, {"id": "T001-fw1", "branch": "b", "worktree_path": "/tmp/w"}, cfg=self.cfg)
            self.assertIn("herdr-fleet submit --ref-task T001", fw_prompt)

    def test_codex_auto_trust_worktree_and_main_repo(self) -> None:
        from herdr_fleet.config import ProfileConfig
        from herdr_fleet.orchestrator import _build_effective_agent_args

        codex_home = self.tmp_path / "codex_home"
        codex_home.mkdir(parents=True)
        cfg_file = codex_home / "config.toml"
        cfg_file.write_text('model = "deepseek-v4.1-flash"\n', encoding="utf-8")

        main_repo = self.tmp_path / "new_repo"
        (main_repo / ".git" / "worktrees" / "s9").mkdir(parents=True)
        wt_dir = self.cfg.worktree_root / "T038" / "s9"
        wt_dir.mkdir(parents=True)
        (wt_dir / ".git").write_text(f"gitdir: {main_repo / '.git' / 'worktrees' / 's9'}\n", encoding="utf-8")

        prof = ProfileConfig(
            name="fast-exec",
            kind="codex",
            label="fast-exec",
            args=["-m", "deepseek-v4.1-flash"],
            env={"CODEX_HOME": str(codex_home)},
        )
        _build_effective_agent_args(self.cfg, prof, "t038-s9-fast-exec", wt_dir)
        text1 = cfg_file.read_text(encoding="utf-8")
        self.assertIn(f'[projects."{main_repo.resolve()}"]', text1)
        self.assertIn(f'[projects."{self.cfg.worktree_root.resolve()}"]', text1)
        self.assertIn('trust_level = "trusted"', text1)

        # Idempotent on repeated calls
        _build_effective_agent_args(self.cfg, prof, "t038-s9-fast-exec", wt_dir)
        text2 = cfg_file.read_text(encoding="utf-8")
        self.assertEqual(text1, text2)

    def test_async_task_delete_marks_deleting_then_removes(self) -> None:
        import json as _json
        import threading as _threading
        import time as _time
        import urllib.request as _req
        from unittest import mock as _mock
        from herdr_fleet import web_server as _ws

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Async delete target",
                repo="CROSS",
                description="Test non-blocking delete",
                mode="none",
            )
            tid = t1["id"]

        gate = _threading.Event()
        entered = _threading.Event()
        real_delete = _ws.delete_task_and_resources

        def _slow_delete(cfg_arg, db_arg, client_arg, task_id_arg, **kwargs):
            entered.set()
            gate.wait(timeout=3.0)
            return real_delete(cfg_arg, db_arg, client_arg, task_id_arg, **kwargs)

        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _mock.patch.object(_ws, "delete_task_and_resources", side_effect=_slow_delete):
                req = _req.Request(
                    f"http://127.0.0.1:{port}/api/task/delete",
                    data=_json.dumps({"task_id": tid, "async_delete": True}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                t0 = _time.monotonic()
                with _req.urlopen(req, timeout=3) as resp:
                    res = _json.loads(resp.read().decode("utf-8"))
                self.assertLess(_time.monotonic() - t0, 0.5)
                self.assertTrue(res["ok"])
                self.assertTrue(res["async"])
                self.assertEqual(res["status"], "deleting")

                # While background delete is still blocked on gate, /api/state shows status="deleting"
                self.assertTrue(entered.wait(timeout=2.0))
                with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                    st1 = _json.loads(resp.read().decode("utf-8"))
                by_id = {x["id"]: x for x in st1["tasks"]}
                self.assertIn(tid, by_id)
                self.assertEqual(by_id[tid]["status"], "deleting")
                self.assertEqual(by_id[tid]["display_status"], "deleting")
                self.assertEqual(st1["summary"]["active_tasks"], 0)

                # Release delete and verify task disappears from /api/state
                gate.set()
                deadline = _time.monotonic() + 3.0
                removed = False
                while _time.monotonic() < deadline:
                    with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                        st2 = _json.loads(resp.read().decode("utf-8"))
                    if all(x["id"] != tid for x in st2["tasks"]):
                        removed = True
                        break
                    _time.sleep(0.05)
                self.assertTrue(removed)
        finally:
            gate.set()
            srv.shutdown()
            srv.server_close()

    def test_archive_no_code_task_preserves_docs_and_releases_local_space(self) -> None:
        import json as _json
        import threading as _threading
        import time as _time
        import urllib.request as _req
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import archive_task_and_release_space

        repo_dir = self.tmp_path / "ARCH_REPO"
        subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test User"], check=True)
        (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
        import os as _os
        old_env = {**_os.environ, "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z"}
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True, env=old_env)
        # Task T001 has no code changes on its branch (same commit as main)
        subprocess.run(["git", "-C", str(repo_dir), "branch", "fleet/t001-integration"], check=True)
        # Task T002 has an unpushed code change (should be blocked from archive without force)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "-b", "fleet/t002-integration"], check=True, capture_output=True)
        (repo_dir / "app.py").write_text("print('code')\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "app.py"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "code change"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "checkout", "main"], check=True, capture_output=True)

        # Repo-local temp files: one belonging to T001 and one unrelated file that MUST survive
        (repo_dir / "local").mkdir(exist_ok=True)
        t1_repo_local = repo_dir / "local" / "T001-scratch.log"
        t1_repo_local.write_bytes(b"x" * 4096)
        unrelated_repo_local = repo_dir / "local" / "keep_me.md"
        unrelated_repo_local.write_text("do not delete\n", encoding="utf-8")

        self.cfg.repos["ARCH_REPO"] = RepoConfig(
            name="ARCH_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )

        # Populate T001 worktree (with doc + bulky binary) and ~/.local state clutter
        wt1 = self.cfg.worktree_root / "T001" / "s1"
        subprocess.run(["git", "-C", str(repo_dir), "worktree", "add", "-b", "fleet/t001-s1", str(wt1), "main"], check=True, capture_output=True)
        (wt1 / "design_notes.md").write_text("# Design Notes\nImportant findings.\n", encoding="utf-8")
        (wt1 / "huge_build_blob.bin").write_bytes(b"\x00" * (256 * 1024))

        self.cfg.reports_dir.mkdir(parents=True, exist_ok=True)
        rep1 = self.cfg.reports_dir / "T001-final-report.md"
        rep1.write_text("# T001 Final Report\nKey conclusion.\n", encoding="utf-8")

        self.cfg.briefs_dir.mkdir(parents=True, exist_ok=True)
        brief1 = self.cfg.briefs_dir / "T001-s1.md"
        brief1.write_text("brief\n", encoding="utf-8")
        self.cfg.plans_dir.mkdir(parents=True, exist_ok=True)
        plan1 = self.cfg.plans_dir / "T001.json"
        plan1.write_text("{}", encoding="utf-8")
        scratch1 = self.cfg.state_dir / "t001_verify"
        scratch1.mkdir(parents=True, exist_ok=True)
        (scratch1 / "dump.bin").write_bytes(b"1" * 8192)
        refs1 = self.cfg.tasks_dir / "T001" / "refs"
        refs1.mkdir(parents=True, exist_ok=True)
        (refs1 / "copied.txt").write_text("temp ref\n", encoding="utf-8")

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            submit_task(self.cfg, db, herdr, title="Pure design review", repo="ARCH_REPO", description="Compare options", mode="none")  # type: ignore[arg-type]
            db.upsert_subtask("T001-s1", "T001", "Analyze", "ARCH_REPO", base_branch="main", profile="architect")
            db.update_subtask(
                "T001-s1",
                status="done",
                summary="Finished analysis",
                worktree_path=str(wt1),
                branch="fleet/t001-s1",
                integration_branch="fleet/t001-integration",
                artifacts=["design_notes.md", "huge_build_blob.bin", str(rep1)],
            )
            db.recompute_task_status("T001", allow_leave_planning=True)

            submit_task(self.cfg, db, herdr, title="Code change task", repo="ARCH_REPO", description="Has code", mode="none")  # type: ignore[arg-type]
            db.upsert_subtask("T002-s1", "T002", "Code", "ARCH_REPO", base_branch="main", profile="architect")
            db.update_subtask("T002-s1", status="done", integration_branch="fleet/t002-integration")
            db.recompute_task_status("T002", allow_leave_planning=True)

            # Unpushed code task must be rejected without force
            with self.assertRaises(ValueError):
                archive_task_and_release_space(self.cfg, db, herdr, "T002")  # type: ignore[arg-type]

        # Test async HTTP archive on T001
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            req = _req.Request(
                f"http://127.0.0.1:{port}/api/task/archive",
                data=_json.dumps({"task_id": "T001", "async_archive": True}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _req.urlopen(req, timeout=3) as resp:
                res = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["ok"])
            self.assertTrue(res["async"])

            deadline = _time.monotonic() + 5.0
            st_t1 = None
            arch_res = None
            while _time.monotonic() < deadline:
                with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                    st = _json.loads(resp.read().decode("utf-8"))
                by_id = {x["id"]: x for x in st["tasks"]}
                if by_id.get("T001", {}).get("status") == "archived":
                    st_t1 = by_id["T001"]
                    arch_res = (st.get("archive_results") or {}).get("T001")
                    break
                _time.sleep(0.05)

            self.assertIsNotNone(st_t1)
            self.assertEqual(st_t1["display_status"], "archived")  # type: ignore[index]
            self.assertEqual(st_t1["repo_delivery"], {"state": "archived"})  # type: ignore[index]
            self.assertIsNotNone(arch_res)
            self.assertTrue(arch_res["ok"])  # type: ignore[index]
            self.assertGreaterEqual(arch_res["kept_count"], 3)  # type: ignore[index]

            # Preserved docs exist; binary, worktree, branches, and ~/.local clutter are gone
            arch_dir = self.cfg.archives_dir / "T001"
            self.assertTrue((arch_dir / "SUMMARY.md").is_file())
            self.assertTrue((arch_dir / "reports" / "T001-final-report.md").is_file())
            self.assertTrue((arch_dir / "docs" / "design_notes.md").is_file())
            self.assertFalse((arch_dir / "docs" / "huge_build_blob.bin").exists())
            self.assertFalse((self.cfg.worktree_root / "T001").exists())
            self.assertFalse(brief1.exists())
            self.assertFalse(plan1.exists())
            self.assertFalse(rep1.exists())
            self.assertFalse(scratch1.exists())
            self.assertFalse((self.cfg.tasks_dir / "T001").exists())
            self.assertFalse(t1_repo_local.exists())
            self.assertTrue(unrelated_repo_local.is_file())

            # Results API still lists preserved documents cleanly
            with _req.urlopen(f"http://127.0.0.1:{port}/api/task/results?task_id=T001", timeout=3) as resp:
                results_payload = _json.loads(resp.read().decode("utf-8"))
            doc_names = {d["name"] for d in results_payload["deliverables"]}
            self.assertIn("SUMMARY.md", doc_names)
            self.assertIn("T001-final-report.md", doc_names)
            self.assertIn("design_notes.md", doc_names)
        finally:
            srv.shutdown()
            srv.server_close()

        # Future task referencing archived T001 still inherits its archived documents
        with FleetDB(self.cfg.db_path) as db:
            t3 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Implement from archived T001",
                repo="ARCH_REPO",
                description="Follow T001 design notes",
                mode="none",
            )
            t3_refs = self.cfg.tasks_dir / t3["id"] / "refs" / "T001" / "archived"
            self.assertTrue((t3_refs / "SUMMARY.md").is_file())
            self.assertTrue((t3_refs / "docs" / "design_notes.md").is_file())

    def test_async_merge_push_shares_launch_queue_with_retry_and_delete(self) -> None:
        import json as _json
        import threading as _threading
        import time as _time
        import urllib.request as _req
        from unittest import mock as _mock
        from herdr_fleet import web_server as _ws

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t1 = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="Merge push queue task",
                repo="CROSS",
                description="Test shared launch queue",
                mode="none",
            )
            tid = t1["id"]

        attempts = {"n": 0}
        gate = _threading.Event()

        def _fake_spawn_mp(cfg_arg, db_arg, client_arg, task_id_arg, **kwargs):
            attempts["n"] += 1
            if attempts["n"] == 1:
                gate.wait(timeout=2.0)
                raise RuntimeError("transient herdr timeout")
            return {
                "launched": [
                    {
                        "repo": "core-app",
                        "target_branch": "main",
                        "agent_name": "t001-mp-core",
                        "subtask_id": "T001-mp1",
                        "tab_id": "t1",
                    }
                ],
                "reused": [],
            }

        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with _mock.patch.object(_ws, "spawn_merge_push_agent", side_effect=_fake_spawn_mp):
                req = _req.Request(
                    f"http://127.0.0.1:{port}/api/task/merge-push",
                    data=_json.dumps(
                        {
                            "task_id": tid,
                            "targets": [{"repo": "core-app", "target_branch": "main", "remote": "origin"}],
                            "profile": "architect",
                            "note": "只提交核心改动",
                            "focus": False,
                            "async_launch": True,
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                t0 = _time.monotonic()
                with _req.urlopen(req, timeout=3) as resp:
                    res = _json.loads(resp.read().decode("utf-8"))
                self.assertLess(_time.monotonic() - t0, 0.5)
                self.assertTrue(res["ok"])
                self.assertTrue(res["result"]["queued"])
                qitem = res["result"]["queue_item"]
                self.assertEqual(qitem["kind"], "merge_push")
                self.assertIn("core-app → main", qitem["detail"])

                # Release first attempt -> fails and remains visible in shared launch_queue
                gate.set()
                failed_item = None
                deadline = _time.monotonic() + 3.0
                while _time.monotonic() < deadline:
                    with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                        st = _json.loads(resp.read().decode("utf-8"))
                    lq = st.get("launch_queue") or []
                    if lq and lq[0]["status"] == "failed":
                        failed_item = lq[0]
                        break
                    _time.sleep(0.05)
                self.assertIsNotNone(failed_item)
                self.assertEqual(failed_item["kind"], "merge_push")  # type: ignore[index]
                self.assertIn("transient herdr timeout", failed_item["error"])  # type: ignore[index]

                # Retry via shared /api/launch-queue/retry -> succeeds and queue auto-clears
                retry_req = _req.Request(
                    f"http://127.0.0.1:{port}/api/launch-queue/retry",
                    data=_json.dumps({"id": failed_item["id"]}).encode("utf-8"),  # type: ignore[index]
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with _req.urlopen(retry_req, timeout=3) as resp:
                    r_res = _json.loads(resp.read().decode("utf-8"))
                self.assertTrue(r_res["ok"])

                cleared = False
                deadline = _time.monotonic() + 3.0
                while _time.monotonic() < deadline:
                    with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as resp:
                        st2 = _json.loads(resp.read().decode("utf-8"))
                    if not (st2.get("launch_queue") or []):
                        cleared = True
                        break
                    _time.sleep(0.05)
                self.assertTrue(cleared)
                self.assertEqual(attempts["n"], 2)
        finally:
            gate.set()
            srv.shutdown()
            srv.server_close()

    def test_auto_heal_thinking_budget_and_skips_human_blocked(self) -> None:
        from herdr_fleet.config import ProfileConfig, RepoConfig
        from herdr_fleet.orchestrator import (
            STALLED_SUMMARY_PREFIX,
            auto_heal_stalled_subtasks,
            detect_pane_error,
        )

        # 1. detect_pane_error recognizes DeepSeek thinking_budget overflow before generic stream disconnect
        sample = (
            "■ stream disconnected before completion: <400> InternalError.Algo.InvalidParameter: "
            "The thinking_budget parameter must be a positive integer and not greater than 131072\n"
        )
        err = detect_pane_error(sample)
        self.assertIn("DeepSeek 思考预算超限", err)

        # 2. Setup profiles (deepseek-flash + gemini-fast) and 3 blocked subtasks
        self.cfg.profiles["fast-exec"] = ProfileConfig(
            name="fast-exec",
            kind="codex",
            label="fast-exec",
            args=["-m", "deepseek-v4.1-flash", "-c", "model_reasoning_effort=medium"],
            max_concurrent=10,
        )
        self.cfg.profiles["architect-fast"] = ProfileConfig(
            name="architect-fast",
            kind="agy",
            label="arch-fast",
            args=[],
            max_concurrent=10,
        )
        repo_dir = self.tmp_path / "HEAL_REPO"
        repo_dir.mkdir(parents=True)
        self.cfg.repos["HEAL_REPO"] = RepoConfig(name="HEAL_REPO", path=repo_dir, default_base="main", build_hint="test")

        wt_s1 = self.cfg.worktree_root / "T001" / "s1"
        wt_s1.mkdir(parents=True)
        herdr = FakeHerdrClient()
        sent_keys: list[tuple[str, tuple[str, ...]]] = []
        herdr.pane_send_keys = lambda pid, *ks: sent_keys.append((pid, ks))  # type: ignore[attr-defined]
        herdr.pane_outputs["w1:p1"] = sample

        with FleetDB(self.cfg.db_path) as db:
            db.create_task("Auto-heal test", "HEAL_REPO")
            db.update_task("T001", status="blocked")

            # s1: stalled on DeepSeek thinking_budget (even if previously tagged with generic idle stall)
            db.upsert_subtask("T001-s1", "T001", "DeepSeek stalled", "HEAL_REPO", profile="fast-exec", prompt="Original brief")
            db.update_subtask(
                "T001-s1",
                status="blocked",
                assigned_profile="fast-exec",
                agent_name="t001-s1-fast-exec",
                pane_id="w1:p1",
                tab_id="t1",
                worktree_path=str(wt_s1),
                summary=f"{STALLED_SUMMARY_PREFIX}Agent 已进入空闲但尚未上报结果（疑似中断或未执行 herdr-fleet report）",
            )

            # s2: stalled on CLI dismiss modal ("esc to dismiss")
            db.upsert_subtask("T001-s2", "T001", "CLI modal", "HEAL_REPO", profile="architect-fast")
            db.update_subtask(
                "T001-s2",
                status="blocked",
                assigned_profile="architect-fast",
                agent_name="t001-s2-arch-fast",
                pane_id="w1:p2",
                tab_id="t2",
                summary=f"{STALLED_SUMMARY_PREFIX}等待关闭 CLI 启动提示框: ┃ esc to dismiss",
            )

            # s3: human-reported block (缺失上下文) -> MUST NOT be touched by auto-heal
            db.upsert_subtask("T001-s3", "T001", "Needs human", "HEAL_REPO", profile="architect-fast")
            db.update_subtask(
                "T001-s3",
                status="blocked",
                assigned_profile="architect-fast",
                agent_name="t001-s3-arch-fast",
                pane_id="w1:p3",
                tab_id="t3",
                summary="缺失上下文：需要连内网 VPN",
            )

            healed = auto_heal_stalled_subtasks(self.cfg, db, herdr)  # type: ignore[arg-type]
            by_sid = {h["subtask_id"]: h for h in healed}
            self.assertEqual(by_sid["T001-s1"]["action"], "relaunch_thinking_budget")
            self.assertEqual(by_sid["T001-s1"]["to"], "architect-fast")
            self.assertEqual(by_sid["T001-s2"]["action"], "dismiss_cli_modal")
            self.assertNotIn("T001-s3", by_sid)

            # Verify s1 closed tab, preserved worktree_path, switched to gemini-fast, and queued pending
            s1_after = db.get_subtask("T001-s1")
            self.assertEqual(s1_after["status"], "pending")  # type: ignore[index]
            self.assertEqual(s1_after["assigned_profile"], "architect-fast")  # type: ignore[index]
            self.assertEqual(s1_after["worktree_path"], str(wt_s1))  # type: ignore[index]
            self.assertIn("Fleet 自动自愈续跑", s1_after["prompt"])  # type: ignore[index]
            self.assertIn("t1", herdr.closed_tabs)

            # Verify s2 sent Escape and resumed
            self.assertIn(("w1:p2", ("esc",)), sent_keys)
            self.assertEqual(db.get_subtask("T001-s2")["status"], "running")  # type: ignore[index]

            # Verify s3 remained untouched blocked for human attention
            self.assertEqual(db.get_subtask("T001-s3")["status"], "blocked")  # type: ignore[index]
            self.assertIn("缺失上下文", db.get_subtask("T001-s3")["summary"])  # type: ignore[index]

    def test_select_dispatchable_never_steals_merge_push_subtask(self) -> None:
        from herdr_fleet.config import RepoConfig

        repo_dir = self.tmp_path / "MP_GUARD_REPO"
        repo_dir.mkdir(parents=True)
        self.cfg.repos["MP_GUARD_REPO"] = RepoConfig(
            name="MP_GUARD_REPO",
            path=repo_dir,
            default_base="main",
            build_hint="test",
        )
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("MP guard", "MP_GUARD_REPO")
            db.upsert_subtask(
                "T001-mp1",
                "T001",
                "合并推送 MP_GUARD_REPO → main",
                "MP_GUARD_REPO",
                base_branch="main",
                profile="architect",
                subtask_kind="merge_push",
            )
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual(selected, [])
            self.assertEqual(held, [])

    def _init_git_repo(self, name: str, files: dict[str, str]) -> Path:
        repo_path = self.tmp_path / name
        repo_path.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "-C", str(repo_path), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.email", "t@t.com"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.name", "T"], check=True)
        for rel, body in files.items():
            fp = repo_path / rel
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_text(body, encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True)
        return repo_path

    def test_role_scoped_context_injection_isolation_and_cli_contract(self) -> None:
        import contextlib
        import io
        import json as _json

        from herdr_fleet.cli import main as cli_main
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.contexts import (
            build_planner_context_bundle,
            build_qa_context_bundle,
            build_worker_context_bundle,
            ensure_default_contexts,
            matches_inject_role,
            normalize_inject_to,
            parse_inject_targets,
            render_qa_context,
            save_context,
            select_qa_contexts,
        )
        from herdr_fleet.orchestrator import publish_qa_design

        ensure_default_contexts(self.cfg.contexts_dir)

        # 1. parse_inject_targets / normalize_inject_to / matches_inject_role + fail-closed invalid values
        self.assertEqual(parse_inject_targets("all", strict=True), ("planner", "worker", "qa"))
        self.assertEqual(parse_inject_targets("both", strict=True), ("planner", "worker", "qa"))
        self.assertEqual(parse_inject_targets("planner", strict=True), ("planner",))
        self.assertEqual(parse_inject_targets("worker", strict=True), ("worker",))
        self.assertEqual(parse_inject_targets("qa", strict=True), ("qa",))
        self.assertEqual(parse_inject_targets("planner,qa", strict=True), ("planner", "qa"))
        self.assertEqual(parse_inject_targets(["planner", "worker"], strict=True), ("planner", "worker"))

        self.assertEqual(normalize_inject_to("both", strict=True), "both")
        self.assertEqual(normalize_inject_to("all", strict=True), "all")
        self.assertEqual(normalize_inject_to(["qa", "planner"], strict=True), "planner,qa")
        self.assertEqual(normalize_inject_to(["planner", "worker", "qa"], strict=True), "all")

        self.assertTrue(matches_inject_role("all", "qa"))
        self.assertTrue(matches_inject_role("both", "qa"))
        self.assertTrue(matches_inject_role("planner,qa", "planner"))
        self.assertTrue(matches_inject_role("planner,qa", "qa"))
        self.assertFalse(matches_inject_role("planner,qa", "worker"))
        self.assertTrue(matches_inject_role("qa", "qa"))
        self.assertFalse(matches_inject_role("qa", "planner"))
        self.assertFalse(matches_inject_role("qa", "worker"))

        for bad_val in ("invalid", "", [], ["planner", "bogus"], None, True):
            with self.assertRaises(ValueError):
                parse_inject_targets(bad_val, strict=True)

        with self.assertRaises(ValueError):
            save_context(
                self.cfg.contexts_dir,
                {
                    "id": "bad-inject-doc",
                    "title": "Bad",
                    "layer": "module",
                    "inject_to": "reviewer_only",
                    "content": "should fail",
                },
            )

        # 2. Custom role-scoped docs & select_qa_contexts / render_qa_context / build_qa_context_bundle
        save_context(
            self.cfg.contexts_dir,
            {
                "id": "planner-qa-contract",
                "title": "Planner与QA共享边界",
                "layer": "module",
                "repos": ["ISO_REPO"],
                "path_patterns": ["src/core/**"],
                "keywords": ["iso_kw"],
                "inject_to": "planner,qa",
                "priority": 25,
                "content": "PLANNER_QA_ONLY_RULE",
            },
        )
        save_context(
            self.cfg.contexts_dir,
            {
                "id": "planner-worker-guide",
                "title": "Planner与Worker共享实现规范",
                "layer": "module",
                "repos": ["ISO_REPO"],
                "path_patterns": ["src/core/**"],
                "inject_to": ["planner", "worker"],
                "priority": 26,
                "content": "PLANNER_WORKER_ONLY_RULE",
            },
        )
        save_context(
            self.cfg.contexts_dir,
            {
                "id": "qa-only-checklist",
                "title": "独立QA专项核对表",
                "layer": "module",
                "repos": ["ISO_REPO"],
                "path_patterns": ["src/core/**"],
                "inject_to": "qa",
                "priority": 27,
                "content": "QA_ONLY_CHECKLIST_RULE",
            },
        )

        qa_sel = select_qa_contexts(
            self.cfg.contexts_dir,
            task_repo="ISO_REPO",
            repo="ISO_REPO",
            write_scope=["src/core/engine.py"],
            declared_modules=["planner-qa-contract"],
            title="核心引擎重构",
            description="涉及 iso_kw 边界",
        )
        qa_rendered = render_qa_context(qa_sel)
        qa_bundle = build_qa_context_bundle(
            self.cfg.contexts_dir,
            task_repo="ISO_REPO",
            repo="ISO_REPO",
            write_scope=["src/core/engine.py"],
            declared_modules=["planner-qa-contract"],
            title="核心引擎重构",
            description="涉及 iso_kw 边界",
        )
        self.assertEqual(qa_rendered["injected"], qa_bundle["injected"])
        qa_ids = [c["id"] for c in qa_bundle["injected"]]
        self.assertIn("qa-test-framework", qa_ids)
        self.assertIn("global-principles", qa_ids)
        # project-architecture is repo-scoped to sample_repos so non-matching ISO_REPO omits it
        self.assertNotIn("project-architecture", qa_ids)
        self.assertIn("planner-qa-contract", qa_ids)
        self.assertIn("qa-only-checklist", qa_ids)
        self.assertNotIn("planner-worker-guide", qa_ids)

        p_bundle = build_planner_context_bundle(
            self.cfg.contexts_dir,
            task_repo="ISO_REPO",
            title="核心引擎重构",
            description="涉及 iso_kw 边界",
        )
        p_ids = [c["id"] for c in p_bundle["injected"]]
        self.assertNotIn("qa-test-framework", p_ids)
        self.assertNotIn("qa-only-checklist", p_ids)
        self.assertIn("planner-qa-contract", p_ids)
        self.assertIn("planner-worker-guide", p_ids)

        w_bundle = build_worker_context_bundle(
            self.cfg.contexts_dir,
            repo="ISO_REPO",
            write_scope=["src/core/engine.py"],
            declared_modules=["planner-worker-guide"],
            title="核心引擎重构",
            prompt_text="实现 engine",
        )
        w_ids = [c["id"] for c in w_bundle["injected"]]
        self.assertNotIn("qa-test-framework", w_ids)
        self.assertNotIn("planner-qa-contract", w_ids)
        self.assertNotIn("qa-only-checklist", w_ids)
        self.assertIn("planner-worker-guide", w_ids)

        # 3. Real Planner / QA / Worker briefs on disk: strict zero leakage of qa-test-framework
        repo_path = self._init_git_repo("iso_repo", {"src/core/engine.py": "def run():\n    return 1\n"})
        self.cfg.repos["ISO_REPO"] = RepoConfig(name="ISO_REPO", path=repo_path, default_base="main")
        self.cfg.auto_qa_design = True
        self.cfg.auto_dispatch_on_report = True
        herdr = FakeHerdrClient()

        with FleetDB(self.cfg.db_path) as db:
            task = submit_task(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                title="核心引擎重构",
                repo="ISO_REPO",
                description="涉及 iso_kw 边界",
                mode="planner",
            )
            planner_brief = (self.cfg.briefs_dir / f"{task['id']}-planner.md").read_text(encoding="utf-8")
            self.assertNotIn("qa-test-framework", planner_brief)
            self.assertNotIn("QA_ONLY_CHECKLIST_RULE", planner_brief)
            self.assertIn("PLANNER_QA_ONLY_RULE", planner_brief)

            apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "更新 engine",
                            "repo": "ISO_REPO",
                            "modules": ["planner-worker-guide"],
                            "write_scope": ["src/core/engine.py"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "改造核心 engine 逻辑",
                        }
                    ]
                },
            )
            disp = dispatch_ready(self.cfg, db, herdr, task_id=task["id"])  # type: ignore[arg-type]
            self.assertEqual(len(disp["qa_launched"]), 1)
            qa_sid = disp["qa_launched"][0]["qa_subtask_id"]
            qa_brief = (self.cfg.briefs_dir / f"{qa_sid}.md").read_text(encoding="utf-8")
            self.assertIn("qa-test-framework", qa_brief)
            self.assertIn("资深 QA 5 步分析法", qa_brief)
            self.assertIn("global-principles", qa_brief)
            self.assertNotIn("project-architecture", qa_brief)
            self.assertIn("QA_ONLY_CHECKLIST_RULE", qa_brief)
            self.assertNotIn("PLANNER_WORKER_ONLY_RULE", qa_brief)

            publish_qa_design(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id=task["id"],
                subtask_test_cases={
                    "s1": [
                        {
                            "id": "TC-ISO-01",
                            "title": "engine 返回正确状态",
                            "scenario": "调用 run()",
                            "expected": "返回 2",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "happy",
                        }
                    ]
                },
                summary="QA 用例设计完成",
            )
            worker_brief = (self.cfg.briefs_dir / f"{task['id']}-s1.md").read_text(encoding="utf-8")
            self.assertNotIn("qa-test-framework", worker_brief)
            self.assertNotIn("QA_ONLY_CHECKLIST_RULE", worker_brief)
            self.assertNotIn("herdr-fleet test-plan", worker_brief)
            self.assertIn("PLANNER_WORKER_ONLY_RULE", worker_brief)
            self.assertIn("TC-ISO-01", worker_brief)

        # 4. CLI `context set --inject-to` & `context preview --role planner|worker|qa`
        from unittest import mock

        with mock.patch("herdr_fleet.cli.load_config", return_value=self.cfg):
            def _run_cli(argv: list[str]) -> str:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = cli_main(argv)
                self.assertEqual(rc, 0)
                return buf.getvalue()

            set_out = _json.loads(
                _run_cli(
                    [
                        "context",
                        "set",
                        "cli-role-doc",
                        "--layer",
                        "module",
                        "--title",
                        "CLI 角色隔离文档",
                        "--repos",
                        "ISO_REPO",
                        "--inject-to",
                        "planner,qa",
                        "--content",
                        "CLI_ROLE_CONTENT",
                    ]
                )
            )
            self.assertEqual(set_out["inject_to"], "planner,qa")

            with self.assertRaises(SystemExit):
                cli_main(
                    [
                        "context",
                        "set",
                        "cli-bad-role",
                        "--inject-to",
                        "nonexistent_role",
                        "--content",
                        "bad",
                    ]
                )

            for role, expect_qa_fw, expect_cli_doc in (
                ("planner", False, True),
                ("worker", False, False),
                ("qa", True, True),
            ):
                prev = _json.loads(
                    _run_cli(["context", "preview", "--role", role, "--repo", "ISO_REPO", "--json"])
                )
                ids = [c["id"] for c in prev["injected"]]
                self.assertEqual("qa-test-framework" in ids, expect_qa_fw, f"role={role}, ids={ids}")
                self.assertEqual("cli-role-doc" in ids, expect_cli_doc, f"role={role}, ids={ids}")

    def test_independent_qa_pre_impl_full_lifecycle_and_tamper_protection(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import publish_qa_design

        # 1. Verify fresh load_config() defaults: auto_qa_design == True and qa_profile == "architect"
        fresh_cfg = load_config(
            config_path=self.tmp_path / "fresh_config.toml",
            state_dir=self.tmp_path / "fresh_state",
        )
        self.assertTrue(fresh_cfg.auto_qa_design)
        self.assertEqual(fresh_cfg.qa_profile, "architect")

        # 2. Setup real repo + auto_qa_design=True
        repo_path = self._init_git_repo(
            "pre_impl_repo",
            {
                "src/app.py": "def calc(x):\n    return x\n",
                "src/util.py": "def fmt(x):\n    return str(x)\n",
            },
        )
        self.cfg.repos["PRE_REPO"] = RepoConfig(name="PRE_REPO", path=repo_path, default_base="main")
        self.cfg.auto_qa_design = True
        self.cfg.auto_dispatch_on_report = True
        self.cfg.auto_close_done_agent = True
        self.cfg.auto_cleanup_done_worktree = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("独立 QA pre_impl 闭环", "PRE_REPO", description="实现 calc 与 fmt")
            saved = apply_plan(
                self.cfg,
                db,
                "T001",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "实现 calc 核心计算",
                            "repo": "PRE_REPO",
                            "write_scope": ["src/app.py"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "实现 calc(x) 返回 x * 2",
                        },
                        {
                            "id": "s2",
                            "title": "实现 fmt 格式化",
                            "repo": "PRE_REPO",
                            "write_scope": ["src/util.py"],
                            "depends_on": ["s1"],
                            "profile": "architect",
                            "prompt": "实现 fmt(x) 格式化结果",
                        },
                    ]
                },
            )
            self.assertEqual([s["qa_mode"] for s in saved], ["pre_impl", "pre_impl"])
            self.assertEqual([s["qa_status"] for s in saved], ["pending", "pending"])

            # 3. dispatch_ready launches independent QA Agent and holds Workers
            disp1 = dispatch_ready(self.cfg, db, herdr, task_id="T001")  # type: ignore[arg-type]
            self.assertEqual(disp1["launched"], [])
            self.assertEqual(len(disp1["qa_launched"]), 1)
            qa_info = disp1["qa_launched"][0]
            qa_sid = qa_info["qa_subtask_id"]
            self.assertEqual(qa_info["mode"], "pre_impl")
            self.assertEqual(qa_info["covered_subtasks"], ["T001-s1", "T001-s2"])

            s1_held = db.get_subtask("T001-s1")
            qa_sub = db.get_subtask(qa_sid)
            assert s1_held is not None and qa_sub is not None
            self.assertEqual(s1_held["qa_status"], "designing")
            self.assertEqual(s1_held["qa_agent_subtask_id"], qa_sid)
            self.assertEqual(qa_sub["subtask_kind"], "qa_design")
            self.assertEqual(qa_sub["status"], "running")
            qa_tab_id = qa_sub["tab_id"]

            # View shows Worker waiting with Chinese QA wait reason & active QA agent
            view = sync_with_herdr(self.cfg, db, herdr, include_repo_changes=False)  # type: ignore[arg-type]
            t_view = next(t for t in view.tasks if t["id"] == "T001")
            self.assertEqual(t_view["counts"]["active_qa"], 1)
            s1_view = next(s for s in t_view["subtasks"] if s["id"] == "T001-s1")
            self.assertEqual(s1_view["display_status"], "waiting")
            self.assertIn("等待独立 QA 设计测试用例", s1_view["waiting_reason"])
            self.assertTrue(any(a["role"] == "qa" and a["subtask_id"] == qa_sid for a in view.agents))

            # Empty pre_impl publish must fail-closed atomically
            with self.assertRaises(ValueError):
                publish_qa_design(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    target_id="T001",
                    subtask_test_cases={"s1": [], "s2": []},
                    summary="空用例应失败",
                )
            self.assertEqual(db.get_subtask("T001-s1")["qa_status"], "designing")  # type: ignore[index]

            # 4. QA batch-publishes locked source='qa' test cases -> closes QA tab & dispatches s1
            pub = publish_qa_design(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id="T001",
                subtask_test_cases={
                    "s1": [
                        {
                            "id": "TC-QA-01",
                            "title": "calc 正数翻倍",
                            "scenario": "输入 21",
                            "expected": "严格返回 42",
                            "kind": "unit",
                            "fidelity": "L2",
                            "dimension": "happy",
                            "mocks": [],
                        },
                        {
                            "id": "TC-QA-02",
                            "title": "calc 负数边界处理",
                            "scenario": "输入 -3",
                            "expected": "返回 -6 且无异常",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "boundary",
                            "mocks": [],
                        },
                    ],
                    "s2": [
                        {
                            "id": "TC-QA-03",
                            "title": "fmt 格式化输出",
                            "scenario": "传入 calc 结果",
                            "expected": "输出带前缀字符串",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "happy",
                            "mocks": [],
                        }
                    ],
                },
                summary="已完成 s1/s2 编码前反作弊用例设计",
            )
            self.assertEqual(pub["mode"], "pre_impl")
            self.assertEqual(pub["closed_qa_agents"], [qa_sid])
            self.assertIn(qa_tab_id, herdr.closed_tabs)
            self.assertEqual(db.get_subtask(qa_sid)["status"], "done")  # type: ignore[index]
            self.assertEqual(pub["dispatched"]["launched"][0]["subtask_id"], "T001-s1")

            s1_running = db.get_subtask("T001-s1")
            s2_waiting = db.get_subtask("T001-s2")
            assert s1_running is not None and s2_waiting is not None
            self.assertEqual(s1_running["status"], "running")
            self.assertEqual(s1_running["qa_status"], "ready")
            self.assertEqual(s2_waiting["qa_status"], "ready")
            self.assertEqual(s1_running["test_cases"][0]["source"], "qa")
            self.assertEqual(s2_waiting["test_cases"][0]["source"], "qa")

            s1_brief = (self.cfg.briefs_dir / "T001-s1.md").read_text(encoding="utf-8")
            self.assertIn("TC-QA-01", s1_brief)
            self.assertIn("严禁私自删改用例", s1_brief)
            self.assertNotIn("herdr-fleet test-plan", s1_brief)

            # 5. Worker completes s1 & tries to tamper with QA-locked title/expected/fidelity -> protected!
            wt1 = Path(s1_running["worktree_path"])
            (wt1 / "src" / "app.py").write_text("def calc(x):\n    return x * 2\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt1), "add", "src/app.py"], check=True)
            subprocess.run(["git", "-C", str(wt1), "commit", "-m", "impl calc"], check=True, capture_output=True)

            rep1 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="完成 calc",
                artifacts=["src/app.py"],
                test_results=[
                    {
                        "id": "TC-QA-01",
                        "title": "被篡改的标题",
                        "expected": "随便返回啥都行",
                        "fidelity": "L0",
                        "dimension": "fault",
                        "status": "pass",
                        "evidence": "pytest test_calc ok",
                    },
                    {
                        "id": "TC-QA-02",
                        "status": "pass",
                        "evidence": "pytest test_calc_neg ok",
                    },
                ],
            )
            s1_done = rep1["subtask"]
            self.assertEqual(s1_done["status"], "done")
            tc_by_id = {tc["id"]: tc for tc in s1_done["test_cases"]}
            self.assertEqual(tc_by_id["TC-QA-01"]["title"], "calc 正数翻倍")
            self.assertEqual(tc_by_id["TC-QA-01"]["expected"], "严格返回 42")
            self.assertEqual(tc_by_id["TC-QA-01"]["fidelity"], "L2")
            self.assertEqual(tc_by_id["TC-QA-01"]["dimension"], "happy")
            self.assertEqual(tc_by_id["TC-QA-01"]["source"], "qa")
            self.assertEqual(tc_by_id["TC-QA-01"]["status"], "pass")
            self.assertEqual(tc_by_id["TC-QA-01"]["evidence"], "pytest test_calc ok")

            # s2 should have been auto-dispatched after s1 finished
            s2_running = db.get_subtask("T001-s2")
            assert s2_running is not None
            self.assertEqual(s2_running["status"], "running")

            wt2 = Path(s2_running["worktree_path"])
            (wt2 / "src" / "util.py").write_text("def fmt(x):\n    return f'val={x}'\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt2), "add", "src/util.py"], check=True)
            subprocess.run(["git", "-C", str(wt2), "commit", "-m", "impl fmt"], check=True, capture_output=True)
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s2",
                status="done",
                summary="完成 fmt",
                artifacts=["src/util.py"],
                test_results=[{"id": "TC-QA-03", "status": "pass", "evidence": "pytest test_fmt ok"}],
            )
            self.assertEqual(db.get_task("T001")["status"], "done")  # type: ignore[index]

    def test_post_design_zero_trust_adversarial_audit_and_revision_loop(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import publish_qa_design

        repo_path = self._init_git_repo(
            "post_design_repo",
            {
                "docs/README.md": "# Docs\n",
                "src/impl.py": "def placeholder():\n    pass\n",
            },
        )
        self.cfg.repos["DESIGN_REPO"] = RepoConfig(name="DESIGN_REPO", path=repo_path, default_base="main")
        self.cfg.auto_qa_design = True
        self.cfg.auto_dispatch_on_report = True
        self.cfg.auto_close_done_agent = True
        self.cfg.auto_cleanup_done_worktree = True

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("架构设计零信任审计", "DESIGN_REPO", description="先出设计文档再编码")
            saved = apply_plan(
                self.cfg,
                db,
                "T001",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "编写系统架构设计文档",
                            "repo": "DESIGN_REPO",
                            "write_scope": ["docs/design.md"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "产出可执行架构设计 docs/design.md",
                        },
                        {
                            "id": "s2",
                            "title": "按设计文档落地实现",
                            "repo": "DESIGN_REPO",
                            "write_scope": ["src/impl.py"],
                            "depends_on": ["s1"],
                            "profile": "architect",
                            "qa_mode": "none",
                            "prompt": "实现设计文档中的接口",
                        },
                    ]
                },
            )
            by_id = {s["id"]: s for s in saved}
            self.assertEqual(by_id["T001-s1"]["qa_mode"], "post_design")
            self.assertEqual(by_id["T001-s1"]["qa_status"], "")

            # 1. dispatch_ready launches doc-only Worker directly without pre_impl QA
            disp1 = dispatch_ready(self.cfg, db, herdr, task_id="T001")  # type: ignore[arg-type]
            self.assertEqual(disp1["qa_launched"], [])
            self.assertEqual([x["subtask_id"] for x in disp1["launched"]], ["T001-s1"])

            s1 = db.get_subtask("T001-s1")
            assert s1 is not None
            wt1 = Path(s1["worktree_path"])
            design_doc = wt1 / "docs" / "design.md"
            design_doc.write_text("# Design v1\nCalls nonexistent_api()\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt1), "add", "docs/design.md"], check=True)
            subprocess.run(["git", "-C", str(wt1), "commit", "-m", "draft design v1"], check=True, capture_output=True)

            # 2. Worker reports done -> intercepted into verifying + auditing, worktree & doc preserved, QA spawned!
            rep1 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="完成设计初稿 v1",
                artifacts=["docs/design.md"],
            )
            s1_ver = rep1["subtask"]
            self.assertEqual(s1_ver["status"], "verifying")
            self.assertEqual(s1_ver["qa_status"], "auditing")
            self.assertTrue(wt1.exists())
            self.assertTrue(design_doc.exists())
            self.assertEqual(db.get_subtask("T001-s2")["status"], "pending")  # type: ignore[index]

            qa1_sid = s1_ver["qa_agent_subtask_id"]
            self.assertTrue(qa1_sid.startswith("T001-s1-qa"))
            qa1_sub = db.get_subtask(qa1_sid)
            assert qa1_sub is not None
            self.assertEqual(qa1_sub["subtask_kind"], "qa_design")
            self.assertEqual(qa1_sub["qa_mode"], "post_design")
            qa1_brief = (self.cfg.briefs_dir / f"{qa1_sid}.md").read_text(encoding="utf-8")
            self.assertIn("post_design", qa1_brief)
            self.assertIn("零信任实码对抗审计", qa1_brief)
            self.assertIn("docs/design.md", qa1_brief)
            qa1_tab_id = qa1_sub["tab_id"]

            # 3. QA finds code mismatch -> publishes needs_revision -> pushes feedback to live Worker
            rev = publish_qa_design(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id="T001-s1",
                verdict="needs_revision",
                test_cases=[
                    {
                        "id": "TC-AUD-01",
                        "title": "核验设计引用的接口真实存在",
                        "scenario": "对照 src/impl.py 核对 API 名称",
                        "expected": "引用真实存在函数 placeholder()",
                        "kind": "integration",
                        "fidelity": "L1",
                        "dimension": "boundary",
                    }
                ],
                summary="实码冲突：src/impl.py 中不存在 nonexistent_api()，请修订为 placeholder()",
            )
            self.assertTrue(rev["delivered"])
            self.assertEqual(rev["verdict"], "needs_revision")
            self.assertIn(qa1_tab_id, herdr.closed_tabs)
            self.assertIn("nonexistent_api()", herdr.prompt_calls[-1][1])
            self.assertIn("TC-AUD-01", herdr.prompt_calls[-1][1])

            s1_rev = db.get_subtask("T001-s1")
            assert s1_rev is not None
            self.assertEqual(s1_rev["status"], "running")
            self.assertEqual(s1_rev["qa_status"], "needs_revision")
            self.assertEqual(s1_rev["qa_round"], 1)
            self.assertEqual(s1_rev["corrections"][-1]["author"], "qa")
            self.assertEqual(db.get_subtask("T001-s2")["status"], "pending")  # type: ignore[index]

            # 4. Worker revises design doc & re-reports done -> enters round 2 auditing
            design_doc.write_text("# Design v2\nCalls placeholder() in src/impl.py\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(wt1), "add", "docs/design.md"], check=True)
            subprocess.run(["git", "-C", str(wt1), "commit", "-m", "revise design v2"], check=True, capture_output=True)
            rep2 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s1",
                status="done",
                summary="修订设计文档 v2 对齐 placeholder()",
                artifacts=["docs/design.md"],
            )
            s1_ver2 = rep2["subtask"]
            self.assertEqual(s1_ver2["status"], "verifying")
            self.assertEqual(s1_ver2["qa_status"], "auditing")
            qa2_sid = s1_ver2["qa_agent_subtask_id"]
            self.assertNotEqual(qa2_sid, qa1_sid)

            # 5. QA approves round 2 -> s1 formally done & downstream s2 auto-dispatched!
            app = publish_qa_design(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id="T001-s1",
                verdict="approved",
                summary="零信任实码对抗审计通过：接口与文件全部对齐",
            )
            self.assertEqual(app["verdict"], "approved")
            self.assertIn(qa2_sid, app["closed_qa_agents"])

            s1_final = db.get_subtask("T001-s1")
            s2_after = db.get_subtask("T001-s2")
            assert s1_final is not None and s2_after is not None
            self.assertEqual(s1_final["status"], "done")
            self.assertEqual(s1_final["qa_status"], "verified")
            self.assertEqual(s1_final["qa_round"], 2)
            self.assertEqual(s2_after["status"], "running")

    def test_qa_fault_recovery_legacy_db_migration_stale_alerts_dashboard_and_http_api(self) -> None:
        import contextlib
        import io
        import json as _json
        import sqlite3
        import threading as _threading
        import urllib.error as _urlerr
        import urllib.request as _req
        from unittest import mock

        from herdr_fleet.cli import main as cli_main
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import (
            block_qa_design,
            publish_qa_design,
            skip_qa_gate,
            spawn_qa_agent,
        )

        # --- Part A: QA startup failure + qa-block alert surfacing + qa-skip recovery ---
        repo_path = self._init_git_repo("fault_repo", {"src/a.py": "x = 1\n", "src/b.py": "y = 2\n"})
        self.cfg.repos["FAULT_REPO"] = RepoConfig(name="FAULT_REPO", path=repo_path, default_base="main")
        self.cfg.auto_qa_design = True
        self.cfg.auto_dispatch_on_report = True
        self.cfg.auto_cleanup_done_worktree = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("QA 故障与阻塞恢复", "FAULT_REPO")
            apply_plan(
                self.cfg,
                db,
                "T001",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "模块 A 实现",
                            "repo": "FAULT_REPO",
                            "write_scope": ["src/a.py"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "实现 A",
                        }
                    ]
                },
            )

            # Simulate QA agent startup failure
            orig_start = herdr.agent_start
            herdr.agent_start = lambda **kw: (_ for _ in ()).throw(RuntimeError("herdr spawn timeout"))  # type: ignore[method-assign]
            with self.assertRaises(RuntimeError):
                spawn_qa_agent(self.cfg, db, herdr, "T001", mode="pre_impl")  # type: ignore[arg-type]
            herdr.agent_start = orig_start  # type: ignore[method-assign]

            s1_fail = db.get_subtask("T001-s1")
            assert s1_fail is not None
            self.assertEqual(s1_fail["qa_status"], "failed")
            view_fail = sync_with_herdr(self.cfg, db, herdr, include_repo_changes=False)  # type: ignore[arg-type]
            qa_fail_alerts = [a for a in view_fail.alerts if a.get("subtask_kind") == "qa_design"]
            self.assertEqual(len(qa_fail_alerts), 1)
            self.assertEqual(qa_fail_alerts[0]["kind"], "failed")

            # Re-spawn QA cleanly, then call block_qa_design (missing context)
            spawn_ok = spawn_qa_agent(self.cfg, db, herdr, "T001-s1", mode="pre_impl")  # type: ignore[arg-type]
            self.assertTrue(spawn_ok["started"])
            qa_sid_blk = spawn_ok["qa_subtask_id"]
            qa_tab_blk = db.get_subtask(qa_sid_blk)["tab_id"]  # type: ignore[index]

            blk = block_qa_design(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id="T001-s1",
                summary="缺失上下文：未说明线上限流阈值口径",
                status="blocked",
            )
            self.assertEqual(blk["status"], "blocked")
            self.assertEqual(db.get_subtask("T001-s1")["qa_status"], "blocked")  # type: ignore[index]

            view_blk = sync_with_herdr(self.cfg, db, herdr, include_repo_changes=False)  # type: ignore[arg-type]
            qa_blk_alerts = [a for a in view_blk.alerts if a.get("subtask_id") == qa_sid_blk]
            self.assertEqual(len(qa_blk_alerts), 1)
            self.assertEqual(qa_blk_alerts[0]["kind"], "blocked")
            self.assertIn("缺失上下文", qa_blk_alerts[0]["reason"])
            # Must not emit duplicate qa_design alert for core subtask T001-s1 while qa_sid_blk alert is active
            self.assertFalse(
                any(a.get("subtask_id") == "T001-s1" and a.get("subtask_kind") == "qa_design" for a in view_blk.alerts)
            )

            # Dashboard rendering checks (statusline / status_table / digest) while QA is active/blocked
            table_txt = format_status_table(view_blk)
            self.assertIn("ROLE", table_txt)
            self.assertIn("QA", table_txt)
            digest_txt = format_digest(db, "T001")
            self.assertIn("QA:blocked", digest_txt)
            self.assertIn("独立 QA", digest_txt)

            # Skip QA gate -> closes QA tab, unblocks and dispatches s1, clears QA alert
            sk = skip_qa_gate(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                target_id="T001-s1",
                reason="紧急热修，人工核验替代",
            )
            self.assertIn("T001-s1", sk["skipped_subtasks"])
            self.assertIn(qa_sid_blk, sk["closed_qa_agents"])
            self.assertIn(qa_tab_blk, herdr.closed_tabs)
            self.assertEqual(db.get_subtask("T001-s1")["qa_status"], "skipped")  # type: ignore[index]
            self.assertEqual(db.get_subtask("T001-s1")["status"], "running")  # type: ignore[index]

            # Part C: Stale qa_design failed alert is suppressed once target subtask has qa_status='skipped' or 'done'
            view_after_skip = sync_with_herdr(self.cfg, db, herdr, include_repo_changes=False)  # type: ignore[arg-type]
            self.assertFalse(
                any(a.get("subtask_kind") == "qa_design" for a in view_after_skip.alerts),
                f"Expected stale qa_design alerts suppressed, got: {view_after_skip.alerts}",
            )

        # --- Part B: Legacy SQLite without qa_* columns migrates smoothly & dispatches without stall ---
        legacy_db_path = self.tmp_path / "legacy_fleet.db"
        conn = sqlite3.connect(str(legacy_db_path))
        conn.executescript(
            """
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'planning',
                priority INTEGER NOT NULL DEFAULT 2,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE subtasks (
                id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                base_branch TEXT NOT NULL DEFAULT 'main',
                branch TEXT,
                worktree_path TEXT,
                write_scope TEXT NOT NULL DEFAULT '[]',
                depends_on TEXT NOT NULL DEFAULT '[]',
                waiting_on TEXT NOT NULL DEFAULT '[]',
                profile TEXT NOT NULL DEFAULT 'architect',
                assigned_profile TEXT,
                integration_branch TEXT,
                merged_commit TEXT,
                prompt TEXT NOT NULL DEFAULT '',
                verify_cmd TEXT NOT NULL DEFAULT '',
                agent_name TEXT,
                agent_kind TEXT,
                pane_id TEXT,
                tab_id TEXT,
                workspace_id TEXT,
                herdr_status TEXT NOT NULL DEFAULT 'unassigned',
                status TEXT NOT NULL DEFAULT 'pending',
                subtask_kind TEXT NOT NULL DEFAULT 'task',
                modules TEXT NOT NULL DEFAULT '[]',
                scope_summary TEXT NOT NULL DEFAULT '',
                injected_contexts TEXT NOT NULL DEFAULT '[]',
                test_cases TEXT NOT NULL DEFAULT '[]',
                test_review_status TEXT NOT NULL DEFAULT '',
                test_review_summary TEXT NOT NULL DEFAULT '',
                test_review_round INTEGER NOT NULL DEFAULT 0,
                corrections TEXT NOT NULL DEFAULT '[]',
                scope_violations TEXT NOT NULL DEFAULT '[]',
                summary TEXT NOT NULL DEFAULT '',
                artifacts TEXT NOT NULL DEFAULT '[]',
                check_result TEXT NOT NULL DEFAULT '',
                started_at TEXT,
                finished_at TEXT,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT INTO tasks (id, title, repo, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("T010", "遗留任务", "FAULT_REPO", "running", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
        )
        conn.execute(
            """
            INSERT INTO subtasks (id, task_id, title, repo, write_scope, depends_on, profile, prompt, status, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("T010-s1", "T010", "旧版待排子任务", "FAULT_REPO", '["src/b.py"]', "[]", "architect", "legacy", "pending", "2026-01-01T00:00:00Z"),
        )
        conn.commit()
        conn.close()

        with FleetDB(legacy_db_path) as ldb:
            cols = {r[1] for r in ldb.conn.execute("PRAGMA table_info(subtasks)").fetchall()}
            for col in ("qa_status", "qa_mode", "qa_summary", "qa_agent_subtask_id", "qa_round"):
                self.assertIn(col, cols)
            leg_sub = ldb.get_subtask("T010-s1")
            assert leg_sub is not None
            self.assertEqual(leg_sub["qa_status"], "")
            self.assertEqual(leg_sub["qa_mode"], "")
            self.assertEqual(leg_sub["qa_round"], 0)
            selected, held = select_dispatchable_subtasks(self.cfg, ldb.list_subtasks())
            self.assertEqual([s["id"] for s in selected], ["T010-s1"])
            self.assertEqual(held, [])
            # Legacy subtask renders without QA: noise in digest
            legacy_digest = format_digest(ldb, "T010")
            self.assertNotIn("QA:", legacy_digest)

        # --- Part D: Real HTTP API (/api/context/preview, /api/context/save, /api/qa/* + 400 validation) & CLI ---
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("HTTP QA 契约测试", "FAULT_REPO")
            apply_plan(
                self.cfg,
                db,
                "T002",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "HTTP 契约节点",
                            "repo": "FAULT_REPO",
                            "write_scope": ["src/b.py"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "实现 B",
                        }
                    ]
                },
            )

        herdr_http = FakeHerdrClient()
        srv = create_server(self.cfg, host="127.0.0.1", port=0, herdr=herdr_http)  # type: ignore[arg-type]
        port = srv.server_address[1]
        th = _threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()

        def _http_post(path: str, payload: dict) -> tuple[int, dict]:
            req = _req.Request(
                f"http://127.0.0.1:{port}{path}",
                data=_json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with _req.urlopen(req, timeout=5) as resp:
                    return resp.status, _json.loads(resp.read().decode("utf-8"))
            except _urlerr.HTTPError as err:
                with err:
                    return err.code, _json.loads(err.read().decode("utf-8"))

        try:
            # /api/context/preview role=qa / planner / worker / invalid(400)
            st, qa_prev = _http_post("/api/context/preview", {"role": "qa", "repo": "FAULT_REPO"})
            self.assertEqual(st, 200)
            self.assertTrue(any(c["id"] == "qa-test-framework" for c in qa_prev["injected"]))

            st, pl_prev = _http_post("/api/context/preview", {"role": "planner", "repo": "FAULT_REPO"})
            self.assertEqual(st, 200)
            self.assertFalse(any(c["id"] == "qa-test-framework" for c in pl_prev["injected"]))

            st, bad_prev = _http_post("/api/context/preview", {"role": "invalid_role", "repo": "FAULT_REPO"})
            self.assertEqual(st, 400)
            self.assertIn("error", bad_prev)

            # /api/context/save valid list inject_to & invalid inject_to -> 400
            st, save_ok = _http_post(
                "/api/context/save",
                {
                    "id": "http-qa-ctx",
                    "title": "HTTP QA 上下文",
                    "layer": "module",
                    "inject_to": ["planner", "qa"],
                    "content": "http ctx",
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(save_ok["context"]["inject_to"], "planner,qa")

            st, save_bad = _http_post(
                "/api/context/save",
                {"id": "http-bad-ctx", "title": "Bad", "layer": "module", "inject_to": "unknown_role", "content": "x"},
            )
            self.assertEqual(st, 400)

            # /api/qa/trigger 400 checks & 200 launch
            st, _ = _http_post("/api/qa/trigger", {})
            self.assertEqual(st, 400)
            st, _ = _http_post("/api/qa/trigger", {"target_id": "T002", "mode": "invalid_mode"})
            self.assertEqual(st, 400)
            st, trig_ok = _http_post("/api/qa/trigger", {"target_id": "T002", "mode": "pre_impl"})
            self.assertEqual(st, 200)
            self.assertTrue(trig_ok["result"]["started"])

            # /api/state reflects active QA agent & statusline has Q:1
            with _req.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=5) as resp:
                state_json = _json.loads(resp.read().decode("utf-8"))
            self.assertTrue(any(a.get("role") == "qa" for a in state_json.get("agents") or []))
            t2_state = next(t for t in state_json["tasks"] if t["id"] == "T002")
            self.assertEqual(t2_state["counts"]["active_qa"], 1)

            with FleetDB(self.cfg.db_path) as db:
                v_live = sync_with_herdr(self.cfg, db, herdr_http, include_repo_changes=False)  # type: ignore[arg-type]
                self.assertIn("Q:1", format_statusline(v_live))

            # /api/qa/block 400 (missing summary) & 200
            st, _ = _http_post("/api/qa/block", {"target_id": "T002-s1"})
            self.assertEqual(st, 400)
            st, blk_ok = _http_post("/api/qa/block", {"target_id": "T002-s1", "summary": "缺失上下文：测试阻断"})
            self.assertEqual(st, 200)
            self.assertEqual(blk_ok["result"]["status"], "blocked")

            # /api/qa/publish 400 (bad test_cases type / empty pre_impl) & 200
            st, _ = _http_post("/api/qa/publish", {"target_id": "T002-s1", "test_cases": "not-a-list"})
            self.assertEqual(st, 400)
            st, _ = _http_post("/api/qa/publish", {"target_id": "T002-s1", "test_cases": []})
            self.assertEqual(st, 400)
            st, pub_ok = _http_post(
                "/api/qa/publish",
                {
                    "target_id": "T002-s1",
                    "test_cases": [
                        {
                            "id": "TC-HTTP-01",
                            "title": "HTTP QA 发布测试",
                            "scenario": "调用 API",
                            "expected": "返回 200",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "happy",
                        }
                    ],
                    "summary": "HTTP 发布成功",
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(pub_ok["result"]["updated_subtasks"], ["T002-s1"])

            # /api/qa/skip 400 & 200
            st, _ = _http_post("/api/qa/skip", {})
            self.assertEqual(st, 400)
            st, skip_ok = _http_post("/api/qa/skip", {"target_id": "T002-s1", "reason": "HTTP skip 验证"})
            self.assertEqual(st, 200)
            self.assertIn("T002-s1", skip_ok["result"]["skipped_subtasks"])
        finally:
            srv.shutdown()
            srv.server_close()

        # Verify CLI qa-design / qa-block / qa-publish / qa-skip end-to-end wiring
        with FleetDB(self.cfg.db_path) as db:
            db.create_task("CLI QA 命令验证", "FAULT_REPO")
            apply_plan(
                self.cfg,
                db,
                "T003",
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "CLI QA 子任务",
                            "repo": "FAULT_REPO",
                            "write_scope": ["src/a.py"],
                            "depends_on": [],
                            "profile": "architect",
                            "prompt": "CLI 测试",
                        }
                    ]
                },
            )

        with mock.patch("herdr_fleet.cli.load_config", return_value=self.cfg), mock.patch(
            "herdr_fleet.cli.HerdrClient", return_value=herdr
        ):
            def _run_qa_cli(argv: list[str]) -> dict:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = cli_main(argv)
                self.assertEqual(rc, 0)
                return _json.loads(buf.getvalue())

            r_des = _run_qa_cli(["qa-design", "T003", "--mode", "pre_impl"])
            self.assertTrue(r_des["started"])
            r_blk = _run_qa_cli(["qa-block", "T003-s1", "--summary", "缺失上下文：CLI 阻塞验证"])
            self.assertEqual(r_blk["status"], "blocked")
            r_pub = _run_qa_cli(
                [
                    "qa-publish",
                    "T003-s1",
                    "--no-dispatch",
                    "--json",
                    _json.dumps(
                        [
                            {
                                "id": "TC-CLI-01",
                                "title": "CLI 发布用例",
                                "scenario": "执行命令",
                                "expected": "写入 source=qa",
                                "kind": "unit",
                                "fidelity": "L1",
                                "dimension": "happy",
                            }
                        ],
                        ensure_ascii=False,
                    ),
                    "--summary",
                    "CLI QA 发布完成",
                ]
            )
            self.assertEqual(r_pub["updated_subtasks"], ["T003-s1"])
            r_skp = _run_qa_cli(["qa-skip", "T003-s1", "--no-dispatch", "--reason", "CLI 跳过验证"])
            self.assertIn("T003-s1", r_skp["skipped_subtasks"])

    def test_t045_acceptance_gate_engine_and_db_migration(self) -> None:
        import sqlite3 as _sqlite3

        from herdr_fleet.acceptance_gate import (
            AcceptanceGateError,
            classify_mock_entry,
            determine_min_fidelity,
            enforce_task_level_acceptance,
            is_task_level_acceptance_subtask,
            validate_task_level_acceptance,
        )
        from herdr_fleet.db import normalize_acceptance_tier

        # 1. Unit tier (explicit unit + ordinary unannotated subtask): L1 + local fault mock allowed
        unit_explicit = {
            "id": "T100-s1",
            "title": "实现核心解析模块",
            "repo": "herdr-fleet",
            "acceptance_tier": "unit",
            "subtask_kind": "task",
            "depends_on": [],
        }
        unit_implicit = {
            "id": "T100-s2",
            "title": "补齐后端 DTO 序列化",
            "repo": "backend-svc",
            "acceptance_tier": "",
            "subtask_kind": "task",
            "depends_on": ["T100-s1"],
        }
        unit_cases = [
            {
                "id": "TC-U1",
                "title": "超时故障注入单测",
                "fidelity": "L1",
                "mocks": ["LoopbackAdminStub", "LocalTimeoutInjector"],
                "status": "pass",
            }
        ]
        for sub in (unit_explicit, unit_implicit):
            self.assertFalse(is_task_level_acceptance_subtask(sub, all_task_subtasks=[unit_explicit, unit_implicit]))
            for stg in ("test_plan", "qa_publish", "test_review", "report"):
                res = validate_task_level_acceptance(
                    subtask=sub,
                    test_cases=unit_cases,
                    stage=stg,
                    checks="L1 单测 + LoopbackAdminStub 故障注入通过",
                    report_status="done" if stg == "report" else "",
                )
                self.assertTrue(res.passed, f"{sub['id']} stage={stg} unexpectedly blocked: {res.format_error()}")
                self.assertFalse(res.is_task_level)

        # Non-core and post_design subtasks are never misclassified as task_acceptance
        self.assertFalse(
            is_task_level_acceptance_subtask(
                {"id": "T100-qa1", "title": "任务级验收 QA", "subtask_kind": "qa_design", "acceptance_tier": "task_acceptance"}
            )
        )
        self.assertFalse(
            is_task_level_acceptance_subtask(
                {"id": "T100-d1", "title": "架构设计文档（任务级验收）", "qa_mode": "post_design", "acceptance_tier": "task_acceptance"}
            )
        )

        # 2. Task-level acceptance recognition: explicit acceptance_tier='task_acceptance' & implicit Integrator/任务级验收
        task_acc_explicit = {
            "id": "T100-s3",
            "title": "CLI 回归收口（纯内部 CLI，无终端用户可见面，免 L4）",
            "repo": "herdr-fleet",
            "acceptance_tier": "task_acceptance",
            "depends_on": ["T100-s1"],
        }
        task_acc_implicit_int = {
            "id": "T100-s4",
            "title": "全链路收口验证（Integrator，无终端用户可见面，免 L4）",
            "repo": "herdr-fleet",
            "acceptance_tier": "",
            "depends_on": ["T100-s1"],
        }
        task_acc_implicit_zh = {
            "id": "T100-s5",
            "title": "任务级验收：验证真实 CLI",
            "scope_summary": "纯内部 CLI，免 L4",
            "repo": "herdr-fleet",
            "acceptance_tier": "",
            "depends_on": ["T100-s1"],
        }
        for sub in (task_acc_explicit, task_acc_implicit_int, task_acc_implicit_zh):
            self.assertTrue(is_task_level_acceptance_subtask(sub, all_task_subtasks=[unit_explicit, sub]))
            self.assertEqual(determine_min_fidelity(sub, all_task_subtasks=[sub]), "L2")

        # Minimum fidelity derivation across L2 (internal CLI), L3 (CROSS / multi-service), L4 (client / 3D / UI)
        self.assertEqual(
            determine_min_fidelity(
                {"id": "T200-s2", "title": "跨仓联调验收", "repo": "backend-svc", "acceptance_tier": "task_acceptance"},
                task={"id": "T200", "repo": "CROSS", "title": "backend-svc 与 gateway-svc 进房联调"},
            ),
            "L3",
        )
        self.assertEqual(
            determine_min_fidelity(
                {"id": "T201-s2", "title": "客户端画面验收", "repo": "client-app", "acceptance_tier": "task_acceptance"},
                task={"id": "T201", "repo": "client-app", "title": "3D 渲染与遮罩核验"},
            ),
            "L4",
        )

        # Forbidden core mocks and L0/L1-only fidelity must be rejected on both explicit & implicit task_acceptance
        forbidden_entries = [
            "LoopbackAdminStub",
            "LoopbackSandboxStub",
            "FakeRuntime",
            "FakeContainerRuntime",
            "MockHmhServer",
            "手写理想JSON假响应",
        ]
        for target_sub in (task_acc_explicit, task_acc_implicit_int):
            for bad_mock in forbidden_entries:
                res_bad = validate_task_level_acceptance(
                    subtask=target_sub,
                    test_cases=[{"id": "TC-01", "title": "实盘验证", "fidelity": "L2", "mocks": [bad_mock], "status": "pass"}],
                    stage="test_plan",
                )
                self.assertFalse(res_bad.passed, f"Expected block for {bad_mock} on {target_sub['id']}")
                self.assertIn("FORBIDDEN_CORE_MOCK", {v.code for v in res_bad.violations})

            for low_fid in ("L0", "L1", ""):
                res_low = validate_task_level_acceptance(
                    subtask=target_sub,
                    test_cases=[{"id": "TC-01", "title": "仅低级别验证", "fidelity": low_fid, "mocks": [], "status": "pass"}],
                    stage="test_plan",
                )
                self.assertFalse(res_low.passed, f"Expected INSUFFICIENT_FIDELITY for fidelity={low_fid!r}")
                self.assertIn("INSUFFICIENT_FIDELITY", {v.code for v in res_low.violations})

        # 3. Irreversible external production write isolation whitelist allowed; piggybacked core stub blocked
        for ok_mock in ("external_write_isolation:staging_test_table", "prod_write_isolation:billing_dry_run", "dry_run"):
            allowed, _ = classify_mock_entry(ok_mock)
            self.assertTrue(allowed, f"Expected whitelist allow for {ok_mock}")
            res_wl = validate_task_level_acceptance(
                subtask=task_acc_explicit,
                test_cases=[{"id": "TC-WL", "title": "外部写隔离实盘", "fidelity": "L2", "mocks": [ok_mock], "status": "pass"}],
                stage="report",
                report_status="done",
                checks="最高等级: L2\n真实运行组件: herdr-fleet CLI + SQLite\nMock / 绕过项: 无核心 Mock\n环境缺口: 无",
            )
            self.assertTrue(res_wl.passed, res_wl.format_error())

        for mixed_mock in (
            "staging_test_table + LoopbackAdminStub",
            "external_write_isolation:staging_test_table + FakeRuntime",
            "dry_run + MockHmhServer",
        ):
            allowed, reason = classify_mock_entry(mixed_mock)
            self.assertFalse(allowed, f"Piggybacked mock must be rejected: {mixed_mock}")
            self.assertIn("forbidden_core_mock", reason)
            res_mix = validate_task_level_acceptance(
                subtask=task_acc_explicit,
                test_cases=[{"id": "TC-MIX", "title": "夹带核心桩", "fidelity": "L2", "mocks": [mixed_mock], "status": "pass"}],
                stage="test_plan",
            )
            self.assertFalse(res_mix.passed)
            self.assertIn("FORBIDDEN_CORE_MOCK", {v.code for v in res_mix.violations})

        # 4. Negated statements in checks must NOT false-positive, while positive reversals MUST still be blocked
        compliant_pass_cases = [{"id": "TC-OK", "title": "真实 CLI 实盘", "fidelity": "L2", "mocks": [], "status": "pass"}]
        negated_checks = (
            "《测试真实度声明卡》\n"
            "- 最高等级: L2\n"
            "- 真实运行组件: python3 bin/herdr-fleet + SQLite + Git\n"
            "- Mock / 绕过项: 无 Mock / 禁止 LoopbackAdminStub / 未使用 FakeRuntime / 零回环桩\n"
            "- 环境缺口: 无（未跳过实盘）"
        )
        res_neg = validate_task_level_acceptance(
            subtask=task_acc_explicit,
            test_cases=compliant_pass_cases,
            stage="report",
            report_status="done",
            checks=negated_checks,
            summary="完成真实 CLI 实盘验证，无环境缺口",
        )
        self.assertTrue(res_neg.passed, f"Negated declaration card false-positived: {res_neg.format_error()}")

        reversal_checks = "Mock / 绕过项: 无前端 Mock，但使用了 LoopbackAdminStub"
        res_rev = validate_task_level_acceptance(
            subtask=task_acc_explicit,
            test_cases=compliant_pass_cases,
            stage="report",
            report_status="done",
            checks=reversal_checks,
        )
        self.assertFalse(res_rev.passed)
        self.assertIn("FORBIDDEN_CORE_MOCK", {v.code for v in res_rev.violations})

        # 5. Missing env INCONCLUSIVE / skipped test case blocks report=done, allows report=blocked
        res_inc = validate_task_level_acceptance(
            subtask=task_acc_explicit,
            test_cases=compliant_pass_cases,
            stage="report",
            report_status="done",
            checks="INCONCLUSIVE: 缺少实盘环境凭证",
        )
        self.assertFalse(res_inc.passed)
        self.assertIn("ENV_GAP_CANNOT_PASS", {v.code for v in res_inc.violations})

        res_skip = validate_task_level_acceptance(
            subtask=task_acc_explicit,
            test_cases=[{"id": "TC-SKIP", "title": "实盘验证", "fidelity": "L2", "mocks": [], "status": "skipped"}],
            stage="report",
            report_status="done",
            checks="最高等级: L2",
        )
        self.assertFalse(res_skip.passed)
        self.assertIn("UNPASSING_REAL_RUN_EVIDENCE", {v.code for v in res_skip.violations})

        with self.assertRaises(AcceptanceGateError):
            enforce_task_level_acceptance(
                subtask=task_acc_explicit,
                test_cases=[{"id": "TC-SKIP", "title": "实盘验证", "fidelity": "L2", "mocks": [], "status": "skipped"}],
                stage="report",
                report_status="done",
            )

        res_blocked = validate_task_level_acceptance(
            subtask=task_acc_explicit,
            test_cases=[{"id": "TC-SKIP", "title": "实盘验证", "fidelity": "L2", "mocks": [], "status": "skipped"}],
            stage="report",
            report_status="blocked",
            summary="缺失上下文：缺少实盘测试环境凭证",
            checks="INCONCLUSIVE: 缺少实盘环境",
        )
        self.assertTrue(res_blocked.passed, res_blocked.format_error())

        # 6. db.py acceptance_tier idempotent legacy migration & persistence
        legacy_db_path = self.tmp_path / "legacy_t045.db"
        conn = _sqlite3.connect(legacy_db_path)
        conn.executescript(
            """
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'planning',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE subtasks (
                id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                title TEXT NOT NULL,
                repo TEXT NOT NULL,
                base_branch TEXT NOT NULL DEFAULT 'main',
                branch TEXT,
                worktree_path TEXT,
                write_scope TEXT NOT NULL DEFAULT '[]',
                depends_on TEXT NOT NULL DEFAULT '[]',
                waiting_on TEXT NOT NULL DEFAULT '[]',
                profile TEXT NOT NULL DEFAULT 'fast-exec',
                assigned_profile TEXT,
                integration_branch TEXT,
                merged_commit TEXT,
                prompt TEXT NOT NULL DEFAULT '',
                verify_cmd TEXT NOT NULL DEFAULT '',
                agent_name TEXT,
                agent_kind TEXT,
                pane_id TEXT,
                tab_id TEXT,
                workspace_id TEXT,
                herdr_status TEXT NOT NULL DEFAULT 'unassigned',
                status TEXT NOT NULL DEFAULT 'pending',
                subtask_kind TEXT NOT NULL DEFAULT 'task',
                modules TEXT NOT NULL DEFAULT '[]',
                scope_summary TEXT NOT NULL DEFAULT '',
                injected_contexts TEXT NOT NULL DEFAULT '[]',
                test_cases TEXT NOT NULL DEFAULT '[]',
                test_review_status TEXT NOT NULL DEFAULT '',
                test_review_summary TEXT NOT NULL DEFAULT '',
                test_review_round INTEGER NOT NULL DEFAULT 0,
                qa_status TEXT NOT NULL DEFAULT '',
                qa_mode TEXT NOT NULL DEFAULT '',
                qa_summary TEXT NOT NULL DEFAULT '',
                qa_agent_subtask_id TEXT NOT NULL DEFAULT '',
                qa_round INTEGER NOT NULL DEFAULT 0,
                corrections TEXT NOT NULL DEFAULT '[]',
                scope_violations TEXT NOT NULL DEFAULT '[]',
                summary TEXT NOT NULL DEFAULT '',
                artifacts TEXT NOT NULL DEFAULT '[]',
                check_result TEXT NOT NULL DEFAULT '',
                started_at TEXT,
                finished_at TEXT,
                updated_at TEXT NOT NULL
            );
            INSERT INTO tasks (id, title, repo, description, status, created_at, updated_at)
            VALUES ('T099', '旧库任务', 'herdr-fleet', 'legacy', 'queued', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            INSERT INTO subtasks (id, task_id, title, repo, status, updated_at)
            VALUES ('T099-s1', 'T099', '旧库子任务', 'herdr-fleet', 'pending', '2026-01-01T00:00:00Z');
            """
        )
        conn.commit()
        conn.close()

        # First open migrates acceptance_tier; second open is idempotent
        with FleetDB(legacy_db_path) as ldb1:
            cols = {r[1] for r in ldb1.conn.execute("PRAGMA table_info(subtasks)").fetchall()}
            self.assertIn("acceptance_tier", cols)
            old_sub = ldb1.get_subtask("T099-s1")
            assert old_sub is not None
            self.assertEqual(old_sub["acceptance_tier"], "")
            ldb1.upsert_subtask(
                "T099-s2",
                "T099",
                "收口验收",
                "herdr-fleet",
                acceptance_tier="task_acceptance",
            )
            self.assertEqual(ldb1.get_subtask("T099-s2")["acceptance_tier"], "task_acceptance")  # type: ignore[index]
            ldb1.update_subtask("T099-s1", acceptance_tier="unit")
            self.assertEqual(ldb1.get_subtask("T099-s1")["acceptance_tier"], "unit")  # type: ignore[index]

        with FleetDB(legacy_db_path) as ldb2:
            self.assertEqual(ldb2.get_subtask("T099-s2")["acceptance_tier"], "task_acceptance")  # type: ignore[index]
            self.assertEqual(ldb2.get_subtask("T099-s1")["acceptance_tier"], "unit")  # type: ignore[index]
            with self.assertRaises(ValueError):
                normalize_acceptance_tier("invalid_tier")
            with self.assertRaises(ValueError):
                ldb2.update_subtask("T099-s1", acceptance_tier="bogus")

    def test_t045_global_contexts_and_builtin_sync(self) -> None:
        from herdr_fleet.contexts import (
            ContextDoc,
            build_planner_context_bundle,
            build_qa_context_bundle,
            build_worker_context_bundle,
            default_starter_contexts,
            get_context,
            save_context,
            sync_builtin_contexts,
        )

        # 1. Verify default_starter_contexts retains all existing clauses & includes T045 live-run redline
        starters = {d.id: d for d in default_starter_contexts()}
        gp = starters["global-principles"]
        self.assertEqual(gp.layer, "global")
        self.assertEqual(gp.inject_to, "all")
        for expected_clause in (
            "反权威偏误",
            "用户体验第一（感知缺陷 = P0）",
            "分层验收原则",
            "任务级验收实盘红线",
            "LoopbackAdminStub",
            "FakeContainerRuntime",
            "唯一隔离例外",
            "缺环境硬约束",
            "严格遵守范围边界",
            "自主决策，只问缺失上下文",
            "跨仓先定契约再并行",
        ):
            self.assertIn(expected_clause, gp.content, f"global-principles missing clause: {expected_clause}")

        qa_doc = starters["qa-test-framework"]
        self.assertEqual(qa_doc.layer, "global")
        self.assertEqual(qa_doc.inject_to, "qa")
        for expected_clause in (
            "用户体验是第一红线",
            "P0 一票否决红线（任务级收口验收必须实盘，禁止模拟替代真实全链路）",
            "LoopbackAdminStub",
            "FakeContainerRuntime",
            "唯一允许的外部副作用隔离白名单",
            "缺环境 fail-closed",
            "自动化门禁",
            "客户端消费面",
            "合并解冲突后的终态复测红线",
            "反孤立态",
            "数据全生命周期与 SRE 韧性必查",
            "决策消歧铁律",
        ):
            self.assertIn(expected_clause, qa_doc.content, f"qa-test-framework missing clause: {expected_clause}")

        # 2. Verify sync_builtin_contexts create / dry_run / idempotent unchanged / update / unknown fail-closed / custom preserved
        sync_dir = self.tmp_path / "t045_sync_contexts"
        sync_dir.mkdir(parents=True, exist_ok=True)
        custom_doc = ContextDoc(
            id="custom-user-module",
            title="用户自定义模块纲领",
            layer="module",
            summary="自定义业务模块约束",
            repos=["herdr-fleet"],
            inject_to="all",
            priority=45,
            content="严禁同步命令覆盖或删除本自定义模块文档。",
        )
        save_context(sync_dir, custom_doc)

        # dry_run must report created without writing files
        dry_res = sync_builtin_contexts(sync_dir, ids=["global-principles", "qa-test-framework"], dry_run=True)
        self.assertTrue(dry_res["dry_run"])
        self.assertEqual(dry_res["created"], ["global-principles", "qa-test-framework"])
        self.assertFalse((sync_dir / "global-principles.md").exists())
        self.assertFalse((sync_dir / "qa-test-framework.md").exists())
        self.assertTrue((sync_dir / "custom-user-module.md").exists())

        # real create
        res1 = sync_builtin_contexts(sync_dir, ids=["global-principles", "qa-test-framework"])
        self.assertEqual(res1["created"], ["global-principles", "qa-test-framework"])
        self.assertEqual(res1["updated"], [])
        self.assertEqual(res1["unchanged"], [])
        self.assertTrue((sync_dir / "global-principles.md").exists())
        self.assertTrue((sync_dir / "qa-test-framework.md").exists())
        custom_after = get_context(sync_dir, "custom-user-module")
        assert custom_after is not None
        self.assertIn("严禁同步命令覆盖或删除本自定义模块文档", custom_after.content)

        # second run is idempotent -> unchanged
        res2 = sync_builtin_contexts(sync_dir, ids=["global-principles", "qa-test-framework"])
        self.assertEqual(res2["created"], [])
        self.assertEqual(res2["updated"], [])
        self.assertEqual(res2["unchanged"], ["global-principles", "qa-test-framework"])

        # stale file gets updated while fresh file remains unchanged
        stale_gp = get_context(sync_dir, "global-principles")
        assert stale_gp is not None
        stale_gp.content = "## 旧版总纲\n- 缺少 T045 实盘红线"
        save_context(sync_dir, stale_gp)
        res3 = sync_builtin_contexts(sync_dir, ids=["global-principles", "qa-test-framework"])
        self.assertEqual(res3["updated"], ["global-principles"])
        self.assertEqual(res3["unchanged"], ["qa-test-framework"])
        restored_gp = get_context(sync_dir, "global-principles")
        assert restored_gp is not None
        self.assertIn("任务级验收实盘红线", restored_gp.content)

        # unknown ID must fail-closed with ValueError
        with self.assertRaises(ValueError):
            sync_builtin_contexts(sync_dir, ids=["does-not-exist"])
        self.assertTrue((sync_dir / "custom-user-module.md").exists())

        # 3. Verify qa-test-framework NEVER leaks into planner or worker context bundles
        p_bundle = build_planner_context_bundle(sync_dir, task_repo="herdr-fleet", title="CLI 门禁回归")
        w_bundle = build_worker_context_bundle(sync_dir, repo="herdr-fleet", write_scope=["tests/test_fleet.py"])
        q_bundle = build_qa_context_bundle(sync_dir, task_repo="herdr-fleet", repo="herdr-fleet")

        p_ids = [c["id"] for c in p_bundle["injected"]]
        w_ids = [c["id"] for c in w_bundle["injected"]]
        q_ids = [c["id"] for c in q_bundle["injected"]]
        self.assertIn("global-principles", p_ids)
        self.assertNotIn("qa-test-framework", p_ids)
        self.assertNotIn("资深 QA 5 步分析法", p_bundle["markdown"])
        self.assertIn("global-principles", w_ids)
        self.assertNotIn("qa-test-framework", w_ids)
        self.assertNotIn("资深 QA 5 步分析法", w_bundle["markdown"])
        self.assertIn("global-principles", q_ids)
        self.assertIn("qa-test-framework", q_ids)
        self.assertIn("P0 一票否决红线", q_bundle["markdown"])

    def test_t045_all_role_prompts_live_acceptance_redlines(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.prompts import (
            build_merge_push_prompt,
            build_planner_prompt,
            build_qa_design_prompt,
            build_task_intake_prompt,
            build_test_review_prompt,
            build_worker_prompt,
        )

        repo = RepoConfig(name="herdr-fleet", path=self.tmp_path, default_base="main")
        task = {
            "id": "T945",
            "title": "强化任务级验收实盘红线",
            "repo": "herdr-fleet",
            "description": "验证全角色实盘门禁提示词",
        }
        unit_sub = {
            "id": "T945-s1",
            "title": "实现门禁引擎",
            "repo": "herdr-fleet",
            "write_scope": ["herdr_fleet/acceptance_gate.py"],
            "depends_on": [],
            "acceptance_tier": "unit",
            "qa_mode": "pre_impl",
            "prompt": "实现门禁规则",
        }
        integrator_sub = {
            "id": "T945-s2",
            "title": "任务级全链路实盘收口验收（Integrator，纯内部 CLI，无终端用户可见面，免 L4）",
            "repo": "herdr-fleet",
            "write_scope": ["tests/test_fleet.py"],
            "depends_on": ["T945-s1"],
            "acceptance_tier": "task_acceptance",
            "qa_mode": "pre_impl",
            "prompt": "真实 CLI + SQLite 全链路实盘验证",
            "test_cases": [
                {
                    "id": "TC-01",
                    "title": "真实 CLI 拦截验证",
                    "fidelity": "L2",
                    "dimension": "fault",
                    "mocks": [],
                }
            ],
        }
        all_subs = [unit_sub, integrator_sub]

        # 1. Planner & Task Intake prompts
        planner_prompt = build_planner_prompt(task, self.cfg)
        intake_prompt = build_task_intake_prompt(task, self.cfg)
        for label, prompt_text in (("planner", planner_prompt), ("task_intake", intake_prompt)):
            self.assertIn("任务级验收实盘红线（P0 一票否决）", prompt_text, label)
            self.assertIn("task_acceptance", prompt_text, label)
            self.assertIn("LoopbackAdminStub", prompt_text, label)
            self.assertIn("external_write_isolation", prompt_text, label)
            self.assertIn("blocked", prompt_text, label)

        # 2. Independent QA prompts (pre_impl & post_design)
        qa_pre = build_qa_design_prompt(
            task,
            all_subs,
            self.cfg,
            mode="pre_impl",
            qa_subtask_id="T945-qa1",
            target_id="T945",
            all_subtasks=all_subs,
        )
        self.assertIn("P0 一票否决红线（任务级实盘）", qa_pre)
        self.assertIn("external_write_isolation", qa_pre)
        self.assertIn("herdr-fleet qa-block", qa_pre)
        self.assertIn("herdr-fleet qa-publish", qa_pre)
        self.assertIn("L2", qa_pre)

        qa_post = build_qa_design_prompt(
            task,
            [integrator_sub],
            self.cfg,
            mode="post_design",
            qa_subtask_id="T945-qa2",
            target_id="T945-s2",
            all_subtasks=all_subs,
            deliverable_paths=["docs/design.md"],
        )
        self.assertIn("P0 实盘可验收性审查（一票否决）", qa_post)
        self.assertIn("LoopbackStub", qa_post)
        self.assertIn("external_write_isolation", qa_post)
        self.assertIn("herdr-fleet qa-block", qa_post)

        # 3. Test-review prompt
        tr_prompt = build_test_review_prompt(task, integrator_sub, all_subtasks=all_subs)
        self.assertIn("P0 一票否决红线（任务级实盘，最高优先级）", tr_prompt)
        self.assertIn("external_write_isolation", tr_prompt)
        self.assertIn("needs_revision", tr_prompt)
        self.assertIn("blocked", tr_prompt)

        # 4. Integrator Worker vs Unit Worker prompts
        w_int = build_worker_prompt(task, integrator_sub, repo, self.tmp_path / "r_int.md")
        self.assertIn("任务级收口验收（Integrator）实盘红线 — P0 一票否决", w_int)
        self.assertIn("LoopbackAdminStub", w_int)
        self.assertIn("external_write_isolation", w_int)
        self.assertIn("--status blocked", w_int)

        w_unit = build_worker_prompt(task, unit_sub, repo, self.tmp_path / "r_unit.md")
        self.assertIn("单元层验收边界", w_unit)
        self.assertIn("L1/L2", w_unit)
        self.assertNotIn("任务级收口验收（Integrator）实盘红线", w_unit)

        # 5. Merge-push prompt
        mp_sub = {
            "id": "T945-mp1",
            "title": "合并推送",
            "repo": "herdr-fleet",
            "worktree_path": str(self.tmp_path),
            "branch": "fleet/t945-mp1",
        }
        mp_prompt = build_merge_push_prompt(
            task,
            mp_sub,
            repo,
            source_branch="fleet/t945-integration",
            target_branch="main",
            remote="origin",
        )
        self.assertIn("终态实盘验收与冲突复测红线（P0 一票否决）", mp_prompt)
        self.assertIn("external_write_isolation", mp_prompt)
        self.assertIn("发生真实冲突解决或额外补丁时，严禁仅凭 `L0/L1` 单测直接推送", mp_prompt)
        self.assertIn("--status blocked", mp_prompt)

    def test_t045_real_cli_sqlite_live_acceptance_gate_e2e(self) -> None:
        import json as _json
        import os as _os
        import sqlite3 as _sqlite3

        # Zero core mocks: drive real `python3 bin/herdr-fleet` subprocess against isolated real SQLite,
        # real temporary Git repo, and real temporary Contexts directory.
        e2e_root = self.tmp_path / "t045_real_cli_e2e"
        e2e_root.mkdir(parents=True, exist_ok=True)
        repo_dir = e2e_root / "demo_cli_repo"
        repo_dir.mkdir()
        subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "t045@test.local"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "T045 Tester"], check=True)
        (repo_dir / "src").mkdir()
        (repo_dir / "src" / "unit.py").write_text("VALUE = 1\n", encoding="utf-8")
        (repo_dir / "tests").mkdir()
        (repo_dir / "tests" / "e2e.py").write_text("# init\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)

        cfg_dir = e2e_root / "config"
        cfg_dir.mkdir()
        ctx_dir = cfg_dir / "contexts"
        ctx_dir.mkdir()
        state_dir = e2e_root / "state"
        wt_root = e2e_root / "worktrees"
        tmp_cfg = cfg_dir / "config.toml"
        tmp_cfg.write_text(
            f"""[fleet]
worktree_root = {_json.dumps(str(wt_root))}
contexts_dir = {_json.dumps(str(ctx_dir))}
auto_merge_integration = false
auto_dispatch_on_report = false
auto_close_done_agent = false
auto_cleanup_done_worktree = false
auto_review_test_plan = false
auto_qa_design = false

[repos.DEMO_CLI]
path = {_json.dumps(str(repo_dir))}
default_base = "main"

[profiles.architect]
label = "arch-pro"
kind = "agy"
max_concurrent = 4
""",
            encoding="utf-8",
        )

        # Seed a user custom module context to verify `context sync` never deletes or overwrites it
        (ctx_dir / "custom-e2e-module.md").write_text(
            '---\nid: "custom-e2e-module"\ntitle: "自定义 E2E 模块"\nlayer: "module"\n'
            'summary: "自定义保留检查"\nrepos: ["DEMO_CLI"]\ninject_to: "all"\npriority: 40\nenabled: true\n---\n'
            "自定义模块内容必须完好保留。\n",
            encoding="utf-8",
        )

        cli_script = ROOT / "bin" / "herdr-fleet"
        cli_env = dict(_os.environ)
        cli_env["HERDR_FLEET_STATE_DIR"] = str(state_dir)
        cli_env["PYTHONPATH"] = str(ROOT)

        def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [sys.executable, str(cli_script), "--config", str(tmp_cfg), *args],
                env=cli_env,
                capture_output=True,
                text=True,
                timeout=30,
            )

        db_path = state_dir / "fleet.db"

        def _query_subtask(sid: str) -> dict:
            with FleetDB(db_path) as db:
                row = db.get_subtask(sid)
                assert row is not None, f"Missing subtask {sid} in real SQLite"
                return row

        def _count_gate_events(sid: str) -> int:
            conn = _sqlite3.connect(db_path)
            try:
                cur = conn.execute(
                    "SELECT COUNT(*) FROM events WHERE kind = 'acceptance_gate_blocked' AND subtask_id = ?",
                    (sid,),
                )
                return int(cur.fetchone()[0])
            finally:
                conn.close()

        # (a) Real `context sync --json` & `context preview --role planner/worker/qa` role isolation
        p_sync1 = _run_cli("context", "sync", "--id", "global-principles", "--id", "qa-test-framework", "--json")
        self.assertEqual(p_sync1.returncode, 0, p_sync1.stderr)
        sync1_json = _json.loads(p_sync1.stdout)
        self.assertEqual(sync1_json["contexts_dir"], str(ctx_dir))
        self.assertEqual(sync1_json["created"], ["global-principles", "qa-test-framework"])
        self.assertTrue((ctx_dir / "custom-e2e-module.md").exists())

        p_sync2 = _run_cli("context", "sync", "--id", "global-principles", "--id", "qa-test-framework", "--json")
        self.assertEqual(p_sync2.returncode, 0, p_sync2.stderr)
        self.assertEqual(_json.loads(p_sync2.stdout)["unchanged"], ["global-principles", "qa-test-framework"])

        p_sync_bad = _run_cli("context", "sync", "--id", "unknown-builtin-id", "--json")
        self.assertNotEqual(p_sync_bad.returncode, 0)

        for role, expect_qa in (("planner", False), ("worker", False), ("qa", True)):
            p_prev = _run_cli("context", "preview", "--role", role, "--repo", "DEMO_CLI", "--json")
            self.assertEqual(p_prev.returncode, 0, p_prev.stderr)
            prev_json = _json.loads(p_prev.stdout)
            ids = [c["id"] for c in prev_json["injected"]]
            self.assertIn("global-principles", ids)
            if expect_qa:
                self.assertIn("qa-test-framework", ids)
            else:
                self.assertNotIn("qa-test-framework", ids)

        # (b) Real `submit` + `plan apply` creating s1 (unit) and s2 (task_acceptance)
        p_sub = _run_cli(
            "submit",
            "--repo",
            "DEMO_CLI",
            "--title",
            "T045 真实 CLI 实盘验证",
            "--no-coordinator",
            "纯内部 CLI 编排验证，无终端用户可见面，免 L4",
        )
        self.assertEqual(p_sub.returncode, 0, p_sub.stderr)
        task_id = _json.loads(p_sub.stdout)["id"]
        self.assertEqual(task_id, "T001")

        plan_file = e2e_root / "plan.json"
        plan_file.write_text(
            _json.dumps(
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "单元实现节点",
                            "repo": "DEMO_CLI",
                            "write_scope": ["src/unit.py"],
                            "depends_on": [],
                            "acceptance_tier": "unit",
                            "qa_mode": "none",
                            "profile": "architect",
                            "prompt": "实现基础单元逻辑",
                        },
                        {
                            "id": "s2",
                            "title": "任务级全链路实盘收口验收（Integrator，纯内部 CLI，无终端用户可见面，免 L4）",
                            "repo": "DEMO_CLI",
                            "write_scope": ["tests/e2e.py"],
                            "depends_on": ["s1"],
                            "acceptance_tier": "task_acceptance",
                            "qa_mode": "pre_impl",
                            "profile": "architect",
                            "prompt": "零核心 Mock 实盘验收",
                        },
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        p_plan = _run_cli("plan", "apply", task_id, str(plan_file))
        self.assertEqual(p_plan.returncode, 0, p_plan.stderr)
        self.assertEqual(_query_subtask("T001-s1")["acceptance_tier"], "unit")
        self.assertEqual(_query_subtask("T001-s2")["acceptance_tier"], "task_acceptance")

        # (c) Real `test-plan` + `test-review --status approved` + `report --status done` on s1 (unit, L1 + local mock) -> PASS
        p_s1_tp = _run_cli(
            "test-plan",
            "T001-s1",
            "--no-review",
            "--json",
            _json.dumps(
                [
                    {
                        "id": "TC-U1",
                        "title": "单元边界与局部故障注入",
                        "scenario": "本地注入超时异常",
                        "expected": "按契约返回错误",
                        "kind": "unit",
                        "fidelity": "L1",
                        "dimension": "fault",
                        "mocks": ["LocalFaultInjector"],
                    }
                ],
                ensure_ascii=False,
            ),
        )
        self.assertEqual(p_s1_tp.returncode, 0, p_s1_tp.stderr)
        p_s1_tr = _run_cli("test-review", "T001-s1", "--status", "approved", "--keep-reviewer", "--comment", "unit L1 ok")
        self.assertEqual(p_s1_tr.returncode, 0, p_s1_tr.stderr)
        s1_res_file = e2e_root / "s1_results.json"
        s1_res_file.write_text(
            _json.dumps([{"id": "TC-U1", "status": "pass", "evidence": "unit test ok"}], ensure_ascii=False),
            encoding="utf-8",
        )
        p_s1_rep = _run_cli(
            "report",
            "T001-s1",
            "--status",
            "done",
            "--no-dispatch",
            "--summary",
            "完成 s1 单元实现",
            "--checks",
            "L1 单元测试通过（LocalFaultInjector）",
            "--test-results",
            str(s1_res_file),
        )
        self.assertEqual(p_s1_rep.returncode, 0, p_s1_rep.stderr)
        self.assertEqual(_query_subtask("T001-s1")["status"], "done")

        # (d) Real `test-plan` on s2 with LoopbackAdminStub OR L1-only -> blocked, event logged, test_cases unpolluted
        ev_before = _count_gate_events("T001-s2")
        p_d1 = _run_cli(
            "test-plan",
            "T001-s2",
            "--no-review",
            "--json",
            _json.dumps(
                [
                    {
                        "id": "TC-BAD-MOCK",
                        "title": "回环桩模拟验收",
                        "fidelity": "L2",
                        "dimension": "happy",
                        "mocks": ["LoopbackAdminStub"],
                    }
                ],
                ensure_ascii=False,
            ),
        )
        self.assertNotEqual(p_d1.returncode, 0)
        self.assertIn("FORBIDDEN_CORE_MOCK", p_d1.stderr)
        self.assertEqual(_count_gate_events("T001-s2"), ev_before + 1)
        self.assertEqual(_query_subtask("T001-s2")["test_cases"], [])

        p_d2 = _run_cli(
            "test-plan",
            "T001-s2",
            "--no-review",
            "--json",
            _json.dumps(
                [
                    {
                        "id": "TC-BAD-FID",
                        "title": "仅 L1 单测冒充收口",
                        "fidelity": "L1",
                        "dimension": "happy",
                        "mocks": [],
                    }
                ],
                ensure_ascii=False,
            ),
        )
        self.assertNotEqual(p_d2.returncode, 0)
        self.assertIn("INSUFFICIENT_FIDELITY", p_d2.stderr)
        self.assertEqual(_count_gate_events("T001-s2"), ev_before + 2)
        self.assertEqual(_query_subtask("T001-s2")["test_cases"], [])

        # (e) Real `qa-publish --verdict approved` on s2 with FakeRuntime -> blocked
        p_e = _run_cli(
            "qa-publish",
            "T001-s2",
            "--verdict",
            "approved",
            "--no-dispatch",
            "--keep-agent",
            "--json",
            _json.dumps(
                [
                    {
                        "id": "TC-QA-FAKE",
                        "title": "假运行时替代容器",
                        "fidelity": "L2",
                        "dimension": "happy",
                        "mocks": ["FakeRuntime"],
                    }
                ],
                ensure_ascii=False,
            ),
            "--summary",
            "违规 QA 计划",
        )
        self.assertNotEqual(p_e.returncode, 0)
        self.assertIn("FORBIDDEN_CORE_MOCK", p_e.stderr)
        self.assertEqual(_count_gate_events("T001-s2"), ev_before + 3)
        self.assertEqual(_query_subtask("T001-s2")["test_cases"], [])

        # (f) Real `test-review --status approved` on non-compliant cases -> blocked; `needs_revision` -> exit 0
        p_f_bad = _run_cli(
            "test-review",
            "T001-s2",
            "--status",
            "approved",
            "--keep-reviewer",
            "--add-tests",
            _json.dumps(
                [
                    {
                        "id": "TC-REV-BAD",
                        "title": "审查追加违规回环桩",
                        "fidelity": "L2",
                        "mocks": ["LoopbackAdminStub"],
                    }
                ],
                ensure_ascii=False,
            ),
            "--comment",
            "尝试放行违规用例",
        )
        self.assertNotEqual(p_f_bad.returncode, 0)
        self.assertIn("FORBIDDEN_CORE_MOCK", p_f_bad.stderr)
        self.assertNotEqual(_query_subtask("T001-s2")["test_review_status"], "approved")

        p_f_rev = _run_cli(
            "test-review",
            "T001-s2",
            "--status",
            "needs_revision",
            "--keep-reviewer",
            "--comment",
            "任务级验收禁止核心 Mock，请改为真实 CLI/SQLite 实盘",
        )
        self.assertEqual(p_f_rev.returncode, 0, p_f_rev.stderr)
        self.assertEqual(_query_subtask("T001-s2")["test_review_status"], "needs_revision")

        # (g) Real `report s2 --status done` with LoopbackSandboxStub or INCONCLUSIVE -> blocked, status never 'done'
        s2_pass_tmp = e2e_root / "s2_pass_tmp.json"
        s2_pass_tmp.write_text(
            _json.dumps(
                [
                    {
                        "id": "TC-REAL-01",
                        "title": "真实 CLI 与 SQLite 主链路",
                        "fidelity": "L2",
                        "dimension": "happy",
                        "mocks": [],
                        "status": "pass",
                        "evidence": "real cli ok",
                    }
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        p_g1 = _run_cli(
            "report",
            "T001-s2",
            "--status",
            "done",
            "--no-dispatch",
            "--summary",
            "尝试带回环桩标 done",
            "--checks",
            "最高等级: L2; Mock / 绕过项: LoopbackSandboxStub",
            "--test-results",
            str(s2_pass_tmp),
        )
        self.assertNotEqual(p_g1.returncode, 0)
        self.assertIn("FORBIDDEN_CORE_MOCK", p_g1.stderr)
        self.assertNotEqual(_query_subtask("T001-s2")["status"], "done")

        p_g2 = _run_cli(
            "report",
            "T001-s2",
            "--status",
            "done",
            "--no-dispatch",
            "--summary",
            "尝试带缺口标 done",
            "--checks",
            "INCONCLUSIVE: 缺少实盘环境",
            "--test-results",
            str(s2_pass_tmp),
        )
        self.assertNotEqual(p_g2.returncode, 0)
        self.assertIn("ENV_GAP_CANNOT_PASS", p_g2.stderr)
        self.assertNotEqual(_query_subtask("T001-s2")["status"], "done")

        # (g3 & g4) Real `report s2 --status done` with skipped or planned L2 test results -> UNPASSING_REAL_RUN_EVIDENCE
        for unpass_status in ("skipped", "planned"):
            unpass_file = e2e_root / f"s2_{unpass_status}.json"
            unpass_file.write_text(
                _json.dumps(
                    [
                        {
                            "id": "TC-REAL-01",
                            "title": "真实 CLI 与 SQLite 主链路",
                            "fidelity": "L2",
                            "dimension": "happy",
                            "mocks": [],
                            "status": unpass_status,
                            "evidence": f"not passed ({unpass_status})",
                        }
                    ],
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            p_unpass = _run_cli(
                "report",
                "T001-s2",
                "--status",
                "done",
                "--no-dispatch",
                "--summary",
                f"尝试带 {unpass_status} 用例标 done",
                "--checks",
                "最高等级: L2; 无核心 Mock; 环境缺口: 无",
                "--test-results",
                str(unpass_file),
            )
            self.assertNotEqual(p_unpass.returncode, 0, f"Expected block for status={unpass_status}")
            self.assertIn("UNPASSING_REAL_RUN_EVIDENCE", p_unpass.stderr)
            self.assertNotEqual(_query_subtask("T001-s2")["status"], "done")

        # (h) Real `report s2 --status blocked` with missing-context summary -> exit 0, SQLite status='blocked'
        p_h = _run_cli(
            "report",
            "T001-s2",
            "--status",
            "blocked",
            "--no-dispatch",
            "--summary",
            "缺失上下文：缺少实盘测试环境凭证",
        )
        self.assertEqual(p_h.returncode, 0, p_h.stderr)
        self.assertEqual(_query_subtask("T001-s2")["status"], "blocked")

        # (i) Real compliant L2 `test-plan` (zero core mock + whitelisted external_write_isolation) -> `test-review approved` -> `report done`
        compliant_plan_file = e2e_root / "s2_compliant_plan.json"
        compliant_plan_file.write_text(
            _json.dumps(
                [
                    {
                        "id": "TC-REAL-01",
                        "title": "真实 CLI + SQLite 全链路闭环",
                        "scenario": "执行真实 bin/herdr-fleet 进程读写独立 SQLite",
                        "expected": "所有状态迁移与门禁事件持久化一致",
                        "kind": "e2e",
                        "fidelity": "L2",
                        "dimension": "happy",
                        "mocks": [],
                    },
                    {
                        "id": "TC-REAL-02",
                        "title": "不可逆外部生产写白名单隔离合规验证",
                        "scenario": "真实 CLI 驱动核心链路，仅对外部生产表写入做测试表隔离",
                        "expected": "白名单隔离合规放行且核心链路零模拟",
                        "kind": "e2e",
                        "fidelity": "L2",
                        "dimension": "ux_sec",
                        "mocks": ["external_write_isolation:staging_test_table"],
                    },
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        p_i_tp = _run_cli("test-plan", "T001-s2", "--no-review", "--file", str(compliant_plan_file))
        self.assertEqual(p_i_tp.returncode, 0, p_i_tp.stderr)

        p_i_tr = _run_cli(
            "test-review",
            "T001-s2",
            "--status",
            "approved",
            "--keep-reviewer",
            "--comment",
            "零核心 Mock 且白名单外部写隔离合规",
        )
        self.assertEqual(p_i_tr.returncode, 0, p_i_tr.stderr)
        self.assertEqual(_query_subtask("T001-s2")["test_review_status"], "approved")

        s2_final_results = e2e_root / "s2_final_results.json"
        s2_final_results.write_text(
            _json.dumps(
                [
                    {
                        "id": "TC-REAL-01",
                        "status": "pass",
                        "fidelity": "L2",
                        "mocks": [],
                        "evidence": "real bin/herdr-fleet CLI + SQLite exit=0",
                    },
                    {
                        "id": "TC-REAL-02",
                        "status": "pass",
                        "fidelity": "L2",
                        "mocks": ["external_write_isolation:staging_test_table"],
                        "evidence": "real bin/herdr-fleet CLI whitelist isolation exit=0",
                    },
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        p_i_rep = _run_cli(
            "report",
            "T001-s2",
            "--status",
            "done",
            "--no-dispatch",
            "--summary",
            "完成 T045 真实 CLI + SQLite 全链路实盘收口验收",
            "--checks",
            (
                "《测试真实度声明卡》最高等级: L2（纯内部 CLI，无终端用户可见面，免 L4）；"
                "真实组件: bin/herdr-fleet + SQLite + Git + Contexts；"
                "Mock/绕过项: 无核心 Mock，external_write_isolation:staging_test_table；"
                "环境缺口: 无"
            ),
            "--test-results",
            str(s2_final_results),
        )
        self.assertEqual(p_i_rep.returncode, 0, p_i_rep.stderr)
        s2_done = _query_subtask("T001-s2")
        self.assertEqual(s2_done["status"], "done")
        tc_status_map = {t["id"]: t["status"] for t in s2_done["test_cases"]}
        self.assertEqual(tc_status_map, {"TC-REAL-01": "pass", "TC-REAL-02": "pass"})
        with FleetDB(db_path) as db:
            t_done = db.get_task(task_id)
            assert t_done is not None
            self.assertEqual(t_done["status"], "done")

    def test_t045_tcr1_non_toy_self_bootstrap_no_false_l3(self) -> None:
        import json as _json
        import os as _os

        from herdr_fleet.acceptance_gate import (
            determine_min_fidelity,
            is_task_level_acceptance_subtask,
        )

        # TC-R1: Replay real T045/T045-s5 non-toy metadata where a single-repo `herdr-fleet` task's
        # description/prompt cites multi-service policy examples (gateway-svc, backend-svc, core-server, sandbox).
        # It MUST remain L2 (internal CLI, exempt L4) and MUST NOT falsely escalate to L3 and self-lock.
        non_toy_desc = (
            "强化任务级验收实盘红线：严禁用 Mock/Stub 替代本机可运行的真实组件"
            "（如真实 core-server、真实 gateway-svc、真实 backend-svc、真实 ops CLI、RemoteSandbox 沙箱等）。"
            "本任务仅改动单仓 herdr-fleet（纯内部编排 CLI，无终端用户可见面，免 L4）。"
        )
        t_meta = {
            "id": "T045",
            "title": "强化任务级验收实盘红线：禁止用模拟替代真实全链路",
            "repo": "herdr-fleet",
            "description": non_toy_desc,
        }
        s1_meta = {
            "id": "T045-s1",
            "title": "实现任务级实盘门禁引擎",
            "repo": "herdr-fleet",
            "acceptance_tier": "unit",
            "depends_on": [],
            "subtask_kind": "task",
        }
        s5_meta = {
            "id": "T045-s5",
            "title": "任务级全链路实盘收口验收：回归单测、真实 CLI/SQLite 验证与现网纲领同步（Integrator）",
            "repo": "herdr-fleet",
            "scope_summary": "纯内部编排 CLI，无终端用户可见面，免 L4",
            "acceptance_tier": "task_acceptance",
            "depends_on": ["T045-s1"],
            "subtask_kind": "task",
            "prompt": non_toy_desc,
        }
        self.assertTrue(is_task_level_acceptance_subtask(s5_meta, task=t_meta, all_task_subtasks=[s1_meta, s5_meta]))
        self.assertEqual(
            determine_min_fidelity(s5_meta, task=t_meta, all_task_subtasks=[s1_meta, s5_meta]),
            "L2",
            "Single-repo herdr-fleet task must not falsely escalate to L3 when description cites service examples",
        )

        # Verify full real CLI chain passes with exit 0 at L2 for this non-toy single-repo metadata
        e2e_root = self.tmp_path / "t045_tcr1_cli"
        e2e_root.mkdir(parents=True, exist_ok=True)
        repo_dir = e2e_root / "fleet_repo"
        repo_dir.mkdir()
        subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "tcr1@test.local"], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "TC-R1"], check=True)
        (repo_dir / "README.md").write_text("init\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)

        cfg_dir = e2e_root / "config"
        cfg_dir.mkdir()
        ctx_dir = cfg_dir / "contexts"
        ctx_dir.mkdir()
        state_dir = e2e_root / "state"
        tmp_cfg = cfg_dir / "config.toml"
        tmp_cfg.write_text(
            f"""[fleet]
worktree_root = {_json.dumps(str(e2e_root / "worktrees"))}
contexts_dir = {_json.dumps(str(ctx_dir))}
auto_merge_integration = false
auto_dispatch_on_report = false
auto_close_done_agent = false
auto_cleanup_done_worktree = false
auto_review_test_plan = false
auto_qa_design = false

[repos.herdr-fleet]
path = {_json.dumps(str(repo_dir))}
default_base = "main"

[profiles.architect]
label = "arch-pro"
kind = "agy"
max_concurrent = 4
""",
            encoding="utf-8",
        )
        cli_script = ROOT / "bin" / "herdr-fleet"
        cli_env = dict(_os.environ)
        cli_env["HERDR_FLEET_STATE_DIR"] = str(state_dir)
        cli_env["PYTHONPATH"] = str(ROOT)

        def _run(*args: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [sys.executable, str(cli_script), "--config", str(tmp_cfg), *args],
                env=cli_env,
                capture_output=True,
                text=True,
                timeout=30,
            )

        p_sub = _run("submit", "--repo", "herdr-fleet", "--title", t_meta["title"], "--no-coordinator", non_toy_desc)
        self.assertEqual(p_sub.returncode, 0, p_sub.stderr)
        tid = _json.loads(p_sub.stdout)["id"]
        plan_path = e2e_root / "plan.json"
        plan_path.write_text(
            _json.dumps(
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "单元节点",
                            "repo": "herdr-fleet",
                            "acceptance_tier": "unit",
                            "qa_mode": "none",
                            "profile": "architect",
                        },
                        {
                            "id": "s2",
                            "title": s5_meta["title"],
                            "repo": "herdr-fleet",
                            "scope_summary": s5_meta["scope_summary"],
                            "depends_on": ["s1"],
                            "acceptance_tier": "task_acceptance",
                            "qa_mode": "none",
                            "profile": "architect",
                            "prompt": non_toy_desc,
                        },
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        self.assertEqual(_run("plan", "apply", tid, str(plan_path)).returncode, 0)
        p_tp = _run(
            "test-plan",
            f"{tid}-s2",
            "--no-review",
            "--json",
            _json.dumps(
                [
                    {
                        "id": "TC-SELF-01",
                        "title": "单仓 CLI 实盘验证",
                        "fidelity": "L2",
                        "dimension": "happy",
                        "mocks": [],
                    }
                ],
                ensure_ascii=False,
            ),
        )
        self.assertEqual(p_tp.returncode, 0, p_tp.stderr)
        p_tr = _run("test-review", f"{tid}-s2", "--status", "approved", "--keep-reviewer", "--comment", "L2 ok")
        self.assertEqual(p_tr.returncode, 0, p_tr.stderr)
        res_path = e2e_root / "results.json"
        res_path.write_text(
            _json.dumps(
                [{"id": "TC-SELF-01", "status": "pass", "fidelity": "L2", "mocks": [], "evidence": "real cli ok"}],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        p_rep = _run(
            "report",
            f"{tid}-s2",
            "--status",
            "done",
            "--no-dispatch",
            "--summary",
            "完成自举验收",
            "--checks",
            "最高等级: L2; 无核心 Mock; 环境缺口: 无",
            "--test-results",
            str(res_path),
        )
        self.assertEqual(p_rep.returncode, 0, p_rep.stderr)



    # --- T044: Test-case done gate & followup extension wakeup tests ---

    def test_t044_dangling_planned_rename_blocked_fail_closed(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import submit_test_plan

        repo_dir = self._init_temp_git_repo("t044_dangling_repo", rust=False)
        self.cfg.repos["T044_REPO"] = RepoConfig(name="T044_REPO", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Repro T035-s9 dangling planned", "T044_REPO")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s9",
                            "title": "Renamed test prefix",
                            "repo": "T044_REPO",
                            "write_scope": ["src/s9_feature.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "主路径验证", "expected": "通过", "status": "planned"},
                                {"id": "TC-02", "title": "边界条件验证", "expected": "通过", "status": "planned"},
                                {"id": "TC-03", "title": "异常恢复验证", "expected": "通过", "status": "planned"},
                            ],
                        }
                    ]
                },
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            sub = db.get_subtask(f"{t['id']}-s9")
            assert sub is not None and sub.get("worktree_path")
            wt = Path(sub["worktree_path"])
            (wt / "src" / "s9_feature.txt").write_text("s9 work\n", encoding="utf-8")

            # Worker submits renamed prefix TC-S9-01..TC-S9-08 without replaces -> dangling warning
            renamed_plan = [
                {"id": f"TC-S9-0{i}", "title": f"新用例 {i}", "expected": "通过", "kind": "unit"}
                for i in range(1, 9)
            ]
            tp_res = submit_test_plan(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=sub["id"],
                test_cases=renamed_plan,
                trigger_review=False,
            )
            self.assertEqual(tp_res["dangling_planned_ids"], ["TC-01", "TC-02", "TC-03"])
            self.assertTrue(tp_res["warning"])
            for cid in ("TC-01", "TC-02", "TC-03"):
                self.assertIn(cid, tp_res["warning"])

            # Reporting done with only renamed IDs passing MUST fail closed
            renamed_results = [
                {"id": f"TC-S9-0{i}", "status": "pass", "evidence": f"ok {i}"}
                for i in range(1, 9)
            ]
            with self.assertRaises(ValueError) as ctx:
                report_subtask(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=sub["id"],
                    status="done",
                    summary="尝试带悬空 planned 结单",
                    artifacts=["src/s9_feature.txt"],
                    test_results=renamed_results,
                    auto_dispatch=False,
                )
            err_msg = str(ctx.exception)
            for cid in ("TC-01", "TC-02", "TC-03"):
                self.assertIn(cid, err_msg)

            # Fail-closed atomicity: DB stays running and integration branch has NOT merged s9's file
            sub_after = db.get_subtask(sub["id"])
            assert sub_after is not None
            self.assertEqual(sub_after["status"], "running")
            self.assertFalse(sub_after.get("merged_commit"))
            integ_branch = sub_after.get("integration_branch") or f"fleet/{t['id'].lower()}-integration"
            ls_tree = subprocess.run(
                ["git", "-C", str(repo_dir), "ls-tree", "-r", "--name-only", integ_branch],
                capture_output=True,
                text=True,
            )
            if ls_tree.returncode == 0:
                self.assertNotIn("src/s9_feature.txt", ls_tree.stdout)

    def test_t044_reuse_id_and_replaces_convergence_allow_done(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import submit_test_plan

        repo_dir = self._init_temp_git_repo("t044_converge_repo", rust=False)
        self.cfg.repos["T044_CONV"] = RepoConfig(name="T044_CONV", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Reuse ID and replaces convergence", "T044_CONV")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Reuse original IDs",
                            "repo": "T044_CONV",
                            "write_scope": ["src/s1.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "用例 1", "expected": "ok", "status": "planned"},
                                {"id": "TC-02", "title": "用例 2", "expected": "ok", "status": "planned"},
                                {"id": "TC-03", "title": "用例 3", "expected": "ok", "status": "planned"},
                            ],
                        },
                        {
                            "id": "s2",
                            "title": "Converge via replaces in test-plan",
                            "repo": "T044_CONV",
                            "write_scope": ["src/s2.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "预设 1", "expected": "ok", "status": "planned"},
                                {"id": "TC-02", "title": "预设 2", "expected": "ok", "status": "planned"},
                                {"id": "TC-03", "title": "预设 3", "expected": "ok", "status": "planned"},
                            ],
                        },
                        {
                            "id": "s3",
                            "title": "Converge via replaces in report",
                            "repo": "T044_CONV",
                            "write_scope": ["src/s3.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "预设 A", "expected": "ok", "status": "planned"},
                                {"id": "TC-02", "title": "预设 B", "expected": "ok", "status": "planned"},
                            ],
                        },
                    ]
                },
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]

            # 1) Reuse TC-01..TC-03 all pass -> allowed done (3/3 pass)
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "s1.txt").write_text("s1\n", encoding="utf-8")
            rep1 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="done",
                summary="s1 done",
                artifacts=["src/s1.txt"],
                test_results=[
                    {"id": "TC-01", "status": "pass", "evidence": "p1"},
                    {"id": "TC-02", "status": "pass", "evidence": "p2"},
                    {"id": "TC-03", "status": "pass", "evidence": "p3"},
                ],
                auto_dispatch=False,
            )
            self.assertEqual(rep1["subtask"]["status"], "done")
            self.assertEqual(len(rep1["subtask"]["test_cases"]), 3)
            self.assertTrue(all(tc["status"] == "pass" for tc in rep1["subtask"]["test_cases"]))

            # 2) Explicit replaces in submit_test_plan converges Planner planned placeholders
            s2 = db.get_subtask(f"{t['id']}-s2")
            assert s2 is not None
            (Path(s2["worktree_path"]) / "src" / "s2.txt").write_text("s2\n", encoding="utf-8")
            tp2 = submit_test_plan(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s2["id"],
                test_cases=[
                    {"id": "TC-S2-01", "title": "合并替代 1", "expected": "ok", "replaces": ["TC-01"]},
                    {"id": "TC-S2-02", "title": "合并替代 2+3", "expected": "ok", "replaces": ["TC-02", "TC-03"]},
                ],
                trigger_review=False,
            )
            self.assertEqual(tp2["dangling_planned_ids"], [])
            self.assertEqual(tp2["warning"], "")
            self.assertEqual([tc["id"] for tc in tp2["subtask"]["test_cases"]], ["TC-S2-01", "TC-S2-02"])

            rep2 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s2["id"],
                status="done",
                summary="s2 done",
                artifacts=["src/s2.txt"],
                test_results=[
                    {"id": "TC-S2-01", "status": "pass", "evidence": "s2-01 ok"},
                    {"id": "TC-S2-02", "status": "pass", "evidence": "s2-02 ok"},
                ],
                auto_dispatch=False,
            )
            self.assertEqual(rep2["subtask"]["status"], "done")
            self.assertEqual([tc["id"] for tc in rep2["subtask"]["test_cases"]], ["TC-S2-01", "TC-S2-02"])
            self.assertTrue(all(tc["status"] == "pass" for tc in rep2["subtask"]["test_cases"]))

            # 3) Direct replaces in report_subtask test_results also converges Planner placeholders
            s3 = db.get_subtask(f"{t['id']}-s3")
            assert s3 is not None
            (Path(s3["worktree_path"]) / "src" / "s3.txt").write_text("s3\n", encoding="utf-8")
            rep3 = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s3["id"],
                status="done",
                summary="s3 done",
                artifacts=["src/s3.txt"],
                test_results=[
                    {
                        "id": "TC-S3-ALL",
                        "title": "合并验证 A+B",
                        "status": "pass",
                        "evidence": "s3 ok",
                        "replaces": ["TC-01", "TC-02"],
                    }
                ],
                auto_dispatch=False,
            )
            self.assertEqual(rep3["subtask"]["status"], "done")
            self.assertEqual([tc["id"] for tc in rep3["subtask"]["test_cases"]], ["TC-S3-ALL"])
            self.assertEqual(rep3["subtask"]["test_cases"][0]["status"], "pass")

    def test_t044_fail_and_skipped_done_gate_and_exemption(self) -> None:
        from herdr_fleet.config import RepoConfig

        repo_dir = self._init_temp_git_repo("t044_fail_skip_repo", rust=False)
        self.cfg.repos["T044_FS"] = RepoConfig(name="T044_FS", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Fail and skipped gate", "T044_FS")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Gate check",
                            "repo": "T044_FS",
                            "write_scope": ["src/gate.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "必过用例", "expected": "ok", "status": "planned"},
                                {"id": "TC-02", "title": "可豁免用例", "expected": "ok", "status": "planned"},
                            ],
                        }
                    ]
                },
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "gate.txt").write_text("gate\n", encoding="utf-8")

            # 1) fail case blocks done
            with self.assertRaises(ValueError) as fail_ctx:
                report_subtask(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=s1["id"],
                    status="done",
                    summary="attempt with fail",
                    test_results=[
                        {"id": "TC-01", "status": "pass", "evidence": "ok"},
                        {"id": "TC-02", "status": "fail", "evidence": "assertion failed"},
                    ],
                    auto_dispatch=False,
                )
            self.assertIn("TC-02", str(fail_ctx.exception))
            self.assertEqual(db.get_subtask(s1["id"])["status"], "running")  # type: ignore[index]

            # 2) skipped without evidence/review_note blocks done
            with self.assertRaises(ValueError) as skip_ctx:
                report_subtask(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=s1["id"],
                    status="done",
                    summary="attempt with bare skipped",
                    test_results=[
                        {"id": "TC-01", "status": "pass", "evidence": "ok"},
                        {"id": "TC-02", "status": "skipped", "evidence": ""},
                    ],
                    auto_dispatch=False,
                )
            self.assertIn("TC-02", str(skip_ctx.exception))
            self.assertEqual(db.get_subtask(s1["id"])["status"], "running")  # type: ignore[index]

            # 3) non-user/non-reviewer skipped WITH explicit exemption reason is allowed
            rep = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="done",
                summary="done with explicit exemption",
                artifacts=["src/gate.txt"],
                test_results=[
                    {"id": "TC-01", "status": "pass", "evidence": "ok"},
                    {"id": "TC-02", "status": "skipped", "evidence": "环境不适用：当前仓库无云端 GPU"},
                ],
                auto_dispatch=False,
            )
            self.assertEqual(rep["subtask"]["status"], "done")
            tc_map = {tc["id"]: tc for tc in rep["subtask"]["test_cases"]}
            self.assertEqual(tc_map["TC-01"]["status"], "pass")
            self.assertEqual(tc_map["TC-02"]["status"], "skipped")

    def test_t044_pinned_user_and_reviewer_cases_protected(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import correct_subtask, record_test_review, submit_test_plan

        repo_dir = self._init_temp_git_repo("t044_pinned_repo", rust=False)
        self.cfg.repos["T044_PIN"] = RepoConfig(name="T044_PIN", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Protect user and reviewer test cases", "T044_PIN")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Pinned protection",
                            "repo": "T044_PIN",
                            "write_scope": ["src/pin.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "Planner 占位", "expected": "ok", "status": "planned"}
                            ],
                        }
                    ]
                },
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "pin.txt").write_text("pin\n", encoding="utf-8")

            # Add reviewer pinned case and user pinned case with explicit review_notes
            record_test_review(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="needs_revision",
                comment="必须补齐安全负向测试",
                add_tests=[
                    {
                        "id": "TC-R1",
                        "title": "Reviewer 必测项",
                        "expected": "拒绝越权",
                        "review_note": "reviewer-locked-note",
                    }
                ],
                close_reviewer=False,
            )
            correct_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                message="追加用户固定用例",
                add_tests=[
                    {
                        "id": "TC-U1",
                        "title": "User 必测项",
                        "expected": "幂等通过",
                        "review_note": "user-locked-note",
                    }
                ],
            )

            # Worker tries to replaces TC-01, TC-R1, TC-U1 and tamper with source/review_note
            tp = submit_test_plan(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                test_cases=[
                    {
                        "id": "TC-NEW-01",
                        "title": "替代 Planner 占位并企图替代固定用例",
                        "expected": "ok",
                        "replaces": ["TC-01", "TC-R1", "TC-U1"],
                    },
                    {
                        "id": "TC-R1",
                        "title": "Reviewer 必测项",
                        "source": "worker",
                        "review_note": "tampered-by-worker",
                    },
                    {
                        "id": "TC-U1",
                        "title": "User 必测项",
                        "source": "worker",
                        "review_note": "tampered-by-worker",
                    },
                ],
                trigger_review=False,
            )
            tc_map_plan = {tc["id"]: tc for tc in tp["subtask"]["test_cases"]}
            self.assertNotIn("TC-01", tc_map_plan)  # planner placeholder converged
            self.assertIn("TC-R1", tc_map_plan)
            self.assertIn("TC-U1", tc_map_plan)
            self.assertEqual(tc_map_plan["TC-R1"]["source"], "reviewer")
            self.assertEqual(tc_map_plan["TC-R1"]["review_note"], "reviewer-locked-note")
            self.assertEqual(tc_map_plan["TC-U1"]["source"], "user")
            self.assertEqual(tc_map_plan["TC-U1"]["review_note"], "user-locked-note")

            # Worker tries to bypass pinned cases via replaces in report_subtask(done) -> blocked
            with self.assertRaises(ValueError) as rep_replace_ctx:
                report_subtask(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=s1["id"],
                    status="done",
                    summary="try replace pinned",
                    test_results=[
                        {
                            "id": "TC-NEW-01",
                            "status": "pass",
                            "evidence": "ok",
                            "replaces": ["TC-R1", "TC-U1"],
                        }
                    ],
                    auto_dispatch=False,
                )
            self.assertIn("TC-R1", str(rep_replace_ctx.exception))
            self.assertIn("TC-U1", str(rep_replace_ctx.exception))
            self.assertEqual(db.get_subtask(s1["id"])["status"], "running")  # type: ignore[index]

            # Worker tries to mark pinned cases as skipped even WITH reason -> blocked
            with self.assertRaises(ValueError) as rep_skip_ctx:
                report_subtask(
                    self.cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=s1["id"],
                    status="done",
                    summary="try skip pinned",
                    test_results=[
                        {"id": "TC-NEW-01", "status": "pass", "evidence": "ok"},
                        {"id": "TC-R1", "status": "skipped", "evidence": "想跳过 reviewer 用例"},
                        {"id": "TC-U1", "status": "skipped", "evidence": "想跳过 user 用例"},
                    ],
                    auto_dispatch=False,
                )
            self.assertIn("TC-R1", str(rep_skip_ctx.exception))
            self.assertIn("TC-U1", str(rep_skip_ctx.exception))
            self.assertEqual(db.get_subtask(s1["id"])["status"], "running")  # type: ignore[index]

            # Passing all cases including TC-R1 and TC-U1 allows done and preserves pinned metadata
            rep_ok = report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="done",
                summary="all pinned cases passed",
                artifacts=["src/pin.txt"],
                test_results=[
                    {"id": "TC-NEW-01", "status": "pass", "evidence": "new ok"},
                    {"id": "TC-R1", "status": "pass", "evidence": "r1 ok", "source": "worker", "review_note": "overwrite"},
                    {"id": "TC-U1", "status": "pass", "evidence": "u1 ok", "source": "worker", "review_note": "overwrite"},
                ],
                auto_dispatch=False,
            )
            self.assertEqual(rep_ok["subtask"]["status"], "done")
            tc_final = {tc["id"]: tc for tc in rep_ok["subtask"]["test_cases"]}
            self.assertEqual(tc_final["TC-R1"]["status"], "pass")
            self.assertEqual(tc_final["TC-R1"]["source"], "reviewer")
            self.assertEqual(tc_final["TC-R1"]["review_note"], "reviewer-locked-note")
            self.assertEqual(tc_final["TC-U1"]["status"], "pass")
            self.assertEqual(tc_final["TC-U1"]["source"], "user")
            self.assertEqual(tc_final["TC-U1"]["review_note"], "user-locked-note")

    def test_t044_cli_report_done_rejects_dangling_planned(self) -> None:
        import json as _json
        import os as _os

        repo_dir = self._init_temp_git_repo("t044_cli_repo", rust=False)
        cli_cfg_path = self.tmp_path / "t044_cli.toml"
        cli_state_dir = self.tmp_path / "t044_cli_state"
        cli_wt_root = self.tmp_path / "t044_cli_wt"
        cli_cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    f'worktree_root = "{cli_wt_root}"',
                    "auto_test_review = false",
                    "auto_qa_design = false",
                    "auto_cleanup_done_worktree = false",
                    "auto_close_done_agent = false",
                    "",
                    "[repos.T044_CLI]",
                    f'path = "{repo_dir}"',
                    'default_base = "main"',
                    "",
                    "[profiles.architect]",
                    'kind = "agy"',
                    'label = "gem"',
                    "max_concurrent = 4",
                    "",
                ]
            ),
            encoding="utf-8",
        )

        cli_cfg = load_config(config_path=cli_cfg_path, state_dir=cli_state_dir)
        cli_cfg.guard.enabled = False
        herdr = FakeHerdrClient()
        with FleetDB(cli_cfg.db_path) as db:
            t = db.create_task("CLI dangling planned L2 test", "T044_CLI")
            apply_plan(
                cli_cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "CLI report gate",
                            "repo": "T044_CLI",
                            "write_scope": ["src/cli_gate.txt"],
                            "profile": "architect",
                            "test_cases": [
                                {"id": "TC-01", "title": "CLI 预设 1", "expected": "ok", "status": "planned"},
                                {"id": "TC-02", "title": "CLI 预设 2", "expected": "ok", "status": "planned"},
                                {"id": "TC-03", "title": "CLI 预设 3", "expected": "ok", "status": "planned"},
                            ],
                        }
                    ]
                },
            )
            dispatch_ready(cli_cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None and s1.get("worktree_path")
            (Path(s1["worktree_path"]) / "src" / "cli_gate.txt").write_text("cli gate\n", encoding="utf-8")

        results_file = self.tmp_path / "t044_cli_results.json"
        results_file.write_text(
            _json.dumps(
                [
                    {"id": "TC-S9-01", "status": "pass", "evidence": "renamed pass 1"},
                    {"id": "TC-S9-02", "status": "pass", "evidence": "renamed pass 2"},
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        cli_bin = ROOT / "bin" / "herdr-fleet"
        cli_env = dict(_os.environ)
        cli_env["HERDR_FLEET_STATE_DIR"] = str(cli_state_dir)
        cli_env["PYTHONPATH"] = str(ROOT)

        proc = subprocess.run(
            [
                sys.executable,
                str(cli_bin),
                "--config",
                str(cli_cfg_path),
                "report",
                "T001-s1",
                "--status",
                "done",
                "--summary",
                "CLI attempt with dangling planned",
                "--artifacts",
                "src/cli_gate.txt",
                "--test-results",
                str(results_file),
                "--no-dispatch",
            ],
            env=cli_env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertNotEqual(proc.returncode, 0, f"expected non-zero exit, stdout={proc.stdout}")
        for cid in ("TC-01", "TC-02", "TC-03"):
            self.assertIn(cid, proc.stderr)
        self.assertIn("replaces", proc.stderr)

        with FleetDB(cli_cfg.db_path) as db:
            sub_after = db.get_subtask("T001-s1")
            assert sub_after is not None
            self.assertEqual(sub_after["status"], "running")
            self.assertFalse(sub_after.get("merged_commit"))

    def test_t044_followup_extension_auto_watch_and_all_done_wakeup(self) -> None:
        from herdr_fleet.orchestrator import _wake_ready_waiters, extend_task

        repo_dir = self._init_temp_git_repo("t044_fw_watch_repo", rust=True)
        cfg_path = self.tmp_path / "t044_fw_pool.toml"
        state_dir = self.tmp_path / "t044_fw_state"
        wt_root = self.tmp_path / "t044_fw_wt" / "fleet"
        pool_root = self.tmp_path / "t044_fw_wt" / "pool"
        cfg_path.write_text(
            "\n".join(
                [
                    "[fleet]",
                    "max_concurrent_builds = 2",
                    f'worktree_root = "{wt_root}"',
                    f'pool_root = "{pool_root}"',
                    "auto_test_review = false",
                    "auto_qa_design = false",
                    "auto_cleanup_done_worktree = false",
                    "auto_close_done_agent = false",
                    "",
                    "[repos.FW_POOL]",
                    f'path = "{repo_dir}"',
                    'default_base = "main"',
                    "pool_size = 2",
                    'pool_overflow = "wait"',
                    'pool_preserve = ["target"]',
                    "",
                    "[profiles.architect]",
                    'kind = "agy"',
                    'label = "gem"',
                    "max_concurrent = 6",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        fw_cfg = load_config(config_path=cfg_path, state_dir=state_dir)
        fw_cfg.guard.enabled = False
        herdr = FakeHerdrClient()

        with FleetDB(fw_cfg.db_path) as db:
            # 1) Complete initial core task T001
            t = db.create_task("Initial completed task", "FW_POOL")
            apply_plan(
                fw_cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Initial core work",
                            "repo": "FW_POOL",
                            "write_scope": ["src/init.rs"],
                            "profile": "architect",
                        }
                    ]
                },
            )
            dispatch_ready(fw_cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask(f"{t['id']}-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "init.rs").write_text("pub fn init() {}\n", encoding="utf-8")
            report_subtask(
                fw_cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=s1["id"],
                status="done",
                summary="s1 done",
                artifacts=["src/init.rs"],
                auto_dispatch=False,
            )
            self.assertEqual(db.get_task(t["id"])["status"], "done")  # type: ignore[index]

            # 2) Spawn active followup T001-f1 -> MUST NOT occupy any repo pool slot
            fw = spawn_followup_agent(
                fw_cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="FW_POOL",
                profile_name="architect",
                question="继续讨论并准备延展",
                focus=False,
            )
            fw_id = fw["subtask_id"]
            fw_row = db.get_subtask(fw_id)
            assert fw_row is not None
            fw_agent = fw_row["agent_name"]
            self.assertEqual(fw_row["status"], "running")
            self.assertFalse(Path(fw_row["worktree_path"]).resolve().is_relative_to(pool_root.resolve()))
            self.assertTrue(all(slot["state"] == "idle" for slot in db.list_pool_slots("FW_POOL")))

            # 3) extend_task + apply_plan(append=True) adding s9 & s10 -> auto-attached to T001-f1
            extend_task(
                fw_cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                requirement="追加 s9 和 s10 延展任务",
                async_planner=False,
            )
            apply_plan(
                fw_cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s9",
                            "title": "Extension s9",
                            "repo": "FW_POOL",
                            "write_scope": ["src/s9.rs"],
                            "profile": "architect",
                            "test_cases": [{"id": "TC-01", "title": "s9 check", "expected": "ok", "status": "planned"}],
                        },
                        {
                            "id": "s10",
                            "title": "Extension s10",
                            "repo": "FW_POOL",
                            "write_scope": ["src/s10.rs"],
                            "profile": "architect",
                            "test_cases": [{"id": "TC-01", "title": "s10 check", "expected": "ok", "status": "planned"}],
                        },
                    ]
                },
                append=True,
            )
            fw_after_ext = db.get_subtask(fw_id)
            assert fw_after_ext is not None
            self.assertEqual(fw_after_ext["waiting_on"], ["T001-s9", "T001-s10"])
            self.assertEqual(fw_after_ext["status"], "running")

            # 4) Multi-round direct apply_plan(append=True) + explicit wait_for_dependencies
            apply_plan(
                fw_cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s11",
                            "title": "Extension s11",
                            "repo": "FW_POOL",
                            "write_scope": ["src/s11.rs"],
                            "profile": "architect",
                            "test_cases": [{"id": "TC-01", "title": "s11 check", "expected": "ok", "status": "planned"}],
                        }
                    ]
                },
                append=True,
            )
            fw_after_round2 = db.get_subtask(fw_id)
            assert fw_after_round2 is not None
            self.assertEqual(fw_after_round2["waiting_on"], ["T001-s9", "T001-s10", "T001-s11"])
            self.assertEqual(fw_after_round2["status"], "running")

            fw_after_wait = wait_for_dependencies(
                fw_cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id=fw_id,
                dep_ids=["s11"],
                reason="显式确认监听",
            )
            self.assertEqual(fw_after_wait["status"], "running")
            self.assertEqual(fw_after_wait["waiting_on"], ["T001-s9", "T001-s10", "T001-s11"])

            # 5) Dispatch core wave: pool_size=2 admits 2 of the 3 core subtasks (proving followup uses 0 pool slots)
            all_ext_ids = {"T001-s9", "T001-s10", "T001-s11"}
            disp1 = dispatch_ready(fw_cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            launched1 = [x["subtask_id"] for x in disp1["launched"]]
            self.assertEqual(len(launched1), 2)
            self.assertTrue(set(launched1).issubset(all_ext_ids))
            remaining_id = next(iter(all_ext_ids - set(launched1)))
            leased_slots = [slot for slot in db.list_pool_slots("FW_POOL") if slot["state"] == "leased"]
            self.assertEqual(len(leased_slots), 2)
            self.assertNotIn(fw_id, {slot.get("leased_by") for slot in leased_slots})

            # 6) sync_with_herdr shows no followup blocked alert & task status is driven by core subtasks
            view = sync_with_herdr(fw_cfg, db, herdr)  # type: ignore[arg-type]
            self.assertFalse(any(a["subtask_id"] == fw_id for a in view.alerts))
            self.assertEqual(view.blocked, 0)
            t_view = [x for x in view.tasks if x["id"] == t["id"]][0]
            fw_view = [s for s in t_view["subtasks"] if s["id"] == fw_id][0]
            self.assertEqual(fw_view["status"], "running")
            self.assertEqual(fw_view["display_status"], "running")
            self.assertIn("监听延展子任务", fw_view["waiting_reason"])
            self.assertEqual(db.recompute_task_status(t["id"]), "running")

            def _fw_prompts() -> list[str]:
                return [txt for target, txt in herdr.prompt_calls if target == fw_agent]

            prompts_before = len(_fw_prompts())

            ext_meta = {
                "T001-s9": ("src/s9.rs", "pub fn s9() {}\n", "s9 功能完成"),
                "T001-s10": ("src/s10.rs", "pub fn s10() {}\n", "s10 功能完成"),
                "T001-s11": ("src/s11.rs", "pub fn s11() {}\n", "s11 功能完成"),
            }

            def _finish_ext(sid: str) -> None:
                rel_path, content, summary = ext_meta[sid]
                row = db.get_subtask(sid)
                assert row is not None and row.get("worktree_path")
                (Path(row["worktree_path"]) / rel_path).write_text(content, encoding="utf-8")
                report_subtask(
                    fw_cfg,
                    db,
                    herdr,  # type: ignore[arg-type]
                    subtask_id=sid,
                    status="done",
                    summary=summary,
                    artifacts=[rel_path],
                    test_results=[{"id": "TC-01", "status": "pass", "evidence": f"{sid} ok"}],
                    auto_dispatch=False,
                )

            # 7) Completing ONLY the first extension must NOT prematurely trigger all-done wakeup
            _finish_ext(launched1[0])
            self.assertEqual(len(_fw_prompts()), prompts_before)
            self.assertEqual(db.get_subtask(fw_id)["waiting_on"], ["T001-s9", "T001-s10", "T001-s11"])  # type: ignore[index]

            # Dispatch the remaining 3rd extension now that a pool slot freed, then finish 2nd (still waiting on 3rd)
            disp2 = dispatch_ready(fw_cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            self.assertEqual([x["subtask_id"] for x in disp2["launched"]], [remaining_id])
            _finish_ext(launched1[1])
            self.assertEqual(len(_fw_prompts()), prompts_before)

            # 8) Completing the final extension wakes T001-f1 ONCE and clears waiting_on / watch_notified
            _finish_ext(remaining_id)
            prompts_after = _fw_prompts()
            self.assertEqual(len(prompts_after), prompts_before + 1)
            wake_msg = prompts_after[-1]
            self.assertIn("全部完成唤醒", wake_msg)
            for token in (
                "T001-s9",
                "T001-s10",
                "T001-s11",
                "s9 功能完成",
                "s10 功能完成",
                "s11 功能完成",
                "src/s9.rs",
                "src/s10.rs",
                "src/s11.rs",
                "用例 1/1 pass",
            ):
                self.assertIn(token, wake_msg)

            fw_final = db.get_subtask(fw_id)
            assert fw_final is not None
            self.assertEqual(fw_final["status"], "running")
            self.assertEqual(fw_final["waiting_on"], [])
            self.assertEqual(fw_final["watch_notified"], {})
            # Core subtasks all done -> task status is done even while followup stays running
            self.assertEqual(db.recompute_task_status(t["id"]), "done")

            # Re-triggering _wake_ready_waiters & sync_with_herdr MUST NOT spam duplicate wakeup
            _wake_ready_waiters(fw_cfg, db, herdr)  # type: ignore[arg-type]
            sync_with_herdr(fw_cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(len(_fw_prompts()), prompts_before + 1)

    def test_t044_followup_extension_blocked_failed_alerts_dedup_and_recovery(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import _notify_followup_watchers, _wake_ready_waiters

        repo_dir = self._init_temp_git_repo("t044_fw_alert_repo", rust=False)
        self.cfg.repos["FW_ALERT"] = RepoConfig(name="FW_ALERT", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Followup alert dedup", "FW_ALERT")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Base", "repo": "FW_ALERT", "write_scope": ["src/base.txt"], "profile": "architect"}]},
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask("T001-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "base.txt").write_text("base\n", encoding="utf-8")
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s1", status="done", summary="base done", auto_dispatch=False)  # type: ignore[arg-type]

            fw = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="FW_ALERT",
                profile_name="architect",
                question="继续跟进",
                focus=False,
            )
            fw_id = fw["subtask_id"]
            fw_agent = db.get_subtask(fw_id)["agent_name"]  # type: ignore[index]

            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s9", "title": "Ext 9", "repo": "FW_ALERT", "write_scope": ["src/s9.txt"], "profile": "architect"},
                        {"id": "s10", "title": "Ext 10", "repo": "FW_ALERT", "write_scope": ["src/s10.txt"], "profile": "architect"},
                    ]
                },
                append=True,
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]

            def _fw_prompts() -> list[str]:
                return [txt for target, txt in herdr.prompt_calls if target == fw_agent]

            base_cnt = len(_fw_prompts())

            # 1) s9 reports blocked -> followup alerted immediately once
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s9",
                status="blocked",
                summary="缺失上下文：需要生产域名配置",
                auto_dispatch=False,
            )
            self.assertEqual(len(_fw_prompts()), base_cnt + 1)
            self.assertIn("T001-s9", _fw_prompts()[-1])
            self.assertIn("blocked", _fw_prompts()[-1])
            self.assertIn("需要生产域名配置", _fw_prompts()[-1])

            # Repeated sync / _notify_followup_watchers -> ZERO duplicate prompts
            sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            _notify_followup_watchers(self.cfg, db, herdr)  # type: ignore[arg-type]
            _notify_followup_watchers(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            self.assertEqual(len(_fw_prompts()), base_cnt + 1)

            # 2) s10 reports failed -> followup alerted immediately once for s10
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s10",
                status="failed",
                summary="单测编译失败",
                auto_dispatch=False,
            )
            self.assertEqual(len(_fw_prompts()), base_cnt + 2)
            self.assertIn("T001-s10", _fw_prompts()[-1])
            self.assertIn("failed", _fw_prompts()[-1])
            self.assertIn("单测编译失败", _fw_prompts()[-1])

            # Repeated sync / _notify_followup_watchers -> ZERO duplicate prompts
            sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            _notify_followup_watchers(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(len(_fw_prompts()), base_cnt + 2)

            # 3) s9 recovers running -> done, s10 recovers running -> done => final all-done wakeup
            db.update_subtask("T001-s9", status="running")
            _notify_followup_watchers(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertNotIn("T001-s9", db.get_subtask(fw_id)["watch_notified"])  # type: ignore[index]
            s9 = db.get_subtask("T001-s9")
            assert s9 is not None
            (Path(s9["worktree_path"]) / "src" / "s9.txt").write_text("s9 fixed\n", encoding="utf-8")
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s9",
                status="done",
                summary="s9 修复完成",
                artifacts=["src/s9.txt"],
                auto_dispatch=False,
            )
            # s10 is still failed, so no all-done wakeup yet
            self.assertEqual(len(_fw_prompts()), base_cnt + 2)

            db.update_subtask("T001-s10", status="running")
            s10 = db.get_subtask("T001-s10")
            assert s10 is not None
            (Path(s10["worktree_path"]) / "src" / "s10.txt").write_text("s10 fixed\n", encoding="utf-8")
            report_subtask(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s10",
                status="done",
                summary="s10 修复完成",
                artifacts=["src/s10.txt"],
                auto_dispatch=False,
            )
            self.assertEqual(len(_fw_prompts()), base_cnt + 3)
            final_msg = _fw_prompts()[-1]
            self.assertIn("全部完成唤醒", final_msg)
            self.assertIn("T001-s9", final_msg)
            self.assertIn("T001-s10", final_msg)

            fw_after = db.get_subtask(fw_id)
            assert fw_after is not None
            self.assertEqual(fw_after["waiting_on"], [])
            self.assertEqual(fw_after["watch_notified"], {})

            _wake_ready_waiters(self.cfg, db, herdr)  # type: ignore[arg-type]
            self.assertEqual(len(_fw_prompts()), base_cnt + 3)

    def test_t044_closed_followup_never_woken(self) -> None:
        from herdr_fleet.config import RepoConfig
        from herdr_fleet.orchestrator import _notify_followup_watchers, _wake_ready_waiters

        repo_dir = self._init_temp_git_repo("t044_fw_closed_repo", rust=False)
        self.cfg.repos["FW_CLOSED"] = RepoConfig(name="FW_CLOSED", path=repo_dir, default_base="main")
        self.cfg.auto_test_review = False
        self.cfg.auto_cleanup_done_worktree = False
        self.cfg.auto_close_done_agent = False

        herdr = FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Closed followup never woken", "FW_CLOSED")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s1", "title": "Base", "repo": "FW_CLOSED", "write_scope": ["src/base.txt"], "profile": "architect"}]},
            )
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s1 = db.get_subtask("T001-s1")
            assert s1 is not None
            (Path(s1["worktree_path"]) / "src" / "base.txt").write_text("base\n", encoding="utf-8")
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s1", status="done", summary="base done", auto_dispatch=False)  # type: ignore[arg-type]

            # Path 1: close_followup_agent explicitly closes f1 while watching s9
            fw1 = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="FW_CLOSED",
                profile_name="architect",
                question="followup 1",
                focus=False,
            )
            fw1_id = fw1["subtask_id"]
            fw1_agent = db.get_subtask(fw1_id)["agent_name"]  # type: ignore[index]

            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s9", "title": "Ext 9", "repo": "FW_CLOSED", "write_scope": ["src/s9.txt"], "profile": "architect"}]},
                append=True,
            )
            self.assertEqual(db.get_subtask(fw1_id)["waiting_on"], ["T001-s9"])  # type: ignore[index]

            close_followup_agent(self.cfg, db, herdr, fw1_id)  # type: ignore[arg-type]
            fw1_closed = db.get_subtask(fw1_id)
            assert fw1_closed is not None
            self.assertEqual(fw1_closed["status"], "done")
            self.assertEqual(fw1_closed["waiting_on"], [])
            self.assertEqual(fw1_closed["watch_notified"], {})

            f1_prompts_before = sum(1 for target, _ in herdr.prompt_calls if target == fw1_agent)
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s9 = db.get_subtask("T001-s9")
            assert s9 is not None
            (Path(s9["worktree_path"]) / "src" / "s9.txt").write_text("s9\n", encoding="utf-8")
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s9", status="blocked", summary="s9 blocked", auto_dispatch=False)  # type: ignore[arg-type]
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s9", status="failed", summary="s9 failed", auto_dispatch=False)  # type: ignore[arg-type]
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s9", status="done", summary="s9 done", auto_dispatch=False)  # type: ignore[arg-type]
            sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            _notify_followup_watchers(self.cfg, db, herdr)  # type: ignore[arg-type]
            _wake_ready_waiters(self.cfg, db, herdr)  # type: ignore[arg-type]
            f1_prompts_after = sum(1 for target, _ in herdr.prompt_calls if target == fw1_agent)
            self.assertEqual(f1_prompts_after, f1_prompts_before)

            # Path 2: sync_with_herdr detects user closed f2's terminal pane while waiting_on is non-empty
            fw2 = spawn_followup_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                t["id"],
                repo_name="FW_CLOSED",
                profile_name="architect",
                question="followup 2",
                focus=False,
            )
            fw2_id = fw2["subtask_id"]
            fw2_row = db.get_subtask(fw2_id)
            assert fw2_row is not None
            fw2_agent = fw2_row["agent_name"]
            fw2_pane = fw2_row["pane_id"]

            apply_plan(
                self.cfg,
                db,
                t["id"],
                {"subtasks": [{"id": "s10", "title": "Ext 10", "repo": "FW_CLOSED", "write_scope": ["src/s10.txt"], "profile": "architect"}]},
                append=True,
            )
            self.assertEqual(db.get_subtask(fw2_id)["waiting_on"], ["T001-s10"])  # type: ignore[index]

            # Simulate terminal pane closed in Herdr snapshot
            herdr._snap["panes"] = [p for p in herdr._snap.get("panes", []) if p.get("pane_id") != fw2_pane]
            herdr._snap["agents"] = [a for a in herdr._snap.get("agents", []) if a.get("pane_id") != fw2_pane]
            sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]

            fw2_closed = db.get_subtask(fw2_id)
            assert fw2_closed is not None
            self.assertEqual(fw2_closed["status"], "done")
            self.assertEqual(fw2_closed["waiting_on"], [])
            self.assertEqual(fw2_closed["watch_notified"], {})

            f2_prompts_before = sum(1 for target, _ in herdr.prompt_calls if target == fw2_agent)
            dispatch_ready(self.cfg, db, herdr, task_id=t["id"])  # type: ignore[arg-type]
            s10 = db.get_subtask("T001-s10")
            assert s10 is not None
            (Path(s10["worktree_path"]) / "src" / "s10.txt").write_text("s10\n", encoding="utf-8")
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s10", status="blocked", summary="s10 blocked", auto_dispatch=False)  # type: ignore[arg-type]
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s10", status="failed", summary="s10 failed", auto_dispatch=False)  # type: ignore[arg-type]
            report_subtask(self.cfg, db, herdr, subtask_id="T001-s10", status="done", summary="s10 done", auto_dispatch=False)  # type: ignore[arg-type]
            sync_with_herdr(self.cfg, db, herdr)  # type: ignore[arg-type]
            _notify_followup_watchers(self.cfg, db, herdr)  # type: ignore[arg-type]
            _wake_ready_waiters(self.cfg, db, herdr)  # type: ignore[arg-type]
            f2_prompts_after = sum(1 for target, _ in herdr.prompt_calls if target == fw2_agent)
            self.assertEqual(f2_prompts_after, f2_prompts_before)



    def test_resume_blocked_grants_full_permission_and_unlocks_scope(self) -> None:
        from herdr_fleet.contexts import check_scope_violations

        herdr = FakeHerdrClient(
            {
                "workspaces": [{"workspace_id": "w1", "label": "T001-scope"}],
                "panes": [
                    {"pane_id": "w1:p1", "workspace_id": "w1"},
                    {"pane_id": "w1:p2", "workspace_id": "w1"},
                    {"pane_id": "w1:p3", "workspace_id": "w1"},
                ],
                "agents": [
                    {"name": "t001-s1-gem", "pane_id": "w1:p1", "workspace_id": "w1", "agent": "agy", "agent_status": "idle"},
                    {"name": "t001-mp1-gem", "pane_id": "w1:p2", "workspace_id": "w1", "agent": "agy", "agent_status": "idle"},
                    {"name": "t001-s2-gem", "pane_id": "w1:p3", "workspace_id": "w1", "agent": "agy", "agent_status": "idle"},
                ],
            }
        )
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Scope override resume", "core-app")
            apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {"id": "s1", "title": "Runtime patch", "repo": "core-app", "write_scope": ["src/engine/"], "profile": "architect"},
                        {"id": "s2", "title": "Soft nudge target", "repo": "core-app", "write_scope": ["src/ui/"], "profile": "architect"},
                    ]
                },
            )
            db.upsert_subtask(
                "T001-mp1",
                "T001",
                "合并推送 core-app → main",
                "core-app",
                base_branch="main",
                profile="architect",
                subtask_kind="merge_push",
            )
            db.update_subtask(
                "T001-s1",
                status="blocked",
                herdr_status="idle",
                agent_name="t001-s1-gem",
                pane_id="w1:p1",
                summary="范围越界：需改 src/godot/runtime.{h,cpp}, docs/{A,B}.md；原因：同步更新共享签名",
                scope_violations=["src/godot/runtime.cpp"],
            )
            db.update_subtask(
                "T001-mp1",
                status="blocked",
                herdr_status="idle",
                agent_name="t001-mp1-gem",
                pane_id="w1:p2",
                summary="排除清单测试文件编译失败，请确认是否允许同步补齐字段后再推送",
            )
            db.update_subtask(
                "T001-s2",
                status="blocked",
                herdr_status="idle",
                agent_name="t001-s2-gem",
                pane_id="w1:p3",
                summary="[异常中断] 服务/网络异常: stream disconnected",
            )
            db.update_task("T001", status="blocked")

            # 1. One-click resume on scope-blocked worker grants full permission and unlocks write_scope
            res1 = resume_stalled_agent(self.cfg, db, herdr, subtask_id="T001-s1")  # type: ignore[arg-type]
            self.assertTrue(res1["granted_full_permission"])
            self.assertTrue(res1["scope_unlocked"])
            self.assertEqual(
                res1["authorized_paths"],
                ["src/godot/runtime.cpp", "src/godot/runtime.h", "docs/A.md", "docs/B.md"],
            )
            s1_prompt = herdr.prompt_calls[-1][1]
            self.assertIn("允许越界修改并赋予完整权限", s1_prompt)
            self.assertIn("src/godot/runtime.h", s1_prompt)
            self.assertIn("docs/A.md", s1_prompt)
            self.assertIn("write_scope` 限制已解除", s1_prompt)

            s1_after = db.get_subtask("T001-s1")
            self.assertEqual(s1_after["status"], "running")  # type: ignore[index]
            self.assertEqual(s1_after["summary"], "")  # type: ignore[index]
            self.assertEqual(s1_after["scope_violations"], [])  # type: ignore[index]
            self.assertIn("*", s1_after["write_scope"])  # type: ignore[index]
            self.assertIn("src/godot/runtime.h", s1_after["write_scope"])  # type: ignore[index]
            self.assertEqual(check_scope_violations(s1_after["write_scope"], ["any/other/file.cpp"]), [])  # type: ignore[index]
            self.assertTrue(any("一键续跑放行" in c.get("message", "") for c in s1_after["corrections"]))  # type: ignore[index]

            # 2. One-click resume on blocked merge_push grants full permission and clears stale block summary
            res_mp = resume_stalled_agent(self.cfg, db, herdr, subtask_id="T001-mp1")  # type: ignore[arg-type]
            self.assertTrue(res_mp["granted_full_permission"])
            mp_prompt = herdr.prompt_calls[-1][1]
            self.assertIn("赋予完整权限放行处理", mp_prompt)
            self.assertIn("无需再次停等确认", mp_prompt)
            self.assertEqual(db.get_subtask("T001-mp1")["summary"], "")  # type: ignore[index]

            # 3. Non-permission auto-heal resume (grant_full_permission=False) must NOT unlock write_scope
            res2 = resume_stalled_agent(
                self.cfg,
                db,
                herdr,  # type: ignore[arg-type]
                subtask_id="T001-s2",
                message="网络恢复请继续",
                grant_full_permission=False,
            )
            self.assertFalse(res2["granted_full_permission"])
            self.assertFalse(res2["scope_unlocked"])
            s2_after = db.get_subtask("T001-s2")
            self.assertEqual(s2_after["write_scope"], ["src/ui/"])  # type: ignore[index]
            self.assertEqual(s2_after["corrections"], [])  # type: ignore[index]


if __name__ == "__main__":
    unittest.main()
