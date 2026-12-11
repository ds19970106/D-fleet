"""Base-branch remote sync gate: unit and local integration coverage."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import RepoConfig, load_config
from herdr_fleet.db import FleetDB
from herdr_fleet import git_ops, orchestrator
from herdr_fleet.git_ops import GitOpsError, create_worktree, sync_base_branch
from herdr_fleet.mounted_agents import register_mounted_agent


def _git(cwd: Path, *args: str, check: bool = True) -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        raise AssertionError(f"git {' '.join(args)} failed: {proc.stderr}")
    return proc.stdout.strip()


def _init_repo(path: Path, branch: str = "main") -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", branch, str(path)], check=True, capture_output=True)
    _git(path, "config", "user.email", "test@local")
    _git(path, "config", "user.name", "Test")
    (path / "base.txt").write_text("base\n", encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", "init")


def _commit(path: Path, name: str, content: str) -> str:
    (path / name).write_text(content, encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", f"add {name}")
    return _git(path, "rev-parse", "HEAD")


class FakeHerdrClient:
    def __init__(self) -> None:
        self._snap: dict = {"agents": [], "panes": [], "workspaces": [], "tabs": []}
        self._seq = 10
        self.created_panes: list[dict] = []
        self.started_agents: list[dict] = []
        self.prompt_calls: list[tuple[str, str]] = []
        self.closed_workspaces: list[str] = []
        self.closed_tabs: list[str] = []

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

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

    def pane_report_metadata(self, pane_id: str, **kwargs) -> None:
        pass

    def workspace_report_metadata(self, ws_id: str, tokens: dict, source: str = "herdr-fleet") -> None:
        pass

    def workspace_close(self, ws_id: str) -> None:
        self.closed_workspaces.append(ws_id)

    def tab_close(self, tab_id: str) -> None:
        self.closed_tabs.append(tab_id)

    def agent_prompt(self, target: str, text: str) -> dict:
        self.prompt_calls.append((target, text))
        return {"ok": True}

    def agent_focus(self, target: str) -> None:
        pass


class BaseSyncFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.origin = self.tmp_path / "origin.git"
        subprocess.run(["git", "init", "--bare", "-b", "main", str(self.origin)], check=True, capture_output=True)
        self.seed = self.tmp_path / "seed"
        _init_repo(self.seed)
        _git(self.seed, "remote", "add", "origin", str(self.origin))
        _git(self.seed, "push", "-u", "origin", "main")
        self.repo = self.tmp_path / "repo"
        subprocess.run(["git", "clone", str(self.origin), str(self.repo)], check=True, capture_output=True)
        _git(self.repo, "config", "user.email", "test@local")
        _git(self.repo, "config", "user.name", "Test")
        # Isolate the 60s module cache between tests.
        git_ops._BASE_SYNC_CACHE.clear()

    def tearDown(self) -> None:
        git_ops._BASE_SYNC_CACHE.clear()
        self.tmp.cleanup()

    def advance_remote(self, count: int = 1) -> list[str]:
        shas: list[str] = []
        for i in range(count):
            shas.append(_commit(self.seed, f"remote-{i}.txt", f"{i}\n"))
        _git(self.seed, "push", "origin", "main")
        return shas


class TC01CleanFastForward(BaseSyncFixture):
    def test_clean_main_with_untracked_fast_forwards(self) -> None:
        shas = self.advance_remote(2)
        untracked = self.repo / "scratch.log"
        untracked.write_text("keep me\n", encoding="utf-8")
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "fast_forwarded")
        self.assertEqual(res["base_ref"], "main")
        self.assertEqual(res["behind"], 2)
        self.assertEqual(_git(self.repo, "rev-parse", "main"), shas[-1])
        self.assertEqual(untracked.read_text(encoding="utf-8"), "keep me\n")

    def test_main_not_checked_out_updates_ref_keeps_dev_head(self) -> None:
        _git(self.repo, "checkout", "-b", "dev")
        shas = self.advance_remote(2)
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "fast_forwarded")
        self.assertEqual(res["base_ref"], "main")
        self.assertEqual(_git(self.repo, "rev-parse", "main"), shas[-1])
        self.assertEqual(_git(self.repo, "branch", "--show-current"), "dev")

    def test_up_to_date_then_ahead_statuses(self) -> None:
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "up_to_date")
        self.assertEqual(res["behind"], 0)
        _commit(self.repo, "local-ahead.txt", "ahead\n")
        res = sync_base_branch(self.repo, "main", force=True)
        self.assertEqual(res["status"], "ahead")
        self.assertGreaterEqual(res["ahead"], 1)
        self.assertEqual(res["base_ref"], "main")


class TC02DirtyAndOtherWorktree(BaseSyncFixture):
    def test_dirty_main_falls_back_to_remote_ref(self) -> None:
        shas = self.advance_remote(1)
        tracked = self.repo / "base.txt"
        tracked.write_text("dirty local\n", encoding="utf-8")
        local_before = _git(self.repo, "rev-parse", "main")
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "remote_ahead_used")
        self.assertEqual(res["base_ref"], "origin/main")
        self.assertEqual(_git(self.repo, "rev-parse", "main"), local_before)
        self.assertEqual(tracked.read_text(encoding="utf-8"), "dirty local\n")
        wt = create_worktree(
            repo_path=self.repo,
            worktree_path=self.tmp_path / "wt-dirty",
            branch="fleet/t-dirty",
            base_ref=res["base_ref"],
        )
        self.assertEqual(_git(wt, "rev-parse", "HEAD"), shas[-1])

    def test_main_checked_out_in_other_worktree_falls_back(self) -> None:
        shas = self.advance_remote(1)
        _git(self.repo, "checkout", "-b", "dev")
        other = self.tmp_path / "other-wt"
        subprocess.run(
            ["git", "-C", str(self.repo), "worktree", "add", str(other), "main"],
            check=True,
            capture_output=True,
        )
        local_before = _git(self.repo, "rev-parse", "main")
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "remote_ahead_used")
        self.assertEqual(res["base_ref"], "origin/main")
        self.assertEqual(_git(self.repo, "rev-parse", "main"), local_before)
        self.assertEqual(_git(other, "rev-parse", "HEAD"), local_before)
        wt = create_worktree(
            repo_path=self.repo,
            worktree_path=self.tmp_path / "wt-other",
            branch="fleet/t-other",
            base_ref=res["base_ref"],
        )
        self.assertEqual(_git(wt, "rev-parse", "HEAD"), shas[-1])


class TC03DivergedAndFetchFailure(BaseSyncFixture):
    def test_diverged_raises_without_moving_head(self) -> None:
        local_sha = _commit(self.repo, "local.txt", "local\n")
        self.advance_remote(1)
        head_before = _git(self.repo, "rev-parse", "HEAD")
        with self.assertRaises(GitOpsError) as ctx:
            sync_base_branch(self.repo, "main", force=True)
        message = str(ctx.exception).lower()
        self.assertIn("diverged", message)
        self.assertIn("rebase/merge", message)
        self.assertEqual(_git(self.repo, "rev-parse", "HEAD"), head_before)
        self.assertEqual(_git(self.repo, "rev-parse", "main"), local_sha)

    def test_fetch_failure_is_not_cached_and_retry_succeeds(self) -> None:
        self.advance_remote(1)
        with self.assertRaises(GitOpsError):
            sync_base_branch(self.repo, "main", remote="missing-remote", fetch_timeout=2.0)
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "fast_forwarded")

    def test_fetch_timeout_is_non_interactive_and_uncached(self) -> None:
        self.advance_remote(1)
        real_run = subprocess.run

        def timeout_run(cmd, *args, **kwargs):
            if isinstance(cmd, list) and "fetch" in cmd:
                captured_env = kwargs.get("env") or {}
                self.assertEqual(captured_env.get("GIT_TERMINAL_PROMPT"), "0")
                raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout", 1))
            return real_run(cmd, *args, **kwargs)

        with mock.patch("herdr_fleet.git_ops.subprocess.run", side_effect=timeout_run):
            with self.assertRaises(GitOpsError):
                sync_base_branch(self.repo, "main", fetch_timeout=0.01)
        res = sync_base_branch(self.repo, "main")
        self.assertEqual(res["status"], "fast_forwarded")


class TC04BoundariesAndCache(BaseSyncFixture):
    def test_no_remote(self) -> None:
        bare = self.tmp_path / "no-remote"
        _init_repo(bare)
        res = sync_base_branch(bare, "main")
        self.assertEqual(res["status"], "no_remote")
        self.assertEqual(res["base_ref"], "main")

    def test_missing_remote_branch(self) -> None:
        res = sync_base_branch(self.repo, "release-1.0")
        self.assertEqual(res["status"], "no_remote_ref")
        self.assertEqual(res["base_ref"], "release-1.0")

    def test_remote_only_branch(self) -> None:
        _git(self.seed, "checkout", "-b", "feature")
        _commit(self.seed, "feat.txt", "feat\n")
        _git(self.seed, "push", "origin", "feature")
        res = sync_base_branch(self.repo, "feature")
        self.assertEqual(res["status"], "remote_only")
        self.assertEqual(res["base_ref"], "origin/feature")

    def test_first_remote_named_upstream(self) -> None:
        upstream_only = self.tmp_path / "upstream-clone"
        subprocess.run(
            ["git", "clone", "--origin", "upstream", str(self.origin), str(upstream_only)],
            check=True,
            capture_output=True,
        )
        res = sync_base_branch(upstream_only, "main")
        self.assertEqual(res["remote"], "upstream")
        self.assertIn(res["status"], ("up_to_date", "ahead"))

    def test_twenty_calls_one_fetch_and_force_bypasses_cache(self) -> None:
        real_run = subprocess.run
        fetch_calls = {"n": 0}

        def counting_run(cmd, *args, **kwargs):
            if isinstance(cmd, list) and "fetch" in cmd:
                fetch_calls["n"] += 1
            return real_run(cmd, *args, **kwargs)

        with mock.patch("herdr_fleet.git_ops.subprocess.run", side_effect=counting_run):
            for _ in range(20):
                res = sync_base_branch(self.repo, "main")
                self.assertEqual(res["status"], "up_to_date")
            self.assertEqual(fetch_calls["n"], 1)
            shas = self.advance_remote(1)
            stale = sync_base_branch(self.repo, "main")
            self.assertEqual(stale["status"], "up_to_date")
            fresh = sync_base_branch(self.repo, "main", force=True)
            self.assertEqual(fresh["status"], "fast_forwarded")
            self.assertEqual(fresh["behind"], 1)
            self.assertEqual(_git(self.repo, "rev-parse", "main"), shas[-1])
            self.assertEqual(fetch_calls["n"], 2)


class IntegrationFixture(BaseSyncFixture):
    def setUp(self) -> None:
        super().setUp()
        self.state = self.tmp_path / "state"
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.state,
        )
        self.cfg.guard.enabled = False
        self.cfg.auto_qa_design = False
        self.cfg.auto_merge_integration = True
        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.cfg.repos["SYNCED"] = RepoConfig(name="SYNCED", path=self.repo, default_base="main")
        self.herdr = FakeHerdrClient()

    def _task_with_subtasks(self, db: FleetDB, n: int = 2) -> dict:
        task = db.create_task("Base sync dispatch", "SYNCED")
        plan = {
            "subtasks": [
                {
                    "id": f"s{i + 1}",
                    "title": f"Module {i + 1}",
                    "repo": "SYNCED",
                    "write_scope": [f"src/{i}.py"],
                    "profile": "fast-exec",
                }
                for i in range(n)
            ]
        }
        orchestrator.apply_plan(self.cfg, db, task["id"], plan)
        return task


class TC05DispatchIntegration(IntegrationFixture):
    def test_dispatch_dedupes_sync_and_uses_remote_sha(self) -> None:
        shas = self.advance_remote(1)
        # Dirty main forces remote-ref fallback while remaining usable for dispatch.
        (self.repo / "base.txt").write_text("dirty\n", encoding="utf-8")
        real_sync = orchestrator.sync_base_branch
        calls: list[tuple] = []

        def counting_sync(*args, **kwargs):
            calls.append((args, kwargs))
            return real_sync(*args, **kwargs)

        with FleetDB(self.cfg.db_path) as db:
            task = self._task_with_subtasks(db)
            with mock.patch("herdr_fleet.orchestrator.sync_base_branch", side_effect=counting_sync):
                res = orchestrator.dispatch_ready(
                    self.cfg, db, self.herdr, task_id=task["id"], dry_run=False
                )
            self.assertEqual(res["errors"], [])
            self.assertEqual(len(res["launched"]), 2)
            self.assertEqual(len(calls), 1, "same (repo, base) should sync once per dispatch")
            events = [e for e in db.recent_events(limit=100, task_id=task["id"]) if e["kind"] == "base_branch_synced"]
            self.assertEqual(len(events), 1)
            integ = f"fleet/{task['id'].lower()}-integration"
            self.assertEqual(_git(self.repo, "rev-parse", integ), shas[-1])
            for item in res["launched"]:
                self.assertTrue(item["base_ref"].endswith("/main") or item["base_ref"] == "main")
                self.assertEqual(_git(Path(item["worktree"]), "rev-parse", "HEAD"), shas[-1])

    def test_followup_without_integration_uses_remote_sha(self) -> None:
        shas = self.advance_remote(1)
        (self.repo / "base.txt").write_text("dirty\n", encoding="utf-8")
        with FleetDB(self.cfg.db_path) as db:
            task = self._task_with_subtasks(db, n=1)
            res = orchestrator.spawn_followup_agent(
                self.cfg, db, self.herdr, task["id"], repo_name="SYNCED"
            )
            self.assertEqual(_git(Path(res["worktree"]), "rev-parse", "HEAD"), shas[-1])

    def test_followup_with_integration_uses_integration_branch(self) -> None:
        shas = self.advance_remote(1)
        with FleetDB(self.cfg.db_path) as db:
            task = self._task_with_subtasks(db, n=1)
            sync_base_branch(self.repo, "main")
            integ = git_ops.ensure_integration_branch(self.repo, f"fleet/{task['id'].lower()}-integration", "main")
            res = orchestrator.spawn_followup_agent(
                self.cfg, db, self.herdr, task["id"], repo_name="SYNCED"
            )
            self.assertEqual(_git(Path(res["worktree"]), "rev-parse", "HEAD"), _git(self.repo, "rev-parse", integ))
            self.assertEqual(_git(self.repo, "rev-parse", integ), shas[-1])

    def test_mounted_repair_uses_remote_sha(self) -> None:
        shas = self.advance_remote(1)
        (self.repo / "base.txt").write_text("dirty\n", encoding="utf-8")
        with FleetDB(self.cfg.db_path) as db:
            register_mounted_agent(
                db,
                {
                    "agent_id": "poller-test",
                    "kind": "poller",
                    "source": "external",
                    "name": "Test Poller",
                    "status": "error",
                    "last_error": "boom",
                },
            )
            res = orchestrator.dispatch_mounted_repair_task(
                self.cfg, db, self.herdr, agent_id="poller-test", repo="SYNCED"
            )
            sub = db.get_subtask(res["subtask_id"])
            assert sub is not None
            self.assertEqual(_git(Path(sub["worktree_path"]), "rev-parse", "HEAD"), shas[-1])

    def test_merge_push_staging_uses_remote_sha(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            task = self._task_with_subtasks(db, n=1)
            sub = db.get_subtask(f"{task['id']}-s1")
            assert sub is not None
            # Materialise the subtask branch so inspect_task_repo_changes sees a source branch.
            src_branch = f"fleet/{task['id'].lower()}-s1"
            wt = create_worktree(
                repo_path=self.repo,
                worktree_path=self.tmp_path / "src-wt",
                branch=src_branch,
                base_ref="main",
            )
            _commit(wt, "feature.txt", "feature\n")
            db.update_subtask(sub["id"], status="done", branch=src_branch, worktree_path=str(wt))
            db.recompute_task_status(task["id"])
            shas = self.advance_remote(1)
            (self.repo / "base.txt").write_text("dirty\n", encoding="utf-8")
            res = orchestrator.spawn_merge_push_agent(
                self.cfg, db, self.herdr, task["id"], repo_name="SYNCED"
            )
            self.assertEqual(len(res["launched"]), 1)
            staging = Path(res["launched"][0]["worktree"])
            self.assertEqual(_git(staging, "rev-parse", "HEAD"), shas[-1])


class TC06FailureIsolationAndCreateWorktreeBoundary(IntegrationFixture):
    def test_dispatch_failure_leaves_no_workspace_or_worktree(self) -> None:
        self.cfg.repos["DIVERGED"] = RepoConfig(
            name="DIVERGED",
            path=self.tmp_path / "diverged-repo",
            default_base="main",
            pool_size=1,
        )
        diverged = self.tmp_path / "diverged-repo"
        subprocess.run(["git", "clone", str(self.origin), str(diverged)], check=True, capture_output=True)
        _git(diverged, "config", "user.email", "test@local")
        _git(diverged, "config", "user.name", "Test")
        _commit(diverged, "local-only.txt", "local\n")
        self.advance_remote(1)

        with FleetDB(self.cfg.db_path) as db:
            task_a = db.create_task("Diverged repo", "DIVERGED")
            task_b = db.create_task("Healthy repo", "SYNCED")
            orchestrator.apply_plan(
                self.cfg,
                db,
                task_a["id"],
                {"subtasks": [{"id": "s1", "title": "A", "repo": "DIVERGED", "write_scope": ["a.py"], "profile": "fast-exec"}]},
            )
            orchestrator.apply_plan(
                self.cfg,
                db,
                task_b["id"],
                {"subtasks": [{"id": "s1", "title": "B", "repo": "SYNCED", "write_scope": ["b.py"], "profile": "fast-exec"}]},
            )
            herdr = FakeHerdrClient()
            res = orchestrator.dispatch_ready(self.cfg, db, herdr, dry_run=False)
            self.assertEqual(len(res["errors"]), 1)
            self.assertEqual(res["errors"][0][0], f"{task_a['id']}-s1")
            self.assertIn("diverged", res["errors"][0][1].lower())
            self.assertEqual(db.get_subtask(f"{task_a['id']}-s1")["status"], "pending")
            self.assertFalse(any(task_a["id"] in p["cwd"] for p in herdr.created_panes))
            self.assertFalse((self.cfg.worktree_root / task_a["id"] / "s1").exists())
            slots = db.list_pool_slots("DIVERGED")
            self.assertTrue(slots)
            self.assertTrue(all(s["state"] == "idle" and not s["subtask_id"] and not s["task_id"] for s in slots))
            self.assertEqual(db.get_subtask(f"{task_b['id']}-s1")["status"], "running")

    def test_create_worktree_never_fetches(self) -> None:
        shas = self.advance_remote(1)
        local_sha = _git(self.repo, "rev-parse", "main")
        self.assertNotEqual(local_sha, shas[-1])
        real_run = subprocess.run
        fetch_calls = {"n": 0}

        def counting_run(cmd, *args, **kwargs):
            if isinstance(cmd, list) and "fetch" in cmd:
                fetch_calls["n"] += 1
            return real_run(cmd, *args, **kwargs)

        with mock.patch("herdr_fleet.git_ops.subprocess.run", side_effect=counting_run):
            wt = create_worktree(
                repo_path=self.repo,
                worktree_path=self.tmp_path / "no-fetch",
                branch="fleet/t-no-fetch",
                base_ref="main",
            )
        self.assertEqual(fetch_calls["n"], 0)
        self.assertEqual(_git(wt, "rev-parse", "HEAD"), local_sha)


if __name__ == "__main__":
    unittest.main()
