"""Task-level live acceptance for the base-branch remote sync gate (T046-s2).

Each case drives a real local bare Git remote, a real clone, real ``load_config`` and
``FleetDB`` state, and the real ``orchestrator.dispatch_ready`` path. Terminal handoff is
isolated from the host Herdr session (live Herdr sessions are forbidden by the subtask
contract); Git and database behaviour remain completely real. Host ``~/.local/state/herdr-fleet``
and live Herdr terminals are never touched.
"""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet import git_ops, orchestrator
from herdr_fleet.config import RepoConfig, load_config
from herdr_fleet.db import FleetDB
from herdr_fleet.herdr_client import HerdrClient


def _git(cwd: Path, *args: str, check: bool = True) -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        raise AssertionError(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.stdout.strip()


def _init_repo(path: Path, branch: str = "main") -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", branch, str(path)], check=True, capture_output=True)
    _git(path, "config", "user.email", "acceptance@example.invalid")
    _git(path, "config", "user.name", "Acceptance")
    (path / "base.txt").write_text("base\n", encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", "init")


def _commit_file(path: Path, name: str, content: str) -> str:
    (path / name).write_text(content, encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", f"add {name}")
    return _git(path, "rev-parse", "HEAD")


class IsolatedTerminalHerdrClient(HerdrClient):
    """Real ``HerdrClient`` subclass that keeps terminal handoff off the host Herdr session.

    Mirrors ``tests/test_mounted_e2e_acceptance.py:IsolatedHerdrClient`` and adds local
    workspace/tab/agent bookkeeping so a real dispatch can proceed while the host terminal
    stays untouched. ``_run`` is guarded to fail loudly if any unisolated host call slips in.
    """

    def __init__(self, socket_path: Path) -> None:
        super().__init__(binary="herdr-isolated-acceptance", socket_path=socket_path)
        self._seq = 0
        self._snap: dict = {"agents": [], "panes": [], "workspaces": [], "tabs": []}
        self.created_panes: list[dict] = []
        self.started_agents: list[dict] = []
        self.prompt_calls: list[tuple[str, str]] = []
        self.closed_workspaces: list[str] = []
        self.closed_tabs: list[str] = []

    def _run(self, args: list[str], **kwargs):  # pragma: no cover - guard path
        raise AssertionError(f"host herdr must never be invoked: {args!r}")

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30, timeout: float = 2.0) -> str:
        return ""

    def agent_focus(self, target: str, **kwargs) -> None:
        return None

    def workspace_create(self, *, cwd: Path, label: str, env=None, focus: bool = False):
        self._seq += 1
        ws_id = f"accept-ws{self._seq}"
        tab_id = f"{ws_id}:t1"
        pane_id = f"{ws_id}:p1"
        self.created_panes.append(
            {"workspace_id": ws_id, "tab_id": tab_id, "pane_id": pane_id, "cwd": str(cwd), "label": label}
        )
        self._snap["workspaces"].append({"workspace_id": ws_id, "label": label})
        self._snap["tabs"].append({"tab_id": tab_id, "workspace_id": ws_id, "label": label})
        self._snap["panes"].append({"pane_id": pane_id, "tab_id": tab_id, "workspace_id": ws_id})
        return ws_id, tab_id, pane_id

    def tab_create(self, *, workspace_id: str, cwd: Path, label: str, env=None, focus: bool = False):
        self._seq += 1
        tab_id = f"{workspace_id}:t{self._seq}"
        pane_id = f"{workspace_id}:p{self._seq}"
        self.created_panes.append(
            {"workspace_id": workspace_id, "tab_id": tab_id, "pane_id": pane_id, "cwd": str(cwd), "label": label}
        )
        self._snap["tabs"].append({"tab_id": tab_id, "workspace_id": workspace_id, "label": label})
        self._snap["panes"].append({"pane_id": pane_id, "tab_id": tab_id, "workspace_id": workspace_id})
        return tab_id, pane_id

    def workspace_close(self, workspace_id: str) -> None:
        self.closed_workspaces.append(workspace_id)

    def tab_close(self, tab_id: str) -> None:
        self.closed_tabs.append(tab_id)

    def workspace_report_metadata(self, workspace_id: str, tokens: dict, *, source: str = "herdr-fleet") -> None:
        return None

    def pane_report_metadata(self, pane_id: str, **kwargs) -> None:
        return None

    def agent_start(self, *, name: str, kind: str, pane_id: str, agent_args=None, timeout_ms: int = 60000):
        self.started_agents.append({"name": name, "kind": kind, "pane_id": pane_id})
        ws_id = pane_id.split(":", 1)[0]
        self._snap["agents"].append(
            {"name": name, "pane_id": pane_id, "workspace_id": ws_id, "agent": kind, "agent_status": "working"}
        )
        return {"ok": True}

    def agent_prompt(self, target: str, text: str) -> dict:
        self.prompt_calls.append((target, text))
        return {"ok": True}


class BaseSyncAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.tmp_path = Path(self.tmp.name)

        self.origin = self.tmp_path / "origin.git"
        subprocess.run(
            ["git", "init", "--bare", "-b", "main", str(self.origin)],
            check=True,
            capture_output=True,
        )
        self.seed = self.tmp_path / "seed"
        _init_repo(self.seed)
        _git(self.seed, "remote", "add", "origin", str(self.origin))
        _git(self.seed, "push", "-u", "origin", "main")

        self.repo = self.tmp_path / "repo"
        subprocess.run(["git", "clone", str(self.origin), str(self.repo)], check=True, capture_output=True)
        _git(self.repo, "config", "user.email", "acceptance@example.invalid")
        _git(self.repo, "config", "user.name", "Acceptance")

        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.cfg.guard.enabled = False
        self.cfg.auto_qa_design = False
        self.cfg.max_planners = 0
        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.cfg.repos["ACCEPT"] = RepoConfig(
            name="ACCEPT",
            path=self.repo,
            default_base="main",
            pool_size=0,
        )
        self.herdr = IsolatedTerminalHerdrClient(socket_path=self.tmp_path / "no-herdr.sock")
        git_ops._BASE_SYNC_CACHE.clear()

    def tearDown(self) -> None:
        git_ops._BASE_SYNC_CACHE.clear()
        self.tmp.cleanup()

    def _push_remote_commit(self, name: str, content: str) -> str:
        sha = _commit_file(self.seed, name, content)
        _git(self.seed, "push", "origin", "main")
        return sha

    def _dispatch_one(self) -> tuple[str, str, dict]:
        with FleetDB(self.cfg.db_path) as db:
            task = db.create_task("Base sync acceptance", "ACCEPT")
            orchestrator.apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Base sync probe",
                            "repo": "ACCEPT",
                            "write_scope": ["probe.txt"],
                            "profile": "fast-exec",
                        }
                    ]
                },
            )
            result = orchestrator.dispatch_ready(
                self.cfg,
                db,
                self.herdr,
                task_id=task["id"],
                dry_run=False,
            )
        return task["id"], f"{task['id']}-s1", result

    def test_remote_new_commit_enters_worktree(self) -> None:
        remote_sha = self._push_remote_commit("remote-1.txt", "remote one\n")

        task_id, subtask_id, result = self._dispatch_one()

        self.assertEqual(result["errors"], [])
        self.assertEqual(len(result["launched"]), 1, result)
        launched = result["launched"][0]
        self.assertEqual(launched["subtask_id"], subtask_id)

        # The selected base ref must resolve to the freshly pushed remote commit.
        self.assertEqual(_git(self.repo, "rev-parse", launched["base_ref"]), remote_sha)
        # Clean main fast-forwards to the remote commit before creating the worktree.
        self.assertEqual(_git(self.repo, "rev-parse", "main"), remote_sha)

        worktree = Path(launched["worktree"])
        self.assertTrue(worktree.is_dir())
        self.assertEqual(_git(worktree, "rev-parse", "HEAD"), remote_sha)
        self.assertEqual((worktree / "remote-1.txt").read_text(encoding="utf-8"), "remote one\n")
        ancestor = subprocess.run(
            ["git", "-C", str(worktree), "merge-base", "--is-ancestor", remote_sha, "HEAD"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(ancestor.returncode, 0, ancestor.stderr)
        self.assertEqual(len(self.herdr.started_agents), 1)
        self.assertEqual(self.herdr.started_agents[0]["pane_id"], launched["pane_id"])
        self.assertTrue((self.cfg.worktree_root / task_id / "s1").is_dir())

    def test_dirty_local_main_uses_remote_ref_without_losing_changes(self) -> None:
        tracked = self.repo / "base.txt"
        tracked.write_text("dirty local\n", encoding="utf-8")
        local_main_before = _git(self.repo, "rev-parse", "main")
        remote_sha = self._push_remote_commit("remote-2.txt", "remote two\n")

        task_id, subtask_id, result = self._dispatch_one()

        self.assertEqual(result["errors"], [])
        self.assertEqual(len(result["launched"]), 1, result)
        launched = result["launched"][0]
        self.assertEqual(launched["subtask_id"], subtask_id)

        # Dirty main is not fast-forwarded; dispatch falls back to the remote-tracking ref.
        self.assertEqual(launched["base_ref"], "origin/main")
        self.assertEqual(_git(self.repo, "rev-parse", "origin/main"), remote_sha)

        worktree = Path(launched["worktree"])
        self.assertEqual(_git(worktree, "rev-parse", "HEAD"), remote_sha)
        self.assertEqual((worktree / "remote-2.txt").read_text(encoding="utf-8"), "remote two\n")
        # The dirty file must not leak into the new worktree.
        self.assertEqual((worktree / "base.txt").read_text(encoding="utf-8"), "base\n")

        # Local main HEAD and the uncommitted modification must survive untouched.
        self.assertEqual(_git(self.repo, "rev-parse", "main"), local_main_before)
        self.assertEqual(tracked.read_text(encoding="utf-8"), "dirty local\n")
        status = _git(self.repo, "status", "--porcelain", "--", "base.txt")
        self.assertTrue(status.endswith("base.txt"), status)
        self.assertIn("dirty local", _git(self.repo, "diff", "--", "base.txt"))
        self.assertTrue((self.cfg.worktree_root / task_id / "s1").is_dir())

    def test_diverged_local_and_remote_fails_without_worktree(self) -> None:
        local_sha = _commit_file(self.repo, "local-only.txt", "local\n")
        remote_sha = self._push_remote_commit("remote-3.txt", "remote three\n")
        self.assertNotEqual(local_sha, remote_sha)

        task_id, subtask_id, result = self._dispatch_one()

        self.assertEqual(result["launched"], [])
        self.assertTrue(
            any(sid == subtask_id and "diverged" in msg.lower() for sid, msg in result["errors"]),
            result["errors"],
        )
        self.assertEqual(self.herdr.created_panes, [])
        self.assertFalse((self.cfg.worktree_root / task_id / "s1").exists())
        worktree_list = _git(self.repo, "worktree", "list", "--porcelain")
        self.assertEqual(worktree_list.count("worktree "), 1, worktree_list)
        # main and local commit are untouched by the failed dispatch attempt.
        self.assertEqual(_git(self.repo, "rev-parse", "main"), local_sha)
        with FleetDB(self.cfg.db_path) as db:
            stored = db.get_subtask(subtask_id)
            self.assertIsNotNone(stored)
            self.assertEqual(stored["status"], "pending")


if __name__ == "__main__":
    unittest.main()
