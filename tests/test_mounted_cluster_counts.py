"""Tests that active mounted/standing agents count into cluster totals without touching auth pools or DAG dispatch."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.dashboard import (
    format_digest,
    format_status_table,
    format_statusline,
    view_to_json,
)
from herdr_fleet.db import FleetDB
from herdr_fleet.mounted_agents import register_mounted_agent
from herdr_fleet.orchestrator import apply_plan, select_dispatchable_subtasks, sync_with_herdr


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class FakeHerdrClient:
    """Minimal Herdr stand-in; only snapshot() drives sync_with_herdr."""

    def __init__(self, snap: dict | None = None, *, raise_on_snapshot: bool = False):
        self._snap = snap or {"agents": [], "panes": [], "workspaces": [], "tabs": []}
        self._raise = raise_on_snapshot

    def snapshot(self) -> dict:
        if self._raise:
            raise RuntimeError("Herdr disconnected")
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:  # pragma: no cover - not exercised
        pass


class MountedClusterCountTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.cfg.guard.enabled = False
        self.cfg.worktree_root = self.tmp_path / "worktrees"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # --- helpers ---

    def _seed_task_with_running_subs(
        self,
        db: FleetDB,
        count: int,
        *,
        profile: str = "fast-exec",
        repo: str = "core-app",
    ) -> str:
        task = db.create_task("Cluster Count Test", repo)
        apply_plan(
            self.cfg,
            db,
            task["id"],
            {
                "subtasks": [
                    {
                        "id": f"s{i + 1}",
                        "title": f"Sub {i + 1}",
                        "repo": repo,
                        "write_scope": [f"src/file_{i + 1}.py"],
                        "depends_on": [],
                        "profile": profile,
                    }
                    for i in range(count)
                ]
            },
        )
        for i in range(count):
            db.update_subtask(
                f"{task['id']}-s{i + 1}",
                status="running",
                agent_name=f"{task['id'].lower()}-s{i + 1}-agent",
                pane_id=f"w2:p{i + 1}",
                workspace_id="w2",
            )
        return task["id"]

    def _snapshot_for_task(self, task_id: str, count: int, *, status: str = "working") -> dict:
        return {
            "workspaces": [{"workspace_id": "w2", "label": f"{task_id}-cluster"}],
            "panes": [{"pane_id": f"w2:p{i + 1}", "workspace_id": "w2"} for i in range(count)],
            "tabs": [],
            "agents": [
                {
                    "name": f"{task_id.lower()}-s{i + 1}-agent",
                    "pane_id": f"w2:p{i + 1}",
                    "workspace_id": "w2",
                    "agent": "codex",
                    "agent_status": status,
                }
                for i in range(count)
            ],
        }

    def _register_external(
        self,
        db: FleetDB,
        agent_id: str,
        *,
        kind: str = "feishu_bot",
        status: str = "online",
        enabled: bool = True,
        now_dt: datetime | None = None,
        ttl_sec: int = 600,
        summary_text: str = "",
    ) -> None:
        register_mounted_agent(
            db,
            {
                "agent_id": agent_id,
                "name": f"{agent_id} display",
                "kind": kind,
                "status": status,
                "enabled": enabled,
                "heartbeat_ttl_sec": ttl_sec,
                "display": {"summary_text": summary_text or f"{agent_id} online"},
            },
            now_dt=now_dt or _utc_now(),
        )

    # --- TC-01 ---

    def test_tc01_cluster_counts_consistent_across_surfaces(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            task_id = self._seed_task_with_running_subs(db, 2)
            # 1 external online feishu bot (active), 1 enabled poller (active)
            self._register_external(db, "feishu-ops-bot", kind="feishu_bot", summary_text="监听飞书群指令")
            db.upsert_poller("game-sync-poller", name="游戏服同步监控", kind="game_sync", status="ok", interval_sec=60)
            # 1 paused poller + 1 TTL-expired external agent -> inactive
            db.upsert_poller("paused-poller", name="暂停巡检", kind="game_sync", enabled=False)
            self._register_external(
                db,
                "stale-bot",
                kind="watcher",
                now_dt=_utc_now() - timedelta(seconds=200),
                ttl_sec=30,
            )

            view = sync_with_herdr(self.cfg, db, FakeHerdrClient(self._snapshot_for_task(task_id, 2)))  # type: ignore[arg-type]

            self.assertEqual(view.task_agents, 2)
            self.assertEqual(view.mounted_agents, 2)
            self.assertEqual(view.standing_agents, 2)
            self.assertEqual(view.total_agents, 4)
            self.assertEqual(
                view.total_agents,
                view.working + view.idle + view.blocked + view.done + view.unknown,
            )
            # Both mounted agents are idle/online buckets.
            self.assertEqual(view.idle, 2)

            sl = format_statusline(view)
            self.assertIn("M:2", sl)
            self.assertIn("W:2 I:2", sl)

            table = format_status_table(view)
            self.assertIn("Total: 4 (Tasks: 2, Mounted: 2)", table)
            self.assertIn("Mounted: 2 active / 4 total", table)
            self.assertIn("feishu", table)

            payload = json.loads(view_to_json(view))
            summary = payload["summary"]
            self.assertEqual(summary["task_agents"], 2)
            self.assertEqual(summary["mounted_agents"], 2)
            self.assertEqual(summary["standing_agents"], 2)
            self.assertEqual(summary["total_agents"], 4)
            self.assertIn("mounted_summary", payload)
            self.assertEqual(payload["mounted_summary"]["active"], 2)
            self.assertEqual(payload["mounted_summary"]["total"], 4)

            digest = format_digest(db)
            self.assertIn("## 活跃常驻 / 挂载 Agent (2)", digest)
            self.assertIn("feishu-ops-bot", digest)

    # --- TC-02 ---

    def test_tc02_mounted_never_deducts_auth_pool_or_blocks_dispatch(self) -> None:
        self.cfg.max_active_agents = 1
        self.cfg.auth_pools["fast-api"].max_concurrent = 1
        with FleetDB(self.cfg.db_path) as db:
            for i in range(10):
                self._register_external(db, f"ext-agent-{i}", kind="feishu_bot")
            task = db.create_task("Dispatch Under Mounted Load", "core-app")
            apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Dispatchable fast-exec task",
                            "repo": "core-app",
                            "write_scope": ["src/dispatchable.py"],
                            "depends_on": [],
                            "profile": "fast-exec",
                            "qa_mode": "none",
                        }
                    ]
                },
            )

            view = sync_with_herdr(self.cfg, db, FakeHerdrClient())  # type: ignore[arg-type]
            self.assertEqual(view.total_agents, 10)
            self.assertEqual(view.mounted_agents, 10)
            self.assertEqual(view.task_agents, 0)
            self.assertEqual(view.agents, [])
            for name, pool in view.auth_pools.items():
                self.assertEqual(pool["active"], 0, f"pool {name} active leaked")
                self.assertEqual(pool["working"], 0, f"pool {name} working leaked")
                self.assertEqual(pool["blocked"], 0, f"pool {name} blocked leaked")
            # The mounted agents must never appear in the auth_pool quota accounting path.
            self.assertEqual(view.auth_pools["fast-api"]["active"], 0)

            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual([s["id"] for s in selected], [f"{task['id']}-s1"])
            self.assertEqual(held, [])

    # --- TC-03 ---

    def test_tc03_herdr_offline_and_ttl_expiry_boundary(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            self._register_external(db, "offline-bot", kind="feishu_bot", ttl_sec=60)
            view_live = sync_with_herdr(
                self.cfg, db, FakeHerdrClient(raise_on_snapshot=True)  # type: ignore[arg-type]
            )
            self.assertFalse(view_live.herdr_connected)
            self.assertEqual(view_live.total_agents, 1)
            self.assertEqual(view_live.mounted_agents, 1)
            self.assertEqual(format_statusline(view_live), "Fleet: offline | M:1")

            # Simulate clock advancing past heartbeat_ttl_sec by re-registering the heartbeat in the past.
            self._register_external(
                db,
                "offline-bot",
                kind="feishu_bot",
                ttl_sec=30,
                now_dt=_utc_now() - timedelta(seconds=120),
            )
            view_expired = sync_with_herdr(
                self.cfg, db, FakeHerdrClient(raise_on_snapshot=True)  # type: ignore[arg-type]
            )
            self.assertEqual(view_expired.total_agents, 0)
            self.assertEqual(view_expired.mounted_agents, 0)
            self.assertEqual(format_statusline(view_expired), "Fleet: offline")

    # --- TC-04 ---

    def test_tc04_view_agents_excludes_mounted_and_by_model_tagged(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            task_id = self._seed_task_with_running_subs(db, 1)
            self._register_external(db, "feishu-a", kind="feishu_bot")
            self._register_external(db, "watcher-b", kind="watcher")

            view = sync_with_herdr(self.cfg, db, FakeHerdrClient(self._snapshot_for_task(task_id, 1)))  # type: ignore[arg-type]
            self.assertEqual(len(view.agents), 1)
            self.assertEqual(view.agents[0]["role"], "worker")
            self.assertEqual(view.total_agents, 3)
            self.assertEqual(
                view.total_agents,
                view.working + view.idle + view.blocked + view.done + view.unknown,
            )
            self.assertIn("mounted:feishu_bot", view.by_model)
            self.assertIn("mounted:watcher", view.by_model)
            self.assertEqual(view.by_model["mounted:feishu_bot"]["total"], 1)
            self.assertEqual(view.mounted_agent_summary["active"], 2)
            self.assertEqual(view.mounted_agent_summary["active"], view.mounted_agents)
            for entry in view.agents:
                self.assertNotEqual(entry.get("role"), "mounted")
                self.assertNotEqual(entry.get("agent_kind"), "mounted")

    # --- TC-05 ---

    def test_tc05_zero_mounted_backward_compatible(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            task_id = self._seed_task_with_running_subs(db, 2)
            view = sync_with_herdr(self.cfg, db, FakeHerdrClient(self._snapshot_for_task(task_id, 2)))  # type: ignore[arg-type]
            self.assertEqual(view.mounted_agents, 0)
            self.assertEqual(view.total_agents, 2)
            self.assertEqual(view.task_agents, 2)

            sl = format_statusline(view)
            self.assertEqual(sl, f"W:2 I:0/{view.max_active_agents} | {task_id}:2a")
            self.assertNotIn("(M:", sl)

            table = format_status_table(view)
            self.assertIn("Total: 2 (Tasks: 2, Mounted: 0)", table)
            self.assertNotIn("Mounted: 0 active", table)
            self.assertNotIn("\nMounted:", table)

            payload = json.loads(view_to_json(view))
            self.assertNotIn("mounted_summary", payload)
            for key in (
                "total_agents",
                "working",
                "idle",
                "blocked",
                "done",
                "unknown",
                "max_active_agents",
                "task_agents",
                "mounted_agents",
                "standing_agents",
            ):
                self.assertIn(key, payload["summary"])

    # --- TC-06 ---

    def test_tc06_inactive_mounted_only_in_summary_total(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            self._register_external(db, "live-bot", kind="feishu_bot")
            self._register_external(db, "paused-bot", kind="feishu_bot", enabled=False)
            self._register_external(db, "offline-bot", kind="watcher", status="offline")

            view = sync_with_herdr(self.cfg, db, FakeHerdrClient())  # type: ignore[arg-type]
            self.assertEqual(view.mounted_agents, 1)
            self.assertEqual(view.total_agents, 1)
            self.assertEqual(view.mounted_agent_summary["total"], 3)
            self.assertEqual(view.mounted_agent_summary["active"], 1)

            table = format_status_table(view, mounted_summary=view.mounted_agent_summary)
            self.assertIn("Mounted: 1 active / 3 total", table)

    # --- TC-07 ---

    def test_tc07_digest_mounted_section(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            self._register_external(db, "digest-bot", kind="feishu_bot", summary_text="值守中")
            fleet_digest = format_digest(db)
            self.assertNotEqual(fleet_digest, "暂无任务记录。")
            self.assertIn("## 活跃常驻 / 挂载 Agent (1)", fleet_digest)
            self.assertIn("digest-bot", fleet_digest)

            task = db.create_task("Scoped Digest", "core-app")
            scoped = format_digest(db, task["id"])
            self.assertIn(f"[{task['id']}]", scoped)
            self.assertNotIn("活跃常驻 / 挂载 Agent", scoped)


if __name__ == "__main__":
    unittest.main()
