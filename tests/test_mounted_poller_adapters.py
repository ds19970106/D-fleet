"""L1 unit tests for the builtin poller display adapters (T047-s2)."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.db import FleetDB
from herdr_fleet.mounted_agents import (
    MAX_ITEMS_PER_REPORT,
    build_mounted_agent_detail_payload,
    build_mounted_agents_payload,
    list_registered_mounted_display_adapters,
)
from herdr_fleet.poller_registry import (
    FEISHU_BUGLIST_WATCHER_ID,
    FEISHU_BUGLIST_WATCHER_KIND,
    GAME_SERVER_SYNC_MONITOR_ID,
    GAME_SERVER_SYNC_MONITOR_KIND,
    build_poller_detail_payload,
    build_pollers_api_payload,
    ensure_builtin_pollers_registered,
    get_poller_presets,
    upsert_poller_from_payload,
)
from herdr_fleet.pollers import get_poller_handler

SYNC_ID = GAME_SERVER_SYNC_MONITOR_ID
BUGLIST_ID = FEISHU_BUGLIST_WATCHER_ID

FULL_ANCHOR = {
    "game_id": "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
    "replica_id": "6355f06a-07bc-47c9-96d7-e8e8a4350e70",
    "container_id": "daytona-sbx-01",
    "storage_revision": 7,
    "dsl_hash": "a" * 64,
    "active_content_id": "b" * 64,
    "server_image": "registry.example.com/ange/ange-server@sha256:" + "c" * 64,
    "replica_state": "exited",
    "uptime_secs": 128,
    "connected_players": 2,
    "exit_code": 139,
    "line_index": 42,
    "context_before": ["tick=40 ownership handshake started", "tick=41 retrying transfer"],
    "context_after": ["tick=43 replicas draining", "tick=44 container stopped"],
}


class _PollerAdapterTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = FleetDB(Path(self.tmp.name) / "fleet.db")

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def _create_poller(
        self,
        poller_id: str,
        kind: str,
        *,
        config: dict | None = None,
        cursor: dict | None = None,
        status: str = "ok",
        last_summary: str = "",
        last_error: str = "",
    ) -> None:
        self.db.upsert_poller(
            poller_id,
            name=poller_id,
            kind=kind,
            status=status,
            config=config or {},
            cursor=cursor or {},
        )
        if last_summary or last_error:
            self.db.update_poller_runtime(poller_id, last_summary=last_summary, last_error=last_error)

    def _add_finding(self, poller_id: str, fingerprint: str, **kwargs) -> dict:
        return self.db.upsert_poller_finding(poller_id, fingerprint, **kwargs)

    def _sync_agent(self, poller_id: str = SYNC_ID) -> dict:
        agents, _ = build_mounted_agents_payload(self.db)
        return next(a for a in agents if a["agent_id"] == poller_id)


class SyncMonitorAdapterTests(_PollerAdapterTestBase):
    def test_tc01_standard_display_metrics_anchor_and_linked_task(self) -> None:
        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={"hmh_env": "test", "source": "realm_errors"},
            cursor={"last_seq": 11},
            last_summary="source=realm_errors scanned=3 created=1",
        )
        self._add_finding(
            SYNC_ID,
            "fp-net-sync-004",
            source_key="evt-1",
            error_code="NET-SYNC-004",
            game_id=FULL_ANCHOR["game_id"],
            replica_id=FULL_ANCHOR["replica_id"],
            title="[NET-SYNC-004] replica crashed",
            summary="replica crashed during sync handshake",
            anchor=FULL_ANCHOR,
            bug_record_id="rec-001",
            bug_status="待修复",
            fleet_task_id="T001",
            state="bug_created",
        )

        agent = self._sync_agent()
        display = agent["display"]
        self.assertEqual(display["summary_text"], "source=realm_errors scanned=3 created=1")
        self.assertEqual(
            [(m["key"], m["label"], m["value"], m["tone"]) for m in display["metrics"]],
            [
                ("cursor_seq", "游标 seq", 11, "info"),
                ("findings", "发现异常", 1, "warn"),
                ("bugs_created", "已建 Bug", 1, "error"),
                ("fixed", "已修复", 0, "neutral"),
            ],
        )
        self.assertEqual(
            [b["label"] for b in display["badges"]], ["env:test", "source:realm_errors"]
        )
        self.assertEqual(display["action_hint"], "")

        item = display["recent_items"][0]
        self.assertTrue(item["id"].startswith("finding-"))
        self.assertEqual(item["title"], "[NET-SYNC-004] replica crashed")
        self.assertEqual(item["level"], "fatal")
        self.assertEqual(item["status"], "待修复")
        self.assertEqual(item["linked_task_id"], "T001")
        self.assertEqual(
            item["tags"],
            ["NET-SYNC-004", FULL_ANCHOR["game_id"][:12], FULL_ANCHOR["replica_id"][:12], "待修复"],
        )

        detail = build_mounted_agent_detail_payload(self.db, SYNC_ID)
        assert detail is not None
        detail_item = detail["recent_items"][0]
        self.assertEqual(detail_item["linked_task_id"], "T001")
        payload = detail_item["detail"]
        for key in (
            "game_id",
            "replica_id",
            "container_id",
            "storage_revision",
            "dsl_hash",
            "active_content_id",
            "server_image",
            "replica_state",
            "uptime_secs",
            "connected_players",
            "exit_code",
            "line_index",
        ):
            self.assertIn(key, payload)
        self.assertEqual(payload["storage_revision"], 7)
        self.assertEqual(payload["exit_code"], 139)
        self.assertEqual(payload["line_index"], 42)
        self.assertEqual(payload["occurrence_count"], 1)
        self.assertEqual(payload["bug_record_id"], "rec-001")
        self.assertEqual(payload["state"], "bug_created")
        self.assertEqual(payload["context_before"], FULL_ANCHOR["context_before"])
        self.assertEqual(payload["context_after"], FULL_ANCHOR["context_after"])
        self.assertEqual(payload["error_line"], "replica crashed during sync handshake")

    def test_tc02_auth_required_redacts_error_and_sets_action_hint(self) -> None:
        raw_bearer = "Bearer abcdefSECRET123456"
        raw_cookie = "Cookie: session=supersecretcookievalue"
        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={"hmh_env": "test", "source": "realm_errors"},
            cursor={"last_seq": 3},
            status="auth_required",
            last_error=f"hmh auth failed {raw_bearer} {raw_cookie}",
        )
        agent = self._sync_agent()
        display = agent["display"]
        self.assertEqual(agent["status"], "auth_required")
        self.assertTrue(agent["is_active"])
        self.assertIn("[REDACTED]", display["summary_text"])
        self.assertNotIn("abcdefSECRET123456", display["summary_text"])
        self.assertNotIn("supersecretcookievalue", display["summary_text"])
        self.assertEqual(
            display["action_hint"],
            "登录凭证已过期，请在终端执行 hmh --env test auth login 后点击立即巡检恢复",
        )

    def test_tc05_levels_defaults_and_error_summary_boundaries(self) -> None:
        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={},
            cursor={},
            status="error",
        )
        self._add_finding(
            SYNC_ID,
            "fp-fixed",
            error_code="NET-SYNC-004",
            title="[NET-SYNC-004] recovered",
            summary="recovered",
            bug_status="已修复",
            state="fixed",
        )
        self._add_finding(
            SYNC_ID,
            "fp-plain",
            title="无名记录",
            summary="plain record",
            state="detected",
        )
        self._add_finding(
            SYNC_ID,
            "fp-fatal",
            error_code="FATAL-SIGSEGV",
            title="crash",
            summary="segfault",
            state="detected",
        )

        agent = self._sync_agent()
        display = agent["display"]
        self.assertTrue(display["summary_text"])
        self.assertEqual(display["action_hint"], "")
        metrics = {m["key"]: m for m in display["metrics"]}
        self.assertEqual(metrics["cursor_seq"]["value"], 0)
        self.assertEqual(
            [b["label"] for b in display["badges"]], ["env:unknown", "source:unknown"]
        )
        items = {item["title"]: item for item in display["recent_items"]}
        self.assertEqual(items["[NET-SYNC-004] recovered"]["level"], "success")
        self.assertEqual(items["[NET-SYNC-004] recovered"]["status"], "已修复")
        self.assertEqual(items["无名记录"]["level"], "error")
        self.assertEqual(items["无名记录"]["tags"], [])
        self.assertEqual(items["[FATAL-SIGSEGV] crash"]["level"], "fatal")

        self.db.update_poller_runtime(SYNC_ID, status="ok", last_summary="一切正常", last_error="stale")
        ok_agent = self._sync_agent()
        self.assertEqual(ok_agent["display"]["summary_text"], "一切正常")

    def test_tc06_sync_payload_has_no_secret_or_stripped_private_anchor_fields(self) -> None:
        legacy_anchor = {
            **FULL_ANCHOR,
            "token": "sk-" + "LIVE0123456789ABCDEF",
            "secret": "hunter2supersecret",
            "context_before": [
                "Authorization: Bearer abcdefSECRET123456",
                "Cookie: session=supersecretcookievalue",
                "-----BEGIN RSA PRIVATE KEY----- MIIEsecretkeymaterial -----END RSA PRIVATE KEY-----",
            ],
            "connected_identities": [{"open_id": "ou_secret"}],
            "server_endpoint": "udp://10.0.0.8:7777",
            "udp_port": 7777,
        }
        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={"hmh_env": "test", "source": "realm_errors"},
            status="ok",
            last_error="leak Bearer abcdefSECRET123456 token=supersecrettokenvalue",
        )
        self._add_finding(
            SYNC_ID,
            "fp-secret",
            error_code="NET-SYNC-004",
            title="[NET-SYNC-004] secret leak probe token=supersecrettokenvalue",
            summary="Cookie: session=supersecretcookievalue",
            anchor=legacy_anchor,
            state="bug_created",
        )

        detail = build_mounted_agent_detail_payload(self.db, SYNC_ID)
        assert detail is not None
        blob = json.dumps(detail, ensure_ascii=False)
        for leaked in (
            "sk-" + "LIVE0123456789ABCDEF",
            "hunter2supersecret",
            "abcdefSECRET123456",
            "supersecretcookievalue",
            "MIIEsecretkeymaterial",
            "supersecrettokenvalue",
            "ou_secret",
            "udp://10.0.0.8:7777",
        ):
            self.assertNotIn(leaked, blob)
        payload = detail["recent_items"][0]["detail"]
        for key in ("token", "secret", "connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, payload)
        self.assertIn("[REDACTED]", blob)


class BuglistWatcherAdapterTests(_PollerAdapterTestBase):
    def test_tc03_ok_metrics_badges_and_linked_items(self) -> None:
        self._create_poller(
            BUGLIST_ID,
            FEISHU_BUGLIST_WATCHER_KIND,
            config={"mode": "native", "fleet_repo": "CROSS"},
            last_summary="native scan ok",
        )
        self._add_finding(
            BUGLIST_ID,
            "bug:RID-1",
            title="同步异常 A",
            summary="已认领并派发 Fleet 任务 T010，等待修复",
            bug_record_id="RID-1",
            bug_status="修复中",
            fleet_task_id="T010",
            state="fixing",
            anchor={"sync_keywords": ["NET-SYNC"], "ownership": "codeowners"},
            seen_at="2026-12-11T08:00:00Z",
        )
        self._add_finding(
            BUGLIST_ID,
            "bug:RID-2",
            title="同步异常 B",
            summary="已修复",
            bug_record_id="RID-2",
            bug_status="已修复",
            fleet_task_id="T011",
            state="fixed",
            anchor={"sync_keywords": ["NET-"], "fixed_at": "2026-12-11T09:00:00Z"},
            seen_at="2026-12-11T09:00:00Z",
            force_state=True,
        )

        agents, _ = build_mounted_agents_payload(self.db)
        agent = next(a for a in agents if a["agent_id"] == BUGLIST_ID)
        display = agent["display"]
        self.assertEqual(display["summary_text"], "native scan ok")
        self.assertEqual(
            [(m["key"], m["label"], m["value"]) for m in display["metrics"]],
            [
                ("mode", "工作模式", "native"),
                ("fixing", "处理中", 1),
                ("fleet_dispatched", "已派发 Fleet", 2),
                ("fixed", "已修复", 1),
            ],
        )
        self.assertEqual([b["label"] for b in display["badges"]], ["mode:native", "repo:CROSS"])
        self.assertEqual(display["action_hint"], "")
        items = display["recent_items"]
        self.assertEqual([i["linked_task_id"] for i in items], ["T011", "T010"])
        self.assertEqual(items[0]["level"], "success")
        self.assertEqual(items[1]["level"], "warn")

        detail = build_mounted_agent_detail_payload(self.db, BUGLIST_ID)
        assert detail is not None
        folded = detail["recent_items"][0]["detail"]
        self.assertEqual(folded["bug_record_id"], "RID-2")
        self.assertEqual(folded["state"], "fixed")
        self.assertEqual(folded["bug_status"], "已修复")

    def test_tc04_auth_required_action_hint_and_cooperate_mode(self) -> None:
        self._create_poller(
            BUGLIST_ID,
            FEISHU_BUGLIST_WATCHER_KIND,
            config={"mode": "cooperate", "fleet_repo": "CROSS"},
            status="auth_required",
            last_error="lark-cli token expired",
        )
        agents, _ = build_mounted_agents_payload(self.db)
        agent = next(a for a in agents if a["agent_id"] == BUGLIST_ID)
        display = agent["display"]
        self.assertEqual(display["action_hint"], "飞书 CLI 授权已过期，请在终端执行 lark-cli auth login 后点击立即巡检恢复")
        self.assertEqual(display["metrics"][0]["value"], "cooperate")
        self.assertEqual([b["label"] for b in display["badges"]], ["mode:cooperate", "repo:CROSS"])
        self.assertEqual(agent["status"], "auth_required")

    def test_tc06_buglist_payload_redacts_details_and_private_keys(self) -> None:
        self._create_poller(
            BUGLIST_ID,
            FEISHU_BUGLIST_WATCHER_KIND,
            config={"mode": "native", "fleet_repo": "CROSS"},
            status="ok",
        )
        self._add_finding(
            BUGLIST_ID,
            "bug:RID-9",
            title="同步异常 token=supersecrettokenvalue",
            summary="Cookie: session=supersecretcookievalue",
            bug_record_id="RID-9",
            bug_status="修复中",
            fleet_task_id="T099",
            state="fixing",
            anchor={
                "bug_description": "Authorization: Bearer abcdefSECRET123456",
                "bug_comment": "-----BEGIN RSA PRIVATE KEY----- MIIEsecretkeymaterial -----END RSA PRIVATE KEY-----",
                "connected_identities": [{"open_id": "ou_secret"}],
                "server_endpoint": "udp://10.0.0.8:7777",
                "udp_port": 7777,
            },
        )
        detail = build_mounted_agent_detail_payload(self.db, BUGLIST_ID)
        assert detail is not None
        blob = json.dumps(detail, ensure_ascii=False)
        for leaked in (
            "supersecrettokenvalue",
            "supersecretcookievalue",
            "abcdefSECRET123456",
            "MIIEsecretkeymaterial",
            "ou_secret",
            "udp://10.0.0.8:7777",
        ):
            self.assertNotIn(leaked, blob)
        payload = detail["recent_items"][0]["detail"]
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, payload)
        self.assertIn("[REDACTED]", blob)


class RegistryAndBoundsTests(_PollerAdapterTestBase):
    def test_tc07_lazy_idempotent_registration_and_poller_api_compat(self) -> None:
        code = (
            "import tempfile, os\n"
            "from pathlib import Path\n"
            "import herdr_fleet\n"
            "from herdr_fleet.db import FleetDB\n"
            "from herdr_fleet.mounted_agents import build_mounted_agents_payload, "
            "list_registered_mounted_display_adapters\n"
            "assert 'herdr_fleet.poller_sync_monitor' not in __import__('sys').modules\n"
            "d = tempfile.mkdtemp()\n"
            "db = FleetDB(Path(d) / 'fleet.db')\n"
            "build_mounted_agents_payload(db)\n"
            "print(','.join(list_registered_mounted_display_adapters()))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            set(proc.stdout.strip().split(",")),
            {GAME_SERVER_SYNC_MONITOR_KIND, FEISHU_BUGLIST_WATCHER_KIND},
        )

        ensure_builtin_pollers_registered()
        self.assertFalse(ensure_builtin_pollers_registered())
        self.assertTrue(ensure_builtin_pollers_registered(force=True))
        self.assertTrue(get_poller_handler(GAME_SERVER_SYNC_MONITOR_KIND))
        self.assertTrue(get_poller_handler(FEISHU_BUGLIST_WATCHER_KIND))
        self.assertEqual(
            set(list_registered_mounted_display_adapters()),
            {GAME_SERVER_SYNC_MONITOR_KIND, FEISHU_BUGLIST_WATCHER_KIND},
        )

        presets = get_poller_presets()
        self.assertEqual({p["id"] for p in presets}, {SYNC_ID, BUGLIST_ID})

        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={"hmh_env": "test", "source": "realm_errors"},
            cursor={"last_seq": 2},
        )
        pollers, summary = build_pollers_api_payload(self.db)
        self.assertEqual(len(pollers), 1)
        for key in (
            "id",
            "name",
            "kind",
            "status",
            "interval_sec",
            "config",
            "cursor",
            "counts",
            "recent_findings",
        ):
            self.assertIn(key, pollers[0])
        self.assertIn("total", summary)

        detail = build_poller_detail_payload(self.db, SYNC_ID)
        assert detail is not None
        self.assertEqual(set(detail), {"ok", "poller", "runs", "findings"})

        created = upsert_poller_from_payload(
            self.db,
            {
                "id": "api-created",
                "name": "API Created",
                "kind": "custom_cmd",
                "interval_sec": 60,
                "enabled": True,
                "config": {"argv": ["echo", "ok"]},
            },
        )
        self.assertEqual(created["id"], "api-created")

    def test_tc08_preview_and_detail_item_caps_are_stable(self) -> None:
        self._create_poller(
            SYNC_ID,
            GAME_SERVER_SYNC_MONITOR_KIND,
            config={"hmh_env": "test", "source": "realm_errors"},
            cursor={"last_seq": 55},
        )
        total = 55
        for idx in range(1, total + 1):
            self._add_finding(
                SYNC_ID,
                f"fp-{idx:03d}",
                error_code="NET-SYNC-004",
                title=f"finding {idx}",
                summary=f"summary {idx}",
                state="detected",
                seen_at=f"2026-12-11T00:{idx // 60:02d}:{idx % 60:02d}Z",
            )

        agents, _ = build_mounted_agents_payload(self.db, preview_items_limit=3)
        agent = next(a for a in agents if a["agent_id"] == SYNC_ID)
        preview_ids = [item["id"] for item in agent["display"]["recent_items"]]
        self.assertEqual(len(preview_ids), 3)

        agents_wide, _ = build_mounted_agents_payload(self.db, preview_items_limit=60)
        wide = next(a for a in agents_wide if a["agent_id"] == SYNC_ID)
        self.assertEqual(len(wide["display"]["recent_items"]), MAX_ITEMS_PER_REPORT)

        detail = build_mounted_agent_detail_payload(self.db, SYNC_ID)
        assert detail is not None
        items = detail["recent_items"]
        self.assertEqual(len(items), MAX_ITEMS_PER_REPORT)
        timestamps = [item["timestamp"] for item in items]
        self.assertEqual(timestamps, sorted(timestamps, reverse=True))
        self.assertTrue(all(item["id"].startswith("finding-") for item in items))


if __name__ == "__main__":
    unittest.main()
