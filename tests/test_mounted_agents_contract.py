"""L1 unit tests for generic Mounted Agent data contract, SQLite migration, TTL lifecycle, redaction, and display adapters."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.db import FleetDB
from herdr_fleet.mounted_agents import (
    ACTIVE_MOUNTED_STATUSES,
    MAX_BADGES_COUNT,
    MAX_ITEM_DETAIL_BYTES,
    MAX_ITEMS_PER_REPORT,
    MAX_ITEMS_RETENTION,
    MAX_METRICS_COUNT,
    MAX_MOUNTED_PAYLOAD_BYTES,
    MAX_NESTING_DEPTH,
    MAX_SUMMARY_LEN,
    MAX_TEXT_LEN,
    MOUNTED_TTL_DEFAULT_SEC,
    MOUNTED_TTL_MAX_SEC,
    MOUNTED_TTL_MIN_SEC,
    PayloadTooLargeError,
    VALID_MOUNTED_STATUSES,
    build_mounted_agent_detail_payload,
    build_mounted_agents_payload,
    evaluate_mounted_agent_lifecycle,
    get_mounted_display_adapter,
    heartbeat_mounted_agent,
    mounted_status_to_fleet_bucket,
    normalize_linked_task_id,
    normalize_mounted_agent_id,
    normalize_mounted_kind,
    project_active_mounted_for_fleet,
    register_mounted_agent,
    register_mounted_display_adapter,
    remove_mounted_agent,
    report_mounted_agent,
    sanitize_display_payload,
    sanitize_recent_items,
    unregister_mounted_display_adapter,
    validate_mounted_payload_size,
)


LEGACY_PRE_T047_SCHEMA_SQL = """\
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    repo TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'planning',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS subtasks (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    title TEXT NOT NULL,
    repo TEXT NOT NULL,
    base_branch TEXT NOT NULL DEFAULT 'main',
    branch TEXT,
    worktree_path TEXT,
    write_scope TEXT NOT NULL DEFAULT '[]',
    depends_on TEXT NOT NULL DEFAULT '[]',
    profile TEXT NOT NULL DEFAULT 'deepseek-flash',
    prompt TEXT NOT NULL DEFAULT '',
    verify_cmd TEXT NOT NULL DEFAULT '',
    agent_name TEXT,
    agent_kind TEXT,
    pane_id TEXT,
    tab_id TEXT,
    workspace_id TEXT,
    herdr_status TEXT NOT NULL DEFAULT 'unassigned',
    status TEXT NOT NULL DEFAULT 'pending',
    summary TEXT NOT NULL DEFAULT '',
    artifacts TEXT NOT NULL DEFAULT '[]',
    check_result TEXT NOT NULL DEFAULT '',
    started_at TEXT,
    finished_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pollers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'idle',
    interval_sec INTEGER NOT NULL DEFAULT 60,
    config_json TEXT NOT NULL DEFAULT '{}',
    cursor_json TEXT NOT NULL DEFAULT '{}',
    last_run_at TEXT,
    next_run_at TEXT,
    last_duration_ms INTEGER NOT NULL DEFAULT 0,
    run_count INTEGER NOT NULL DEFAULT 0,
    hit_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    last_summary TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS poller_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    poller_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    status TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    items_scanned INTEGER NOT NULL DEFAULT 0,
    items_matched INTEGER NOT NULL DEFAULT 0,
    actions_taken INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    details_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY(poller_id) REFERENCES pollers(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS poller_findings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    poller_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    source_key TEXT NOT NULL DEFAULT '',
    error_code TEXT NOT NULL DEFAULT '',
    game_id TEXT NOT NULL DEFAULT '',
    replica_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    anchor_json TEXT NOT NULL DEFAULT '{}',
    bug_record_id TEXT NOT NULL DEFAULT '',
    bug_status TEXT NOT NULL DEFAULT '',
    fleet_task_id TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT 'detected',
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    occurrence_count INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    UNIQUE(poller_id, fingerprint),
    FOREIGN KEY(poller_id) REFERENCES pollers(id) ON DELETE CASCADE
);
"""


class MountedAgentsContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.db_path = self.tmp_path / "fleet.db"
        self.db = FleetDB(self.db_path)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_tc01_external_register_heartbeat_report_and_contract_roundtrip(self) -> None:
        """TC-01: External mounted agent (feishu_bot) full register -> heartbeat -> report -> query roundtrip."""
        t0 = datetime(2026, 12, 11, 4, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(seconds=10)
        t2 = t0 + timedelta(seconds=20)

        # Verify arbitrary open-ended kinds are accepted (no closed enum).
        for sample_kind in ("feishu_bot", "poller", "watcher", "daemon", "webhook", "custom:ops-v2.1"):
            self.assertEqual(normalize_mounted_kind(sample_kind), sample_kind)

        reg = register_mounted_agent(
            self.db,
            {
                "agent_id": "Feishu-Ops-Bot",
                "name": "飞书值守机器人",
                "kind": "feishu_bot",
                "category": "chatops",
                "description": "监听飞书群指令并回传 Fleet 状态",
                "heartbeat_ttl_sec": 120,
                "capabilities": ["im_listen", "card_reply", "fleet_dispatch"],
                "display": {
                    "summary_text": "已连接飞书长连接通道",
                    "badges": [{"label": "Feishu WS", "tone": "good"}, "24x7"],
                    "tags": ["im", "production"],
                },
            },
            now_dt=t0,
        )
        self.assertEqual(reg["agent_id"], "feishu-ops-bot")
        self.assertEqual(reg["id"], "feishu-ops-bot")
        self.assertEqual(reg["kind"], "feishu_bot")
        self.assertEqual(reg["source"], "external")
        self.assertEqual(reg["status"], "online")
        self.assertTrue(reg["is_active"])
        self.assertFalse(reg["ttl_expired"])
        self.assertEqual(reg["ttl_remaining_sec"], 120)

        # Heartbeat updates status + summary while preserving previously registered badges.
        hb = heartbeat_mounted_agent(
            self.db,
            {
                "agent_id": "feishu-ops-bot",
                "status": "active",
                "summary_text": "正在处理群聊 @消息",
            },
            now_dt=t1,
        )
        self.assertEqual(hb["status"], "active")
        self.assertEqual(hb["display"]["summary_text"], "正在处理群聊 @消息")
        self.assertEqual(len(hb["display"]["badges"]), 2)

        # Report metrics, action_hint, and recent_items with linked_task_id.
        rep = report_mounted_agent(
            self.db,
            {
                "agent_id": "feishu-ops-bot",
                "metrics": [
                    {"key": "msg_1h", "label": "近1h消息", "value": 42, "unit": "条", "tone": "info"},
                    {"key": "err_rate", "label": "错误率", "value": "0.0%", "tone": "good"},
                ],
                "action_hint": "如需重启机器人请执行 systemctl restart feishu-bot",
                "recent_items": [
                    {
                        "id": "evt-old",
                        "title": "旧事件：群聊查询状态",
                        "level": "info",
                        "status": "handled",
                        "timestamp": "2026-12-11T04:00:05Z",
                        "summary": "返回当前在线集群状态",
                        "tags": ["query"],
                        "detail": {"chat_id": "oc_12345", "latency_ms": 84},
                        "linked_task_id": "invalid-id-ignored",
                    },
                    {
                        "id": "evt-new",
                        "title": "派发修复任务",
                        "level": "success",
                        "status": "dispatched",
                        "timestamp": "2026-12-11T04:00:18Z",
                        "summary": "已按群聊指令拉起 T001",
                        "tags": ["dispatch", "feishu"],
                        "detail": {"chat_id": "oc_12345", "operator": "alice"},
                        "linked_task_id": "t001",
                    },
                ],
            },
            now_dt=t2,
        )
        self.assertTrue(rep["is_active"])
        self.assertEqual(len(rep["display"]["metrics"]), 2)

        # Query list payload and detail payload.
        agents, summary = build_mounted_agents_payload(self.db, now_dt=t2 + timedelta(seconds=5))
        self.assertEqual(len(agents), 1)
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["active"], 1)
        self.assertEqual(summary["working"], 1)
        self.assertEqual(summary["external"], 1)

        agent = agents[0]
        required_keys = {
            "agent_id",
            "id",
            "name",
            "kind",
            "category",
            "source",
            "description",
            "status",
            "raw_status",
            "enabled",
            "is_active",
            "ttl_expired",
            "heartbeat_ttl_sec",
            "ttl_remaining_sec",
            "last_heartbeat_at",
            "interval_sec",
            "last_run_at",
            "next_run_at",
            "capabilities",
            "display",
            "last_error",
            "created_at",
            "updated_at",
        }
        self.assertTrue(required_keys.issubset(agent.keys()))
        self.assertEqual(agent["status"], "active")
        self.assertEqual(agent["raw_status"], "active")
        self.assertEqual(agent["ttl_remaining_sec"], 115)

        items = agent["display"]["recent_items"]
        self.assertEqual([it["id"] for it in items], ["evt-new", "evt-old"])
        self.assertEqual(items[0]["linked_task_id"], "T001")
        self.assertEqual(items[1]["linked_task_id"], "")
        self.assertEqual(normalize_linked_task_id("T047-s1"), "T047")

        detail = build_mounted_agent_detail_payload(
            self.db, "feishu-ops-bot", now_dt=t2 + timedelta(seconds=5)
        )
        self.assertIsNotNone(detail)
        assert detail is not None
        self.assertTrue(detail["ok"])
        self.assertEqual(detail["agent"]["agent_id"], "feishu-ops-bot")
        self.assertEqual([it["id"] for it in detail["recent_items"]], ["evt-new", "evt-old"])
        self.assertEqual(detail["runs"], [])

    def test_tc02_external_ttl_auto_offline_recovery_and_builtin_observer_ttl(self) -> None:
        """TC-02: TTL expiry marks external agent offline without DB write and decrements active count."""
        t0 = datetime(2026, 12, 11, 5, 0, 0, tzinfo=timezone.utc)
        register_mounted_agent(
            self.db,
            {
                "agent_id": "ttl-watcher",
                "name": "TTL 测试代理",
                "kind": "watcher",
                "heartbeat_ttl_sec": 30,
                "status": "online",
            },
            now_dt=t0,
        )

        # +20s: still online and active.
        t_plus_20 = t0 + timedelta(seconds=20)
        raw_row = self.db.get_mounted_agent("ttl-watcher")
        assert raw_row is not None
        lc_20 = evaluate_mounted_agent_lifecycle(raw_row, now_dt=t_plus_20)
        self.assertEqual(lc_20["effective_status"], "online")
        self.assertTrue(lc_20["is_active"])
        self.assertFalse(lc_20["ttl_expired"])
        self.assertEqual(lc_20["ttl_remaining_sec"], 10)

        fleet_20 = project_active_mounted_for_fleet(self.db, now_dt=t_plus_20)
        self.assertEqual(fleet_20["active_count"], 1)
        self.assertEqual(fleet_20["idle"], 1)

        # +35s: automatically offline without mutating SQLite row!
        t_plus_35 = t0 + timedelta(seconds=35)
        lc_35 = evaluate_mounted_agent_lifecycle(raw_row, now_dt=t_plus_35)
        self.assertEqual(lc_35["effective_status"], "offline")
        self.assertFalse(lc_35["is_active"])
        self.assertTrue(lc_35["ttl_expired"])
        self.assertEqual(lc_35["ttl_remaining_sec"], 0)

        agents_35, summary_35 = build_mounted_agents_payload(self.db, now_dt=t_plus_35)
        self.assertEqual(agents_35[0]["status"], "offline")
        self.assertEqual(agents_35[0]["raw_status"], "online")  # DB untouched
        self.assertTrue(agents_35[0]["ttl_expired"])
        self.assertFalse(agents_35[0]["is_active"])
        self.assertEqual(summary_35["active"], 0)
        self.assertEqual(summary_35["offline"], 1)

        fleet_35 = project_active_mounted_for_fleet(self.db, now_dt=t_plus_35)
        self.assertEqual(fleet_35["active_count"], 0)
        self.assertEqual(fleet_35["agents"], [])

        # Confirm DB raw status was not mutated by read-side evaluation.
        self.assertEqual(self.db.get_mounted_agent("ttl-watcher")["status"], "online")  # type: ignore[index]

        # Re-heartbeat at +40s restores online & active!
        t_plus_40 = t0 + timedelta(seconds=40)
        recovered = heartbeat_mounted_agent(
            self.db,
            {"agent_id": "ttl-watcher", "summary_text": "heartbeat resumed"},
            now_dt=t_plus_40,
        )
        self.assertEqual(recovered["status"], "online")
        self.assertTrue(recovered["is_active"])
        self.assertFalse(recovered["ttl_expired"])
        self.assertEqual(recovered["ttl_remaining_sec"], 30)

        # Disabled/paused external agent is inactive without ttl_expired.
        paused = heartbeat_mounted_agent(
            self.db,
            {"agent_id": "ttl-watcher", "enabled": False},
            now_dt=t_plus_40 + timedelta(seconds=2),
        )
        self.assertEqual(paused["status"], "paused")
        self.assertFalse(paused["is_active"])
        self.assertFalse(paused["ttl_expired"])

        # Builtin external_observer poller respects heartbeat_timeout_sec.
        self.db.upsert_poller(
            "ext-obs-1",
            name="外部观察器",
            kind="external_observer",
            interval_sec=30,
            status="ok",
            config={"heartbeat_timeout_sec": 45},
            cursor={"last_heartbeat_at": "2026-12-11T05:00:00Z"},
        )
        obs_row = self.db.get_poller("ext-obs-1")
        assert obs_row is not None
        obs_alive = evaluate_mounted_agent_lifecycle(
            {**obs_row, "source": "builtin"}, now_dt=t0 + timedelta(seconds=30)
        )
        self.assertEqual(obs_alive["effective_status"], "online")
        self.assertEqual(obs_alive["raw_status"], "ok")
        self.assertTrue(obs_alive["is_active"])

        obs_stale = evaluate_mounted_agent_lifecycle(
            {**obs_row, "source": "builtin"}, now_dt=t0 + timedelta(seconds=60)
        )
        self.assertEqual(obs_stale["effective_status"], "offline")
        self.assertTrue(obs_stale["ttl_expired"])
        self.assertFalse(obs_stale["is_active"])

    def test_tc03_recursive_redaction_zero_echo_and_quota_fail_closed(self) -> None:
        """TC-03: Zero secret echo in SQLite & read payloads; fail-closed on size/quota/invalid inputs."""
        t0 = datetime(2026, 12, 11, 6, 0, 0, tzinfo=timezone.utc)
        secrets = [
            "tok_SuperSecretBearer987654",
            "BasicSecretUserPass1234",
            "sid_secret_cookie_alpha",
            "LTAI5tSecretOssKey998877",
            "OssSigAbCdEf123456",
            "CAISSecToken99887766",
            "sk-" + "live-secret9876543210abcdef",
            "ghp_" + "GitHubSecretToken1234567890",
            "AKIAIOSFODNN7EXAMPLE",
            "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgw",
            "raw_nested_password_value",
            "feishu_app_secret_xyz999",
        ]
        pem_block = (
            "-----BEGIN RSA PRIVATE KEY-----\n"
            "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgw\n"
            "-----END RSA PRIVATE KEY-----"
        )
        oss_url = (
            "https://bucket.oss-cn-hangzhou.aliyuncs.com/asset.glb"
            "?OSSAccessKeyId=LTAI5tSecretOssKey998877"
            "&Signature=OssSigAbCdEf123456"
            "&security-token=CAISSecToken99887766"
            "&Expires=1799999999"
        )

        register_mounted_agent(
            self.db,
            {
                "agent_id": "sec-audit-bot",
                "name": "安全脱敏测试",
                "kind": "feishu_bot",
                "description": f"Auth: Bearer {secrets[0]} / Basic {secrets[1]}",
                "last_error": f"Failed with Cookie: session={secrets[2]}; token={secrets[6]}",
                "meta": {
                    "feishu_app_secret": secrets[11],
                    "headers": {
                        "X-API-Key": secrets[6],
                        "Cookie": f"sid={secrets[2]}",
                    },
                },
                "display": {
                    "summary_text": f"OSS={oss_url} key={secrets[6]} gh={secrets[7]}",
                    "metrics": [
                        {"key": "bot_secret", "label": "Secret", "value": secrets[11], "tone": "warn"},
                        {"key": "aws", "label": "AWS", "value": f"key {secrets[8]}", "tone": "info"},
                    ],
                    "badges": [
                        {"label": f"Bearer {secrets[0]}", "tone": "error"},
                    ],
                    "action_hint": f"Replace key:\n{pem_block}",
                },
                "recent_items": [
                    {
                        "id": "sec-item-1",
                        "title": f"Leaked {secrets[6]}",
                        "level": "error",
                        "status": "blocked",
                        "timestamp": "2026-12-11T06:00:00Z",
                        "summary": f"Cookie: session={secrets[2]} url={oss_url}",
                        "detail": {
                            "nested": {
                                "password": secrets[10],
                                "pem": pem_block,
                                "url": oss_url,
                                "list_vals": [f"Bearer {secrets[0]}", secrets[7], secrets[8]],
                            }
                        },
                    }
                ],
            },
            now_dt=t0,
        )

        # 1. Inspect RAW SQLite rows directly to prove secrets were NEVER persisted unredacted.
        raw_agent_row = self.db.conn.execute(
            "SELECT * FROM mounted_agents WHERE agent_id = 'sec-audit-bot'"
        ).fetchone()
        raw_item_row = self.db.conn.execute(
            "SELECT * FROM mounted_agent_items WHERE agent_id = 'sec-audit-bot'"
        ).fetchone()
        raw_db_dump = json.dumps(dict(raw_agent_row), ensure_ascii=False) + json.dumps(
            dict(raw_item_row), ensure_ascii=False
        )
        for secret in secrets:
            self.assertNotIn(secret, raw_db_dump, f"Secret leaked into SQLite: {secret}")
        self.assertIn("[REDACTED]", raw_db_dump)

        # 2. Inspect API read payloads (list & detail).
        agents, _ = build_mounted_agents_payload(self.db, now_dt=t0)
        detail = build_mounted_agent_detail_payload(self.db, "sec-audit-bot", now_dt=t0)
        api_dump = json.dumps({"agents": agents, "detail": detail}, ensure_ascii=False)
        for secret in secrets:
            self.assertNotIn(secret, api_dump, f"Secret leaked into API payload: {secret}")
        self.assertIn("[REDACTED]", api_dump)

        # Snapshot current stored state to verify fail-closed calls do NOT corrupt existing rows.
        before_agent = self.db.get_mounted_agent("sec-audit-bot")
        before_items = self.db.list_mounted_agent_items("sec-audit-bot")

        # 3. Oversized payload (> 256 KiB) -> PayloadTooLargeError (also ValueError).
        oversized = {"agent_id": "sec-audit-bot", "summary_text": "x" * (MAX_MOUNTED_PAYLOAD_BYTES + 100)}
        with self.assertRaises(PayloadTooLargeError):
            validate_mounted_payload_size(oversized)
        with self.assertRaises(PayloadTooLargeError):
            report_mounted_agent(self.db, oversized, now_dt=t0 + timedelta(seconds=5))

        # 4. Oversized item detail (> 16 KiB) -> PayloadTooLargeError.
        with self.assertRaises(PayloadTooLargeError):
            report_mounted_agent(
                self.db,
                {
                    "agent_id": "sec-audit-bot",
                    "recent_items": [
                        {
                            "id": "big-detail",
                            "title": "too large",
                            "detail": {"blob": "a" * (MAX_ITEM_DETAIL_BYTES + 100)},
                        }
                    ],
                },
                now_dt=t0 + timedelta(seconds=5),
            )

        # 5. Exceeding metrics/badges/items counts -> PayloadTooLargeError.
        with self.assertRaises(PayloadTooLargeError):
            sanitize_display_payload(
                {"metrics": [{"key": f"m{i}", "label": f"M{i}", "value": i} for i in range(MAX_METRICS_COUNT + 1)]}
            )
        with self.assertRaises(PayloadTooLargeError):
            sanitize_display_payload(
                {"badges": [f"b{i}" for i in range(MAX_BADGES_COUNT + 1)]}
            )
        with self.assertRaises(PayloadTooLargeError):
            sanitize_recent_items(
                [{"id": f"i{i}", "title": f"T{i}"} for i in range(MAX_ITEMS_PER_REPORT + 1)]
            )

        # 6. Exceeding nesting depth (> 6) -> ValueError.
        deep: dict = {"leaf": "ok"}
        for _ in range(MAX_NESTING_DEPTH + 1):
            deep = {"nested": deep}
        with self.assertRaises(ValueError):
            sanitize_recent_items([{"id": "deep", "title": "deep", "detail": deep}])

        # 7. Invalid agent_id / kind / status / ttl -> ValueError.
        for bad_id in ("", " ", "../escape", "bad/id", "-leading", "a" * 81, 123, True):
            with self.assertRaises(ValueError):
                normalize_mounted_agent_id(bad_id)
        for bad_kind in ("", "has space", "bad/kind", "_leading", "k" * 65, False):
            with self.assertRaises(ValueError):
                normalize_mounted_kind(bad_kind)
        with self.assertRaises(ValueError):
            report_mounted_agent(self.db, {"agent_id": "sec-audit-bot", "status": "bogus_status"})
        with self.assertRaises(ValueError):
            report_mounted_agent(
                self.db, {"agent_id": "sec-audit-bot", "heartbeat_ttl_sec": MOUNTED_TTL_MIN_SEC - 1}
            )
        with self.assertRaises(ValueError):
            report_mounted_agent(
                self.db, {"agent_id": "sec-audit-bot", "heartbeat_ttl_sec": MOUNTED_TTL_MAX_SEC + 1}
            )

        # 8. Text truncation limits enforced cleanly on valid-sized payloads.
        long_disp = sanitize_display_payload(
            {
                "summary_text": "s" * (MAX_SUMMARY_LEN + 200),
                "action_hint": "h" * (MAX_TEXT_LEN + 200),
            }
        )
        self.assertEqual(len(long_disp["summary_text"]), MAX_SUMMARY_LEN)
        self.assertEqual(len(long_disp["action_hint"]), MAX_TEXT_LEN)

        # Verify existing DB data remained intact after all rejected calls.
        self.assertEqual(self.db.get_mounted_agent("sec-audit-bot"), before_agent)
        self.assertEqual(self.db.list_mounted_agent_items("sec-audit-bot"), before_items)

    def test_tc04_legacy_db_migration_retention_atomic_rollback_and_cascade_delete(self) -> None:
        """TC-04: Legacy fleet.db migrates losslessly, prunes items, rolls back atomically, and cascades delete."""
        legacy_path = self.tmp_path / "legacy_fleet.db"
        raw_conn = sqlite3.connect(str(legacy_path))
        raw_conn.executescript(LEGACY_PRE_T047_SCHEMA_SQL)
        raw_conn.execute(
            """
            INSERT INTO pollers (
                id, name, kind, description, enabled, status, interval_sec,
                config_json, cursor_json, run_count, hit_count, error_count,
                last_summary, last_error, created_at, updated_at
            ) VALUES (
                'legacy-poller', '旧版轮询器', 'custom_cmd', 'pre-t047', 1, 'ok', 60,
                '{"argv":["echo","ok"]}', '{"seq":9}', 5, 2, 0,
                'legacy ok', '', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """
        )
        raw_conn.execute(
            """
            INSERT INTO poller_findings (
                poller_id, fingerprint, error_code, title, summary, state,
                first_seen_at, last_seen_at, occurrence_count, updated_at
            ) VALUES (
                'legacy-poller', 'fp-legacy-1', 'SYNC-001', 'Legacy Sync Issue', 'preserved',
                'detected', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', 3, '2026-12-01T00:00:00Z'
            )
            """
        )
        raw_conn.commit()
        raw_conn.close()

        # Re-open with new FleetDB -> triggers _ensure_schema migration.
        with FleetDB(legacy_path) as migrated_db:
            # 1. Existing poller + findings preserved losslessly.
            legacy_poller = migrated_db.get_poller("legacy-poller")
            self.assertIsNotNone(legacy_poller)
            assert legacy_poller is not None
            self.assertEqual(legacy_poller["cursor"], {"seq": 9})
            self.assertEqual(len(migrated_db.list_poller_findings("legacy-poller")), 1)

            # 2. New tables and indexes exist.
            tables = {
                row["name"]
                for row in migrated_db.conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            indexes = {
                row["name"]
                for row in migrated_db.conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'"
                ).fetchall()
            }
            self.assertIn("mounted_agents", tables)
            self.assertIn("mounted_agent_items", tables)
            self.assertIn("idx_mounted_agents_status_hb", indexes)
            self.assertIn("idx_mounted_agent_items_agent_ts", indexes)

            # 3. Retention limit pruning (write 60 items in two commits -> kept at MAX_ITEMS_RETENTION=50).
            t0 = datetime(2026, 12, 11, 7, 0, 0, tzinfo=timezone.utc)
            migrated_db.upsert_mounted_agent(
                "retention-bot",
                name="裁剪测试",
                kind="daemon",
                last_heartbeat_at="2026-12-11T07:00:00Z",
            )
            batch1 = [
                {
                    "id": f"item-{i:03d}",
                    "title": f"Event {i}",
                    "level": "info",
                    "timestamp": (t0 + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
                for i in range(35)
            ]
            batch2 = [
                {
                    "id": f"item-{i:03d}",
                    "title": f"Event {i}",
                    "level": "info",
                    "timestamp": (t0 + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
                for i in range(35, 60)
            ]
            migrated_db.commit_mounted_agent_report(
                "retention-bot",
                runtime_fields={"status": "active"},
                items=batch1,
                retention_limit=MAX_ITEMS_RETENTION,
            )
            migrated_db.commit_mounted_agent_report(
                "retention-bot",
                runtime_fields={"status": "online"},
                items=batch2,
                retention_limit=MAX_ITEMS_RETENTION,
            )
            kept_items = migrated_db.list_mounted_agent_items("retention-bot", limit=100)
            self.assertEqual(len(kept_items), MAX_ITEMS_RETENTION)
            self.assertEqual(kept_items[0]["item_id"], "item-059")
            self.assertEqual(kept_items[-1]["item_id"], "item-010")

            # 4. Atomic transaction rollback: bad item mid-batch rolls back status & earlier items.
            with self.assertRaises(ValueError):
                migrated_db.commit_mounted_agent_report(
                    "retention-bot",
                    runtime_fields={"status": "degraded"},
                    items=[
                        {
                            "id": "should-rollback",
                            "title": "Must not persist",
                            "level": "info",
                            "timestamp": "2026-12-11T09:00:00Z",
                        },
                        {
                            "id": "bad-item",
                            "title": "Invalid level triggers rollback",
                            "level": "not_a_valid_level",
                            "timestamp": "2026-12-11T09:00:01Z",
                        },
                    ],
                )
            self.assertEqual(migrated_db.get_mounted_agent("retention-bot")["status"], "online")  # type: ignore[index]
            item_ids_after = {
                it["item_id"] for it in migrated_db.list_mounted_agent_items("retention-bot", limit=100)
            }
            self.assertNotIn("should-rollback", item_ids_after)

            # 5. Cascade delete: deleting mounted_agent clears all mounted_agent_items with zero orphans.
            self.assertTrue(migrated_db.delete_mounted_agent("retention-bot"))
            self.assertIsNone(migrated_db.get_mounted_agent("retention-bot"))
            orphan_count = migrated_db.conn.execute(
                "SELECT COUNT(*) AS c FROM mounted_agent_items WHERE agent_id = 'retention-bot'"
            ).fetchone()["c"]
            self.assertEqual(orphan_count, 0)

    def test_tc05_builtin_collision_heartbeat_semantics_adapter_registry_and_sorting(self) -> None:
        """TC-05: Builtin ID collision protection, auto_register, custom display adapter & deterministic sort."""
        t0 = datetime(2026, 12, 11, 8, 0, 0, tzinfo=timezone.utc)

        # Create a builtin poller in legacy pollers table.
        self.db.upsert_poller(
            "builtin-sync-mon",
            name="同步监控",
            kind="custom_cmd",
            status="ok",
            interval_sec=60,
            config={"argv": ["echo", "ok"]},
        )
        self.db.upsert_poller_finding(
            "builtin-sync-mon",
            "fp-001",
            error_code="NET-SYNC-004",
            game_id="game-9",
            title="Sync desync",
            summary="checksum mismatch",
            fleet_task_id="T042",
            state="fixing",
        )

        # Registering external agent with same ID as builtin poller MUST fail.
        with self.assertRaises(ValueError):
            register_mounted_agent(
                self.db,
                {"agent_id": "builtin-sync-mon", "kind": "feishu_bot"},
                now_dt=t0,
            )

        # Heartbeat for unknown agent raises LookupError by default.
        with self.assertRaises(LookupError):
            heartbeat_mounted_agent(
                self.db,
                {"agent_id": "unknown-bot", "status": "online"},
                now_dt=t0,
            )

        # Heartbeat with auto_register=True creates an external agent.
        auto_created = heartbeat_mounted_agent(
            self.db,
            {
                "agent_id": "auto-bot",
                "name": "Alpha Auto Bot",
                "kind": "webhook",
                "status": "error",
                "last_error": "webhook timeout",
                "auto_register": True,
            },
            now_dt=t0,
        )
        self.assertEqual(auto_created["agent_id"], "auto-bot")
        self.assertEqual(auto_created["source"], "external")
        self.assertEqual(auto_created["status"], "error")

        # Also add an offline external agent to check sort order (active > inactive, alert > normal).
        register_mounted_agent(
            self.db,
            {
                "agent_id": "zzz-offline-bot",
                "name": "Aaa Offline Bot",
                "kind": "daemon",
                "status": "offline",
            },
            now_dt=t0,
        )

        # Test default builtin poller adapter first.
        agents_default, summary = build_mounted_agents_payload(self.db, now_dt=t0)
        self.assertEqual([a["agent_id"] for a in agents_default], ["auto-bot", "builtin-sync-mon", "zzz-offline-bot"])
        self.assertEqual(summary["total"], 3)
        self.assertEqual(summary["active"], 2)
        self.assertEqual(summary["alerts"], 1)
        self.assertEqual(summary["builtin"], 1)
        self.assertEqual(summary["external"], 2)

        builtin_proj = agents_default[1]
        self.assertEqual(builtin_proj["source"], "builtin")
        self.assertEqual(builtin_proj["status"], "online")
        self.assertEqual(builtin_proj["raw_status"], "ok")
        self.assertEqual(builtin_proj["display"]["recent_items"][0]["linked_task_id"], "T042")

        # Register a custom adapter for 'custom_cmd' and verify override.
        def _custom_adapter(poller, counts, findings):  # noqa: ANN001
            return {
                "summary_text": f"CUSTOM:{poller['id']}:{counts.get('total_findings', 0)}",
                "metrics": [{"key": "custom_m", "label": "自定义指标", "value": len(findings), "tone": "good"}],
                "badges": [{"label": "CustomAdapter", "tone": "info"}],
                "tags": ["custom-tag"],
                "action_hint": "custom hint",
                "recent_items": [
                    {
                        "id": "custom-1",
                        "title": "Adapted finding",
                        "level": "warn",
                        "status": "fixing",
                        "timestamp": "2026-12-11T08:00:00Z",
                        "linked_task_id": "T042",
                    }
                ],
            }

        register_mounted_display_adapter("custom_cmd", _custom_adapter)
        try:
            self.assertIs(get_mounted_display_adapter("custom_cmd"), _custom_adapter)
            agents_custom, _ = build_mounted_agents_payload(self.db, now_dt=t0)
            custom_proj = next(a for a in agents_custom if a["agent_id"] == "builtin-sync-mon")
            self.assertEqual(custom_proj["display"]["summary_text"], "CUSTOM:builtin-sync-mon:1")
            self.assertEqual(custom_proj["display"]["metrics"][0]["key"], "custom_m")
            self.assertEqual(custom_proj["display"]["badges"][0]["label"], "CustomAdapter")

            detail_builtin = build_mounted_agent_detail_payload(self.db, "builtin-sync-mon", now_dt=t0)
            self.assertIsNotNone(detail_builtin)
            assert detail_builtin is not None
            self.assertEqual(detail_builtin["recent_items"][0]["id"], "custom-1")
        finally:
            unregister_mounted_display_adapter("custom_cmd")

        self.assertIsNone(get_mounted_display_adapter("custom_cmd"))
        agents_reverted, _ = build_mounted_agents_payload(self.db, now_dt=t0)
        reverted_proj = next(a for a in agents_reverted if a["agent_id"] == "builtin-sync-mon")
        self.assertEqual(reverted_proj["display"]["metrics"][0]["key"], "run_count")

    def test_tc06_fleet_buckets_zero_auth_pool_pollution_replace_and_remove(self) -> None:
        """TC-06: Fleet bucket mapping for all 9 statuses, auth_pool=='' invariant, replace_items & remove."""
        expected_buckets = {
            "active": "working",
            "polling": "working",
            "online": "idle",
            "idle": "idle",
            "degraded": "blocked",
            "auth_required": "blocked",
            "error": "blocked",
            "offline": None,
            "paused": None,
        }
        self.assertEqual(set(VALID_MOUNTED_STATUSES), set(expected_buckets.keys()))
        self.assertEqual(
            set(ACTIVE_MOUNTED_STATUSES),
            {k for k, v in expected_buckets.items() if v is not None},
        )
        for st, bucket in expected_buckets.items():
            self.assertEqual(mounted_status_to_fleet_bucket(st), bucket)

        t0 = datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)
        for idx, st in enumerate(VALID_MOUNTED_STATUSES):
            register_mounted_agent(
                self.db,
                {
                    "agent_id": f"agent-{idx}-{st.replace('_', '-')}",
                    "kind": "daemon",
                    "status": st,
                    "enabled": st != "paused",
                },
                now_dt=t0,
            )

        fleet_proj = project_active_mounted_for_fleet(self.db, now_dt=t0)
        self.assertEqual(fleet_proj["working"], 2)  # active, polling
        self.assertEqual(fleet_proj["idle"], 2)  # online, idle
        self.assertEqual(fleet_proj["blocked"], 3)  # degraded, auth_required, error
        self.assertEqual(fleet_proj["active_count"], 7)
        self.assertEqual(
            fleet_proj["active_count"],
            fleet_proj["working"] + fleet_proj["idle"] + fleet_proj["blocked"],
        )
        self.assertEqual(len(fleet_proj["alerts"]), 3)
        for entry in fleet_proj["agents"]:
            # Hard invariant: mounted agents NEVER enter LLM credential pools.
            self.assertEqual(entry["auth_pool"], "")
            self.assertIn(entry["fleet_bucket"], ("working", "idle", "blocked"))

        # Test replace_items=False (merge) vs replace_items=True (replace).
        target_id = "agent-0-online"
        report_mounted_agent(
            self.db,
            {
                "agent_id": target_id,
                "recent_items": [
                    {"id": "a", "title": "Item A", "timestamp": "2026-12-11T09:00:01Z"},
                    {"id": "b", "title": "Item B", "timestamp": "2026-12-11T09:00:02Z"},
                ],
            },
            now_dt=t0,
        )
        report_mounted_agent(
            self.db,
            {
                "agent_id": target_id,
                "recent_items": [
                    {"id": "c", "title": "Item C", "timestamp": "2026-12-11T09:00:03Z"},
                ],
                "replace_items": False,
            },
            now_dt=t0,
        )
        self.assertEqual(
            [it["item_id"] for it in self.db.list_mounted_agent_items(target_id)],
            ["c", "b", "a"],
        )
        report_mounted_agent(
            self.db,
            {
                "agent_id": target_id,
                "recent_items": [
                    {"id": "only-x", "title": "Item X", "timestamp": "2026-12-11T09:00:04Z"},
                ],
                "replace_items": True,
            },
            now_dt=t0,
        )
        self.assertEqual(
            [it["item_id"] for it in self.db.list_mounted_agent_items(target_id)],
            ["only-x"],
        )

        # Test unified remove_mounted_agent bool semantics: external, builtin, missing.
        self.assertTrue(remove_mounted_agent(self.db, target_id))
        self.assertFalse(remove_mounted_agent(self.db, target_id))
        self.assertFalse(remove_mounted_agent(self.db, "nonexistent-agent"))

        self.db.upsert_poller("builtin-rm-test", name="RM", kind="custom_cmd")
        self.assertTrue(remove_mounted_agent(self.db, "builtin-rm-test"))
        self.assertIsNone(self.db.get_poller("builtin-rm-test"))


if __name__ == "__main__":
    unittest.main()
