"""Integration tests for mounted-agent HTTP REST API, /api/state surfacing, CLI, TTL and redaction."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.db import FleetDB
from herdr_fleet.herdr_client import HerdrClient
from herdr_fleet.mounted_agents import MAX_MOUNTED_PAYLOAD_BYTES
from herdr_fleet.web_server import create_server


class FakeHerdrClient:
    """Minimal Herdr snapshot stub; HTTP server, SQLite and mounted data layer stay real."""

    def __init__(self) -> None:
        self._snap = {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


class CacheHerdrClient(HerdrClient):
    """Real HerdrClient subclass that keeps snapshots offline but enables the true state cache."""

    def __init__(self) -> None:
        super().__init__(binary="herdr-not-installed")
        self._snap = {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


class MountedApiTestBase(unittest.TestCase):
    def setUp(self) -> None:
        # The real state-cache refresher thread keeps writing its SQLite DB after the HTTP
        # server stops; ignore cleanup races so a daemon thread cannot flake the suite.
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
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

    def _start_server(self) -> int:
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=FakeHerdrClient())
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return port

    def _start_cache_server(self) -> int:
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=CacheHerdrClient())
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return port

    def _request(
        self,
        method: str,
        port: int,
        path: str,
        payload: dict | None = None,
        *,
        expect: int | None = 200,
    ) -> tuple[int, dict, dict]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method
        )
        status = 0
        body = b""
        resp_headers: dict[str, str] = {}
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                status = int(resp.status)
                body = resp.read()
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            body = exc.read()
            resp_headers = {k.lower(): v for k, v in exc.headers.items()}
            exc.close()
        parsed = json.loads(body.decode("utf-8")) if body else {}
        if expect is not None:
            self.assertEqual(status, expect, parsed)
        return status, parsed, resp_headers

    def _get(self, port: int, path: str, *, expect: int | None = 200) -> tuple[int, dict]:
        status, body, _ = self._request("GET", port, path, expect=expect)
        return status, body

    def _post(self, port: int, path: str, payload: dict | None = None, *, expect: int | None = 200) -> tuple[int, dict]:
        status, body, _ = self._request("POST", port, path, payload, expect=expect)
        return status, body

    def _state_summary(self, port: int) -> dict:
        _, data = self._get(port, "/api/state?force=1")
        return data.get("summary") or {}

    def _mounted_rows(self) -> list[dict]:
        with FleetDB(self.cfg.db_path) as db:
            return db.list_mounted_agents()


class MountedApiLifecycleTests(MountedApiTestBase):
    def test_tc01_http_api_full_lifecycle(self) -> None:
        port = self._start_server()

        base = self._state_summary(port)
        self.assertEqual(base.get("mounted_agents"), 0)
        self.assertEqual(base.get("standing_agents"), 0)
        self.assertEqual(base.get("total_agents"), 0)

        _, created = self._post(
            port,
            "/api/mounted-agent/register",
            {
                "agent_id": "feishu-ops-bot",
                "name": "Feishu Ops Bot",
                "kind": "feishu_bot",
                "category": "ops",
                "description": "defers to feishu ops group",
                "heartbeat_ttl_sec": 120,
                "capabilities": ["chat", "card"],
                "display": {
                    "summary_text": "监听飞书群指令",
                    "metrics": [{"key": "groups", "label": "在线群聊", "value": 3}],
                    "badges": [{"label": "ready", "tone": "good"}],
                },
            },
        )
        agent = created["agent"]
        self.assertTrue(created["ok"])
        self.assertEqual(agent["agent_id"], "feishu-ops-bot")
        self.assertEqual(agent["name"], "Feishu Ops Bot")
        self.assertEqual(agent["kind"], "feishu_bot")
        self.assertEqual(agent["source"], "external")
        self.assertEqual(agent["status"], "online")
        self.assertTrue(agent["is_active"])
        self.assertGreater(agent["ttl_remaining_sec"], 0)
        self.assertEqual(agent["display"]["summary_text"], "监听飞书群指令")
        self.assertEqual(agent["display"]["metrics"][0]["value"], 3)

        _, hb = self._post(
            port,
            "/api/mounted-agent/heartbeat",
            {
                "agent_id": "feishu-ops-bot",
                "status": "active",
                "summary": "处理 2 条消息",
                "metrics": [{"key": "responded_today", "label": "今日响应", "value": 2}],
            },
        )
        self.assertEqual(hb["agent"]["status"], "active")
        metrics = {m["key"]: m["value"] for m in hb["agent"]["display"]["metrics"]}
        self.assertEqual(metrics["responded_today"], 2)

        _, reported = self._post(
            port,
            "/api/mounted-agent/report",
            {
                "agent_id": "feishu-ops-bot",
                "summary": "上报活动流",
                "recent_items": [
                    {
                        "id": "evt-1",
                        "title": "回复用户",
                        "level": "info",
                        "status": "done",
                        "summary": "已回复",
                        "linked_task_id": "T047",
                        "detail": {"channel": "ops"},
                    }
                ],
            },
        )
        items = reported["agent"]["display"]["recent_items"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["linked_task_id"], "T047")

        _, listing = self._get(port, "/api/mounted-agents")
        self.assertEqual(len(listing["agents"]), 1)
        self.assertEqual(listing["summary"]["total"], 1)
        self.assertEqual(listing["summary"]["active"], 1)
        self.assertEqual(listing["summary"]["external"], 1)
        self.assertIn("presets", listing)

        _, detail = self._get(port, "/api/mounted-agent/detail?id=feishu-ops-bot")
        self.assertEqual(detail["agent"]["agent_id"], "feishu-ops-bot")
        self.assertEqual(len(detail["recent_items"]), 1)
        self.assertEqual(detail["runs"], [])

        _, state = self._get(port, "/api/state?force=1")
        summary = state["summary"]
        self.assertEqual(summary["mounted_agents"], 1)
        self.assertEqual(summary["standing_agents"], 1)
        self.assertEqual(summary["task_agents"], 0)
        self.assertEqual(summary["total_agents"], 1)
        self.assertEqual(len(state["mounted_agents"]), 1)
        self.assertEqual(state["mounted_summary"]["total"], 1)

        _, removed = self._post(port, "/api/mounted-agent/remove", {"agent_id": "feishu-ops-bot"})
        self.assertEqual(removed["deleted"], "feishu-ops-bot")
        self._get(port, "/api/mounted-agent/detail?id=feishu-ops-bot", expect=404)
        after = self._state_summary(port)
        self.assertEqual(after.get("mounted_agents"), 0)
        self.assertEqual(after.get("total_agents"), 0)

    def test_tc02_faults_and_sensitive_redaction(self) -> None:
        port = self._start_server()

        # Unregistered heartbeat without auto_register -> 404, nothing persisted.
        self._post(port, "/api/mounted-agent/heartbeat", {"agent_id": "ghost-bot"}, expect=404)
        self.assertEqual(self._mounted_rows(), [])

        # Oversized payload -> 413, nothing persisted.
        huge = {"agent_id": "big-bot", "summary_text": "x" * (MAX_MOUNTED_PAYLOAD_BYTES + 4096)}
        status, _ = self._post(port, "/api/mounted-agent/report", huge, expect=None)
        self.assertIn(status, (400, 413))
        self.assertEqual(self._mounted_rows(), [])

        # Sensitive material injected into metrics/detail must be redacted in API and SQLite.
        _, created = self._post(
            port,
            "/api/mounted-agent/register",
            {
                "agent_id": "secret-bot",
                "name": "Secret Bot",
                "kind": "feishu_bot",
                "display": {
                    "summary_text": "token=" + "sk-" + "abcdef1234567890",
                    "metrics": [
                        {"key": "authorization", "label": "Auth", "value": "Bearer sekret123456"},
                        {
                            "key": "oss_link",
                            "label": "OSS",
                            "value": "https://bucket/x?OSSAccessKeyId=LTAIabcdef1234&Signature=deadbeef",
                        },
                    ],
                },
                "recent_items": [
                    {
                        "id": "it-1",
                        "title": "reply",
                        "level": "info",
                        "summary": "Authorization: Bearer topsecretvalue",
                        "detail": {"signed": "https://bucket/y?OSSAccessKeyId=LTAIzzz&Signature=cafebabe"},
                    }
                ],
            },
        )
        self.assertTrue(created["ok"])
        _, detail = self._get(port, "/api/mounted-agent/detail?id=secret-bot")
        serialized = json.dumps(detail, ensure_ascii=False)
        for secret in (
            "sekret123456",
            "deadbeef",
            "topsecretvalue",
            "cafebabe",
            "sk-" + "abcdef1234567890",
        ):
            self.assertNotIn(secret, serialized)
        self.assertIn("[REDACTED]", serialized)

        with FleetDB(self.cfg.db_path) as db:
            row = db.get_mounted_agent("secret-bot")
            raw_display = json.dumps(row.get("display") or {}, ensure_ascii=False)
            raw_items = json.dumps(db.list_mounted_agent_items("secret-bot"), ensure_ascii=False)
        for secret in ("sekret123456", "deadbeef", "topsecretvalue", "cafebabe", "sk-" + "abcdef1234567890"):
            self.assertNotIn(secret, raw_display)
            self.assertNotIn(secret, raw_items)
        self.assertIn("[REDACTED]", raw_display)
        self.assertIn("[REDACTED]", raw_items)

        # Auto-register path still works for legitimate first heartbeats.
        _, auto = self._post(
            port,
            "/api/mounted-agent/heartbeat",
            {"agent_id": "auto-bot", "auto_register": True, "kind": "watcher"},
        )
        self.assertEqual(auto["agent"]["agent_id"], "auto-bot")
        self.assertEqual(auto["agent"]["status"], "online")

    def test_tc04_boundary_and_invalid_inputs_fail_closed(self) -> None:
        port = self._start_server()

        self._post(port, "/api/mounted-agent/register", {"agent_id": "BAD ID", "kind": "bot"}, expect=400)
        self._post(port, "/api/mounted-agent/register", {"agent_id": "ok-bot", "kind": "BAD KIND!"}, expect=400)
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "ok-bot2", "kind": "bot", "status": "weird"},
            expect=400,
        )
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "ok-bot3", "kind": "bot", "heartbeat_ttl_sec": 1},
            expect=400,
        )
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "ok-bot4", "kind": "bot", "heartbeat_ttl_sec": 86401},
            expect=400,
        )
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "ok-bot5", "kind": "bot", "enabled": "yes"},
            expect=400,
        )
        self.assertEqual(self._mounted_rows(), [])

        with FleetDB(self.cfg.db_path) as db:
            db.upsert_poller("collide-bot", name="Builtin", kind="external_observer", status="ok", interval_sec=60)
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "collide-bot", "kind": "bot"},
            expect=409,
        )

        self._get(port, "/api/mounted-agent/detail", expect=400)
        self._get(port, "/api/mounted-agent/detail?id=does-not-exist", expect=404)

        # Boundary TTL values accepted.
        for aid, ttl in (("ttl-min", 10), ("ttl-max", 86400)):
            _, ok = self._post(
                port,
                "/api/mounted-agent/register",
                {"agent_id": aid, "kind": "bot", "heartbeat_ttl_sec": ttl},
            )
            self.assertEqual(ok["agent"]["heartbeat_ttl_sec"], ttl)

    def test_tc05_summary_counts_and_state_totals(self) -> None:
        port = self._start_server()

        for aid in ("active-a", "active-b"):
            self._post(port, "/api/mounted-agent/register", {"agent_id": aid, "kind": "feishu_bot"})
        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "paused-c", "kind": "watcher", "enabled": False},
        )

        _, listing = self._get(port, "/api/mounted-agents")
        summary = listing["summary"]
        self.assertEqual(summary["total"], 3)
        self.assertEqual(summary["active"], 2)
        self.assertEqual(summary["external"], 3)
        self.assertEqual(summary["by_status"].get("online"), 2)
        self.assertEqual(summary["by_status"].get("paused"), 1)
        self.assertEqual(len(listing["agents"]), 3)

        state = self._state_summary(port)
        self.assertEqual(state.get("mounted_agents"), 2)
        self.assertEqual(state.get("standing_agents"), 2)
        self.assertEqual(state.get("total_agents"), 2)

        self._post(port, "/api/mounted-agent/remove", {"agent_id": "active-a"})
        _, listing2 = self._get(port, "/api/mounted-agents")
        self.assertEqual(listing2["summary"]["active"], 1)
        self.assertEqual(listing2["summary"]["total"], 2)
        state2 = self._state_summary(port)
        self.assertEqual(state2.get("mounted_agents"), 1)
        self.assertEqual(state2.get("total_agents"), 1)

    def test_tc06_cors_preflight(self) -> None:
        port = self._start_server()
        status, _, headers = self._request(
            "OPTIONS", port, "/api/mounted-agent/register", expect=204
        )
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        self.assertIn("POST", headers.get("access-control-allow-methods", ""))

    def test_tc_r1_state_cache_enabled_invalidates_immediately_after_writes(self) -> None:
        # Real HerdrClient subclass => use_state_cache stays True (no Fake bypass).
        port = self._start_cache_server()

        _, warm = self._get(port, "/api/state")  # preheat the real 2.5s cache
        self.assertEqual(warm["summary"]["mounted_agents"], 0)
        # A genuinely cached server returns a stable generated_at across rapid reads; a
        # cache-bypassed server (FakeHerdrClient -> use_state_cache=False) rebuilds every call.
        prev_gen = warm["generated_at"]
        stable = False
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            time.sleep(0.06)
            _, cur = self._get(port, "/api/state")
            if cur["generated_at"] == prev_gen:
                stable = True
                break
            prev_gen = cur["generated_at"]
        self.assertTrue(stable, "state cache never served a stable snapshot (cache bypassed?)")

        t0 = time.monotonic()
        self._post(
            port,
            "/api/mounted-agent/register",
            {
                "agent_id": "cache-bot",
                "kind": "feishu_bot",
                "display": {"summary_text": "缓存验证"},
            },
        )
        _, fresh = self._get(port, "/api/state")  # no force: stale would persist for 2.5s
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.5)
        self.assertEqual(fresh["summary"]["mounted_agents"], 1)
        self.assertEqual(fresh["summary"]["standing_agents"], 1)
        self.assertEqual(fresh["summary"]["total_agents"], 1)
        self.assertEqual(len(fresh["mounted_agents"]), 1)
        self.assertEqual(fresh["mounted_summary"]["total"], 1)
        self.assertEqual(fresh["mounted_agents"][0]["display"]["summary_text"], "缓存验证")

        self._post(port, "/api/mounted-agent/remove", {"agent_id": "cache-bot"})
        _, gone = self._get(port, "/api/state")
        self.assertEqual(gone["summary"]["mounted_agents"], 0)
        self.assertEqual(gone["mounted_summary"]["total"], 0)

    def test_tc_r2_report_autoregister_blocked_oversize_and_replace_semantics(self) -> None:
        port = self._start_server()

        # /report forbids auto-registration even when auto_register:true is supplied.
        self._post(
            port,
            "/api/mounted-agent/report",
            {"agent_id": "report-ghost", "auto_register": True, "summary": "nope"},
            expect=404,
        )
        self.assertEqual(self._mounted_rows(), [])

        # Content-Length over the hard cap is rejected with 413 before decode/persist.
        huge = {"agent_id": "big-bot", "summary_text": "x" * (MAX_MOUNTED_PAYLOAD_BYTES + 4096)}
        status, _ = self._post(port, "/api/mounted-agent/report", huge, expect=None)
        self.assertEqual(status, 413)
        self.assertEqual(self._mounted_rows(), [])

        # Heartbeat auto_register is the only implicit creation path and persists a row.
        _, auto = self._post(
            port,
            "/api/mounted-agent/heartbeat",
            {"agent_id": "auto-http", "auto_register": True, "kind": "watcher"},
        )
        self.assertEqual(auto["agent"]["agent_id"], "auto-http")
        self.assertEqual(len(self._mounted_rows()), 1)

        self._post(
            port,
            "/api/mounted-agent/report",
            {
                "agent_id": "auto-http",
                "recent_items": [
                    {"id": "a", "title": "A", "level": "info"},
                    {"id": "b", "title": "B", "level": "warn"},
                ],
            },
        )
        _, merged = self._get(port, "/api/mounted-agent/detail?id=auto-http")
        self.assertEqual({it["id"] for it in merged["recent_items"]}, {"a", "b"})

        self._post(
            port,
            "/api/mounted-agent/report",
            {
                "agent_id": "auto-http",
                "recent_items": [{"id": "c", "title": "C", "level": "error"}],
                "replace_items": True,
            },
        )
        _, replaced = self._get(port, "/api/mounted-agent/detail?id=auto-http")
        self.assertEqual([it["id"] for it in replaced["recent_items"]], ["c"])

        self._post(
            port,
            "/api/mounted-agent/report",
            {"agent_id": "auto-http", "recent_items": [{"id": "d", "title": "D", "level": "success"}]},
        )
        _, appended = self._get(port, "/api/mounted-agent/detail?id=auto-http")
        self.assertEqual({it["id"] for it in appended["recent_items"]}, {"c", "d"})

    def test_tc07_ttl_expiry_and_remove_idempotency(self) -> None:
        port = self._start_server()

        self._post(
            port,
            "/api/mounted-agent/register",
            {"agent_id": "ttl-bot", "kind": "watcher", "heartbeat_ttl_sec": 10},
        )
        old = (datetime.now(timezone.utc) - timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with FleetDB(self.cfg.db_path) as db:
            db.commit_mounted_agent_report("ttl-bot", runtime_fields={"last_heartbeat_at": old})

        _, listing = self._get(port, "/api/mounted-agents")
        agent = next(a for a in listing["agents"] if a["agent_id"] == "ttl-bot")
        self.assertEqual(agent["status"], "offline")
        self.assertFalse(agent["is_active"])
        self.assertTrue(agent["ttl_expired"])
        self.assertEqual(self._state_summary(port).get("mounted_agents"), 0)

        _, first = self._post(port, "/api/mounted-agent/remove", {"agent_id": "ttl-bot"})
        self.assertEqual(first["deleted"], "ttl-bot")
        self._post(port, "/api/mounted-agent/remove", {"agent_id": "ttl-bot"}, expect=404)
        self._get(port, "/api/mounted-agent/detail?id=ttl-bot", expect=404)

    def _doc_reporter_block(self) -> str:
        doc = (ROOT / "docs" / "mounted-agents-integration.md").read_text(encoding="utf-8")
        match = re.search(
            r"<!-- BEGIN FeishuBotFleetReporter -->\s*```python\n(.*?)```\s*<!-- END FeishuBotFleetReporter -->",
            doc,
            re.S,
        )
        self.assertIsNotNone(match, "FeishuBotFleetReporter block missing from integration doc")
        assert match is not None
        return match.group(1)

    def test_tc_r3_poller_compat_state_overlay_and_doc_example(self) -> None:
        port = self._start_server()

        # Builtin poller saved through the legacy API must remain an active mounted entry.
        _, saved = self._post(
            port,
            "/api/poller/save",
            {
                "id": "ops-poller",
                "name": "Ops Poller",
                "kind": "external_observer",
                "interval_sec": 30,
                "enabled": True,
                "config": {"heartbeat_timeout_sec": 120},
            },
        )
        self.assertTrue(saved["ok"])
        self._post(port, "/api/mounted-agent/register", {"agent_id": "feishu-ops-bot", "kind": "feishu_bot"})

        _, pollers = self._get(port, "/api/pollers")
        self.assertTrue(pollers["ok"])
        self.assertIn("summary", pollers)
        self.assertIn("presets", pollers)
        self.assertIn("ops-poller", {p["id"] for p in pollers["pollers"]})
        self._get(port, "/api/poller/detail?id=unknown-poller", expect=404)

        _, state = self._get(port, "/api/state?force=1")
        for key in ("pollers", "poller_summary", "mounted_agents", "mounted_summary"):
            self.assertIn(key, state)
        self.assertEqual(state["poller_summary"]["total"], 1)
        self.assertEqual(state["summary"]["mounted_agents"], 2)
        self.assertEqual(state["summary"]["standing_agents"], 2)
        self.assertEqual(state["summary"]["total_agents"], 2)
        ids = {a["agent_id"] for a in state["mounted_agents"]}
        self.assertEqual(ids, {"ops-poller", "feishu-ops-bot"})

        # Doc example extracted verbatim must run unchanged against the real HTTP server.
        namespace: dict = {}
        exec(self._doc_reporter_block(), namespace)  # noqa: S102 - executing our own documented snippet
        reporter = namespace["FeishuBotFleetReporter"](
            f"http://127.0.0.1:{port}",
            "feishu-doc-bot",
            name="文档示例机器人",
            heartbeat_ttl_sec=120,
        )
        registered = reporter.register(summary_text="文档示例启动")
        self.assertTrue(registered["ok"])
        reporter.set_metrics(
            [
                {"key": "groups", "label": "在线群聊", "value": 3, "tone": "info"},
                {"key": "responded_today", "label": "今日响应", "value": 12, "tone": "good"},
                {"key": "pending_cards", "label": "待处理卡片", "value": 1, "tone": "warn"},
            ]
        )
        reporter.report(
            status="active",
            summary="已响应 12 条消息，1 张卡片待处理",
            items=[
                {
                    "id": "evt-doc-1",
                    "title": "回复用户咨询",
                    "level": "info",
                    "status": "done",
                    "summary": "已在运维群回复",
                    "linked_task_id": "T047",
                }
            ],
        )
        reporter.heartbeat(status="active", summary="文档示例心跳")

        _, detail = self._get(port, "/api/mounted-agent/detail?id=feishu-doc-bot")
        metrics = {m["key"]: m["value"] for m in detail["agent"]["display"]["metrics"]}
        self.assertEqual(metrics.get("groups"), 3)
        self.assertEqual(metrics.get("responded_today"), 12)
        self.assertEqual(detail["recent_items"][0]["linked_task_id"], "T047")

        shutdown = reporter.shutdown()
        self.assertTrue(shutdown["ok"])
        self._get(port, "/api/mounted-agent/detail?id=feishu-doc-bot", expect=404)


class MountedCliTests(MountedApiTestBase):
    def _cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["HERDR_FLEET_STATE_DIR"] = str(self.cfg.state_dir)
        env["HERDR_SOCKET_PATH"] = str(self.tmp_path / "no-herdr.sock")
        env["PATH"] = "/usr/bin:/bin:/usr/sbin:/sbin"
        env.pop("HERDR_FLEET_CONFIG", None)
        return subprocess.run(
            [sys.executable, str(ROOT / "bin" / "herdr-fleet"), "--config", str(self.cfg.config_path), *args],
            capture_output=True,
            text=True,
            timeout=90,
            env=env,
        )

    def test_tc03_cli_lifecycle_and_status_consistency(self) -> None:
        reg = self._cli(
            "mounted",
            "register",
            "cli-bot",
            "--name",
            "CLI Bot",
            "--kind",
            "feishu_bot",
            "--category",
            "ops",
            "--description",
            "cli registered bot",
            "--ttl",
            "120",
            "--capabilities",
            "chat,card",
            "--display",
            '{"summary_text":"值守中"}',
        )
        self.assertEqual(reg.returncode, 0, reg.stderr)
        agent = json.loads(reg.stdout)["agent"]
        self.assertEqual(agent["agent_id"], "cli-bot")
        self.assertEqual(agent["source"], "external")
        self.assertEqual(agent["capabilities"], ["chat", "card"])

        hb = self._cli(
            "mounted",
            "heartbeat",
            "cli-bot",
            "--status",
            "active",
            "--summary",
            "hb ok",
            "--metrics",
            '[{"key":"groups","label":"在线群聊","value":3}]',
        )
        self.assertEqual(hb.returncode, 0, hb.stderr)
        self.assertEqual(json.loads(hb.stdout)["agent"]["status"], "active")

        rep = self._cli(
            "mounted",
            "report",
            "cli-bot",
            "--summary",
            "report ok",
            "--items",
            '[{"id":"i1","title":"回复了咨询","level":"info","status":"done","summary":"ok"}]',
        )
        self.assertEqual(rep.returncode, 0, rep.stderr)
        self.assertEqual(len(json.loads(rep.stdout)["agent"]["display"]["recent_items"]), 1)

        listed = self._cli("mounted", "list", "--json")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        listed_data = json.loads(listed.stdout)
        self.assertEqual(listed_data["summary"]["active"], 1)
        self.assertEqual([a["agent_id"] for a in listed_data["agents"]], ["cli-bot"])

        detail = self._cli("mounted", "detail", "cli-bot", "--json")
        self.assertEqual(detail.returncode, 0, detail.stderr)
        detail_data = json.loads(detail.stdout)
        self.assertEqual(detail_data["agent"]["agent_id"], "cli-bot")
        self.assertEqual(len(detail_data["recent_items"]), 1)

        status = self._cli("status", "--json")
        self.assertEqual(status.returncode, 0, status.stderr)
        summary = json.loads(status.stdout)["summary"]
        self.assertEqual(summary["mounted_agents"], listed_data["summary"]["active"])
        self.assertEqual(summary["standing_agents"], listed_data["summary"]["active"])
        self.assertEqual(summary["total_agents"], listed_data["summary"]["active"])
        self.assertEqual(summary["task_agents"], 0)

        removed = self._cli("mounted", "remove", "cli-bot")
        self.assertEqual(removed.returncode, 0, removed.stderr)
        self.assertEqual(json.loads(removed.stdout)["deleted"], "cli-bot")

        empty = self._cli("mounted", "list", "--json")
        self.assertEqual(empty.returncode, 0, empty.stderr)
        self.assertEqual(json.loads(empty.stdout)["agents"], [])

        missing = self._cli("mounted", "detail", "cli-bot", "--json")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("not found", missing.stderr.lower())

        final_status = self._cli("status", "--json")
        self.assertEqual(final_status.returncode, 0, final_status.stderr)
        final_summary = json.loads(final_status.stdout)["summary"]
        self.assertEqual(final_summary["mounted_agents"], 0)
        self.assertEqual(final_summary["total_agents"], 0)


    def test_tc_r3_poller_cli_backward_compatible(self) -> None:
        added = self._cli(
            "poller",
            "add",
            "cli-poll",
            "--name",
            "CLI Poll",
            "--kind",
            "external_observer",
            "--interval",
            "30",
        )
        self.assertEqual(added.returncode, 0, added.stderr)
        self.assertEqual(json.loads(added.stdout)["poller"]["id"], "cli-poll")

        heartbeat = self._cli("poller", "heartbeat", "cli-poll", "--status", "ok", "--summary", "hb")
        self.assertEqual(heartbeat.returncode, 0, heartbeat.stderr)

        listed = self._cli("poller", "list", "--json")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        self.assertIn("cli-poll", {p["id"] for p in json.loads(listed.stdout)["pollers"]})

        deleted = self._cli("poller", "delete", "cli-poll")
        self.assertEqual(deleted.returncode, 0, deleted.stderr)
        self.assertEqual(json.loads(deleted.stdout)["deleted"], "cli-poll")

        empty = self._cli("poller", "list", "--json")
        self.assertEqual(empty.returncode, 0, empty.stderr)
        self.assertEqual(json.loads(empty.stdout)["pollers"], [])

    def test_mounted_repair_api_and_cli_flows(self) -> None:
        from unittest.mock import patch
        from herdr_fleet.mounted_agents import build_mounted_repair_task_spec

        port = self._start_server()

        # 1. Builtin poller in error state (missing required config) + secret in config
        fake_key = "sk-" + "dummytestkey" + "123456"
        self._post(
            port,
            "/api/poller/save",
            {
                "id": "buglist-broken",
                "name": "飞书 Bug List 轮询",
                "kind": "feishu_buglist_watcher",
                "interval_sec": 60,
                "enabled": True,
                "config": {"mode": "native", "api_key": fake_key},
            },
        )
        with FleetDB(self.cfg.db_path) as db:
            db.update_poller_runtime(
                "buglist-broken",
                status="error",
                last_error="feishu_buglist_watcher 缺少必填配置: buglist_base_token, buglist_table_id",
            )
            spec = build_mounted_repair_task_spec(
                db,
                "buglist-broken",
                note="请帮我补齐配置并验证",
                available_repos=["D-fleet", "ANGE"],
            )
        self.assertEqual(spec["repo"], "D-fleet")
        self.assertIn("buglist_base_token", spec["description"])
        self.assertIn("请帮我补齐配置并验证", spec["description"])
        self.assertNotIn(fake_key, spec["description"])
        self.assertIn("[REDACTED]", spec["description"])

        # 2. External mounted agent in error state
        self._post(
            port,
            "/api/mounted-agent/register",
            {
                "agent_id": "ext-broken-bot",
                "name": "外部异常机器人",
                "kind": "feishu_bot",
                "status": "error",
                "last_error": "WebSocket 鉴权失败 (token=Bearer secret_tok_9999)",
                "display": {"summary_text": "连接断开", "action_hint": "请检查凭据"},
            },
        )

        # Retry on external mounted agent returns 400 with actionable error
        _, ext_retry = self._post(
            port,
            "/api/mounted-agent/repair",
            {"agent_id": "ext-broken-bot", "action": "retry"},
            expect=400,
        )
        self.assertIn("外部挂载", ext_retry["error"])

        # Clear error on external mounted agent restores online status and clears last_error/action_hint
        _, cleared = self._post(
            port,
            "/api/mounted-agent/repair",
            {"agent_id": "ext-broken-bot", "action": "clear_error", "note": "凭据已更新"},
        )
        self.assertTrue(cleared["ok"])
        self.assertEqual(cleared["action"], "clear_error")
        self.assertEqual(cleared["agent"]["status"], "online")
        self.assertEqual(cleared["agent"]["last_error"], "")
        self.assertEqual(cleared["agent"]["display"]["action_hint"], "")
        self.assertEqual(cleared["agent"]["display"]["summary_text"], "凭据已更新")

        # Pause and re-enable external mounted agent
        _, paused = self._post(
            port,
            "/api/mounted-agent/repair",
            {"agent_id": "ext-broken-bot", "action": "pause"},
        )
        self.assertEqual(paused["agent"]["status"], "paused")
        self.assertFalse(paused["agent"]["enabled"])

        _, enabled = self._post(
            port,
            "/api/mounted-agent/repair",
            {"agent_id": "ext-broken-bot", "action": "enable"},
        )
        self.assertEqual(enabled["agent"]["status"], "online")
        self.assertTrue(enabled["agent"]["enabled"])

        # Dispatch AI repair task via HTTP API (mock submit_task returning task dict directly, matching real submit_task)
        def _fake_submit(cfg, db, client, *, title, description, repo, priority, **kwargs):
            task = db.create_task(title, repo, description=description, priority=priority)
            db.update_task(task["id"], status="planning")
            return db.get_task(task["id"])

        with patch("herdr_fleet.web_server.submit_task", side_effect=_fake_submit):
            _, ai_res = self._post(
                port,
                "/api/mounted-agent/repair",
                {
                    "agent_id": "buglist-broken",
                    "action": "ai_task",
                    "note": "帮我排查飞书多维表格配置",
                    "priority": 0,
                },
            )
        self.assertTrue(ai_res["ok"])
        self.assertEqual(ai_res["action"], "ai_task")
        tid = str(ai_res["task_id"])
        self.assertTrue(tid.startswith("T"))
        self.assertIn("buglist-broken", ai_res["task"]["title"])
        self.assertEqual(ai_res["task"]["priority"], 0)

        # While AI repair task is actively planning/queued/running, /api/state marks is_repairing=True to hide top alert
        _, st_repairing = self._get(port, "/api/state?force=1")
        rep_entry = (st_repairing.get("mounted_repair_tasks") or {}).get("buglist-broken")
        self.assertIsNotNone(rep_entry)
        self.assertEqual(rep_entry["task_id"], tid)
        self.assertTrue(rep_entry["is_repairing"])
        self.assertEqual(rep_entry["repair_state"], "repairing")

        # Queued / waiting-for-slot repair task also stays is_repairing=True
        with FleetDB(self.cfg.db_path) as db:
            db.update_task(tid, status="queued")
        _, st_queued = self._get(port, "/api/state?force=1")
        rep_queued = (st_queued.get("mounted_repair_tasks") or {}).get("buglist-broken")
        self.assertTrue(rep_queued["is_repairing"])
        self.assertEqual(rep_queued["repair_state"], "repairing")

        # If AI repair task becomes blocked or failed, is_repairing flips False so top alert re-appears
        with FleetDB(self.cfg.db_path) as db:
            db.update_task(tid, status="blocked")
        _, st_blocked = self._get(port, "/api/state?force=1")
        rep_blocked = (st_blocked.get("mounted_repair_tasks") or {}).get("buglist-broken")
        self.assertFalse(rep_blocked["is_repairing"])
        self.assertEqual(rep_blocked["repair_state"], "failed_or_blocked")

        # If AI repair task finishes done while mounted agent is still error, is_repairing is False (re-alerts)
        with FleetDB(self.cfg.db_path) as db:
            db.update_task(tid, status="done")
        _, st_done = self._get(port, "/api/state?force=1")
        rep_done = (st_done.get("mounted_repair_tasks") or {}).get("buglist-broken")
        self.assertFalse(rep_done["is_repairing"])
        self.assertEqual(rep_done["repair_state"], "finished")

        # Clear error on builtin poller via CLI
        cli_clear = self._cli("mounted", "repair", "buglist-broken", "--action", "clear_error")
        self.assertEqual(cli_clear.returncode, 0, cli_clear.stderr)
        cli_payload = json.loads(cli_clear.stdout)
        self.assertTrue(cli_payload["ok"])
        self.assertEqual(cli_payload["agent"]["status"], "idle")
        self.assertEqual(cli_payload["agent"]["last_error"], "")

        # Unknown agent returns 404, invalid action returns 400
        self._post(port, "/api/mounted-agent/repair", {"agent_id": "no-such-agent", "action": "clear_error"}, expect=404)
        self._post(port, "/api/mounted-agent/repair", {"agent_id": "buglist-broken", "action": "bogus"}, expect=400)


if __name__ == "__main__":
    unittest.main()
