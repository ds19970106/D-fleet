"""Task-level real-process E2E acceptance tests for T047 (Mounted / Standing Agents).

Runs a real herdr-fleet HTTP server + real isolated SQLite DB + real independent external
Python subprocess simulating a Feishu bot over real HTTP + real herdr-fleet CLI invocations.
Never touches host ~/.local/state/herdr-fleet/fleet.db or live Herdr terminal sessions.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.db import FleetDB, MOUNTED_AGENT_TTL_MIN_SEC
from herdr_fleet.herdr_client import HerdrClient
from herdr_fleet.orchestrator import apply_plan, select_dispatchable_subtasks, sync_with_herdr
from herdr_fleet.poller_registry import (
    GAME_SERVER_SYNC_MONITOR_ID,
    GAME_SERVER_SYNC_MONITOR_KIND,
)
from herdr_fleet.web_server import create_server


XSS_PAYLOAD = "<img src=x onerror=window.__xss=1>"
RAW_BEARER_SECRET = "live_secret_abc123"
RAW_COOKIE_SECRET = "topsecret_cookie_99"
RAW_API_KEY_SECRET = "sk-" + "live_secret_xyz987654"

SYNC_ANCHOR = {
    "game_id": "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
    "replica_id": "6355f06a-07bc-47c9-96d7-e8e8a4350e70",
    "container_id": "daytona-sbx-e2e-01",
    "storage_revision": 7,
    "dsl_hash": "a" * 64,
    "active_content_id": "b" * 64,
    "server_image": "registry.example.com/ange/ange-server@sha256:" + "c" * 64,
    "replica_state": "exited",
    "uptime_secs": 128,
    "connected_players": 2,
    "exit_code": 139,
    "line_index": 42,
    "context_before": [
        "tick=40 ownership handshake started",
        "tick=41 retrying state snapshot transfer",
    ],
    "context_after": [
        "tick=43 replicas draining",
        "tick=44 container exited with signal 11",
    ],
}


# Independent external process script (stdlib only; zero imports from herdr_fleet).
EXTERNAL_FEISHU_BOT_SCRIPT = textwrap.dedent(
    """\
    import argparse
    import json
    import pathlib
    import signal
    import sys
    import time
    import urllib.error
    import urllib.request


    def post_json(base_url, path, payload):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            base_url.rstrip("/") + path,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            return int(resp.status), json.loads(resp.read().decode("utf-8"))


    def main():
        ap = argparse.ArgumentParser()
        ap.add_argument("--base-url", required=True)
        ap.add_argument("--agent-id", default="feishu-ops-bot")
        ap.add_argument("--name", default="飞书运维值守机器人")
        ap.add_argument("--ttl", type=int, default=10)
        ap.add_argument("--hb-interval", type=float, default=1.0)
        ap.add_argument("--linked-task", default="T001")
        ap.add_argument("--ready-file", required=True)
        ap.add_argument("--stop-file", required=True)
        args = ap.parse_args()

        stopping = False

        def _handle_sig(_signum, _frame):
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGTERM, _handle_sig)
        signal.signal(signal.SIGINT, _handle_sig)

        xss = "<img src=x onerror=window.__xss=1>"
        bearer_secret = "Bearer live_secret_abc123"
        cookie_secret = "Cookie: session=topsecret_cookie_99"
        key_secret = "sk-" + "live_secret_xyz987654"

        st1, reg = post_json(
            args.base_url,
            "/api/mounted-agent/register",
            {
                "agent_id": args.agent_id,
                "name": args.name,
                "kind": "feishu_bot",
                "category": "chatops",
                "description": "独立外部飞书常驻机器人进程，经标准 HTTP 接口接入 Fleet",
                "heartbeat_ttl_sec": args.ttl,
                "capabilities": ["readonly", "remove"],
                "display": {
                    "summary_text": "正在建立飞书长连接通道",
                    "badges": [{"label": "启动中", "tone": "info"}],
                },
            },
        )
        if st1 != 200 or not reg.get("ok"):
            raise SystemExit(f"register failed: {st1} {reg}")

        st2, hb = post_json(
            args.base_url,
            "/api/mounted-agent/heartbeat",
            {
                "agent_id": args.agent_id,
                "status": "active",
                "summary": "飞书长连接正常，正在监听 4 个运维群聊",
            },
        )
        if st2 != 200 or not hb.get("ok"):
            raise SystemExit(f"heartbeat failed: {st2} {hb}")

        st3, rep = post_json(
            args.base_url,
            "/api/mounted-agent/report",
            {
                "agent_id": args.agent_id,
                "status": "active",
                "summary": f"长连接正常，已响应 18 条指令（含脱敏测试 {bearer_secret}）",
                "metrics": [
                    {"key": "groups", "label": "在线群聊", "value": 4, "unit": "个", "tone": "info"},
                    {"key": "responded_today", "label": "今日响应", "value": 18, "unit": "条", "tone": "good"},
                    {"key": "pending_cards", "label": "待处理卡片", "value": 2, "unit": "张", "tone": "warn"},
                ],
                "badges": [
                    {"label": "WS 长连接正常", "tone": "good"},
                    {"label": "2 张卡片待审批", "tone": "warn"},
                ],
                "tags": ["feishu", "chatops", "external"],
                "recent_items": [
                    {
                        "id": "feishu-evt-001",
                        "title": f"群指令触发任务跟进 {xss}",
                        "level": "info",
                        "status": "done",
                        "summary": f"已在「游戏服值守群」回复并联动任务，凭证测试 {bearer_secret} {xss}",
                        "tags": ["feishu", "card", "ops"],
                        "linked_task_id": args.linked_task,
                        "detail": {
                            "chat_group": "游戏服值守群",
                            "operator": "ops-oncall",
                            "authorization": bearer_secret,
                            "cookie_header": cookie_secret,
                            "leaked_key": key_secret,
                            "xss_probe": xss,
                            "latency_ms": 312,
                            "log_lines": [
                                f"recv card action from chat_id=oc_e2e_01 auth={bearer_secret}",
                                f"dispatch linked fleet task {args.linked_task} payload={xss}",
                            ],
                        },
                    },
                    {
                        "id": "feishu-evt-002",
                        "title": "待处理审批卡片提醒",
                        "level": "warn",
                        "status": "pending",
                        "summary": "2 张变更审批卡片等待人工确认",
                        "tags": ["approval"],
                        "detail": {
                            "pending_count": 2,
                            "channel": "feishu-card-callback",
                        },
                    },
                ],
            },
        )
        if st3 != 200 or not rep.get("ok"):
            raise SystemExit(f"report failed: {st3} {rep}")

        pathlib.Path(args.ready_file).write_text(
            json.dumps(
                {
                    "pid": int(os.getpid()) if "os" in globals() else 0,
                    "agent_id": args.agent_id,
                    "registered": True,
                }
            ),
            encoding="utf-8",
        )

        stop_path = pathlib.Path(args.stop_file)
        while not stopping and not stop_path.exists():
            time.sleep(max(0.1, min(args.hb_interval, 0.5)))
            if stopping or stop_path.exists():
                break
            try:
                post_json(
                    args.base_url,
                    "/api/mounted-agent/heartbeat",
                    {"agent_id": args.agent_id, "status": "active"},
                )
            except Exception:
                break


    if __name__ == "__main__":
        import os
        main()
    """
)


class IsolatedHerdrClient(HerdrClient):
    """Real HerdrClient subclass keeping the real web state cache active while isolating host Herdr."""

    def __init__(self, snap: dict | None = None) -> None:
        super().__init__(binary="herdr-isolated-e2e")
        self._snap = snap or {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


def seed_sync_monitor_with_finding(db: FleetDB, *, linked_task_id: str = "T001") -> None:
    """Seed real builtin game-server-sync-monitor poller and NET-SYNC-004 finding."""
    db.upsert_poller(
        GAME_SERVER_SYNC_MONITOR_ID,
        name="游戏服同步监控",
        kind=GAME_SERVER_SYNC_MONITOR_KIND,
        description="实时巡检游戏服 realm 崩溃与同步异常",
        interval_sec=60,
        enabled=True,
        status="ok",
        config={"hmh_env": "test", "source": "realm_errors"},
        cursor={"last_seq": 11},
    )
    db.update_poller_runtime(
        GAME_SERVER_SYNC_MONITOR_ID,
        status="ok",
        last_summary="source=realm_errors scanned=3 matched=1 created=1",
    )
    db.upsert_poller_finding(
        GAME_SERVER_SYNC_MONITOR_ID,
        "fp-e2e-net-sync-004",
        source_key="evt-e2e-11",
        error_code="NET-SYNC-004",
        game_id=SYNC_ANCHOR["game_id"],
        replica_id=SYNC_ANCHOR["replica_id"],
        title="[NET-SYNC-004] replica exited during state sync handshake",
        summary="replica crashed with SIGSEGV (exit 139) while transferring ownership",
        anchor=SYNC_ANCHOR,
        bug_record_id="recE2E047",
        bug_status="修复中",
        fleet_task_id=linked_task_id,
        state="dispatched",
    )


class MountedE2EAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.cfg.guard.enabled = False
        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.cfg.max_planners = 0
        self._bot_script = self.tmp_path / "external_feishu_bot.py"
        self._bot_script.write_text(EXTERNAL_FEISHU_BOT_SCRIPT, encoding="utf-8")
        self.addCleanup(self.tmp.cleanup)

    def _start_server(self, snap: dict | None = None) -> int:
        server = create_server(
            self.cfg,
            host="127.0.0.1",
            port=0,
            herdr=IsolatedHerdrClient(snap),
        )
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return port

    def _http(
        self,
        method: str,
        port: int,
        path: str,
        payload: dict | None = None,
        *,
        expect: int | None = 200,
    ) -> tuple[int, dict]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                status = int(resp.status)
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            raw = exc.read()
            exc.close()
        body = json.loads(raw.decode("utf-8")) if raw else {}
        if expect is not None:
            self.assertEqual(status, expect, f"{method} {path} -> {status}: {body}")
        return status, body

    def _cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["HERDR_FLEET_STATE_DIR"] = str(self.cfg.state_dir)
        env["HERDR_SOCKET_PATH"] = str(self.tmp_path / "no-herdr.sock")
        env["PATH"] = "/usr/bin:/bin:/usr/sbin:/sbin"
        env.pop("HERDR_FLEET_CONFIG", None)
        return subprocess.run(
            [
                sys.executable,
                str(ROOT / "bin" / "herdr-fleet"),
                "--config",
                str(self.cfg.config_path),
                *args,
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
        )

    def _spawn_external_feishu_bot(
        self,
        port: int,
        *,
        agent_id: str = "feishu-ops-bot",
        ttl: int = MOUNTED_AGENT_TTL_MIN_SEC,
        linked_task: str = "T001",
    ) -> tuple[subprocess.Popen[str], Path, Path]:
        ready_file = self.tmp_path / f"{agent_id}.ready.json"
        stop_file = self.tmp_path / f"{agent_id}.stop"
        proc = subprocess.Popen(
            [
                sys.executable,
                str(self._bot_script),
                "--base-url",
                f"http://127.0.0.1:{port}",
                "--agent-id",
                agent_id,
                "--ttl",
                str(ttl),
                "--hb-interval",
                "1.0",
                "--linked-task",
                linked_task,
                "--ready-file",
                str(ready_file),
                "--stop-file",
                str(stop_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def _cleanup_proc() -> None:
            if stop_file.parent.exists():
                stop_file.write_text("stop", encoding="utf-8")
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()

        self.addCleanup(_cleanup_proc)

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if ready_file.exists():
                break
            if proc.poll() is not None:
                out, err = proc.communicate(timeout=2)
                self.fail(
                    f"External feishu bot exited prematurely (code={proc.returncode}): "
                    f"stdout={out!r} stderr={err!r}"
                )
            time.sleep(0.05)
        self.assertTrue(ready_file.exists(), "External feishu bot did not become ready in time")
        return proc, ready_file, stop_file

    # --- TC-01 ---

    def test_tc01_real_external_feishu_bot_lifecycle_redaction_cli_and_real_ttl_expiry(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            task = db.create_task("修复联机同步崩溃 NET-SYNC-004", "ANGE")
            self.assertEqual(task["id"], "T001")
            seed_sync_monitor_with_finding(db, linked_task_id="T001")

        port = self._start_server()

        # Verify contract minimum TTL bound (MOUNTED_AGENT_TTL_MIN_SEC == 10): ttl=3 fails closed.
        self.assertEqual(MOUNTED_AGENT_TTL_MIN_SEC, 10)
        self._http(
            "POST",
            port,
            "/api/mounted-agent/register",
            {"agent_id": "too-short-ttl-bot", "kind": "feishu_bot", "heartbeat_ttl_sec": 3},
            expect=400,
        )

        # Spawn real independent external Python Feishu bot process with minimum legal TTL (10s).
        proc, _ready, stop_file = self._spawn_external_feishu_bot(
            port,
            agent_id="feishu-ops-bot",
            ttl=MOUNTED_AGENT_TTL_MIN_SEC,
            linked_task="T001",
        )

        # Verify HTTP /api/mounted-agents & /api/mounted-agent/detail immediately reflect the live process.
        _, listed = self._http("GET", port, "/api/mounted-agents")
        self.assertEqual(listed["summary"]["total"], 2)
        self.assertEqual(listed["summary"]["active"], 2)
        self.assertEqual(listed["summary"]["external"], 1)
        self.assertEqual(listed["summary"]["builtin"], 1)
        by_id = {a["agent_id"]: a for a in listed["agents"]}
        self.assertIn("feishu-ops-bot", by_id)
        self.assertIn(GAME_SERVER_SYNC_MONITOR_ID, by_id)
        feishu = by_id["feishu-ops-bot"]
        self.assertEqual(feishu["status"], "active")
        self.assertTrue(feishu["is_active"])
        self.assertEqual(feishu["source"], "external")
        # Summary reported via standard top-level "summary" key must update display.summary_text (redacted).
        self.assertIn("已响应 18 条指令", feishu["display"]["summary_text"])
        self.assertIn("[REDACTED]", feishu["display"]["summary_text"])
        self.assertNotIn(RAW_BEARER_SECRET, feishu["display"]["summary_text"])
        feishu_metrics = {m["key"]: m["value"] for m in feishu["display"]["metrics"]}
        self.assertEqual(feishu_metrics, {"groups": 4, "responded_today": 18, "pending_cards": 2})

        _, detail = self._http("GET", port, "/api/mounted-agent/detail?id=feishu-ops-bot")
        self.assertEqual(detail["agent"]["agent_id"], "feishu-ops-bot")
        self.assertEqual(len(detail["recent_items"]), 2)
        evt1 = next(it for it in detail["recent_items"] if it["id"] == "feishu-evt-001")
        self.assertEqual(evt1["linked_task_id"], "T001")
        self.assertIn(XSS_PAYLOAD, evt1["title"])
        self.assertIn(XSS_PAYLOAD, evt1["detail"]["xss_probe"])

        # Verify zero secret echo in API detail, /api/state, and raw SQLite rows.
        _, state = self._http("GET", port, "/api/state")
        summary = state["summary"]
        self.assertEqual(summary["task_agents"], 0)
        self.assertEqual(summary["mounted_agents"], 2)
        self.assertEqual(summary["standing_agents"], 2)
        self.assertEqual(summary["total_agents"], summary["task_agents"] + summary["mounted_agents"])
        self.assertEqual(summary["total_agents"], 2)

        serialized_api = json.dumps({"state": state, "detail": detail}, ensure_ascii=False)
        for secret in (RAW_BEARER_SECRET, RAW_COOKIE_SECRET, RAW_API_KEY_SECRET):
            self.assertNotIn(secret, serialized_api)
        self.assertIn("[REDACTED]", serialized_api)

        with FleetDB(self.cfg.db_path) as db:
            raw_row = db.get_mounted_agent("feishu-ops-bot")
            raw_items = db.list_mounted_agent_items("feishu-ops-bot")
        serialized_db = json.dumps({"row": raw_row, "items": raw_items}, ensure_ascii=False)
        for secret in (RAW_BEARER_SECRET, RAW_COOKIE_SECRET, RAW_API_KEY_SECRET):
            self.assertNotIn(secret, serialized_db)
        self.assertIn("[REDACTED]", serialized_db)

        # Verify real CLI status --json, statusline, and digest match HTTP totals.
        cli_status = self._cli("status", "--json")
        self.assertEqual(cli_status.returncode, 0, cli_status.stderr)
        cli_summary = json.loads(cli_status.stdout)["summary"]
        self.assertEqual(cli_summary["mounted_agents"], 2)
        self.assertEqual(cli_summary["standing_agents"], 2)
        self.assertEqual(cli_summary["total_agents"], cli_summary["task_agents"] + cli_summary["mounted_agents"])
        self.assertEqual(cli_summary["total_agents"], 2)

        cli_sl = self._cli("statusline")
        self.assertEqual(cli_sl.returncode, 0, cli_sl.stderr)
        self.assertIn("M:2", cli_sl.stdout)

        cli_digest = self._cli("digest")
        self.assertEqual(cli_digest.returncode, 0, cli_digest.stderr)
        self.assertIn("feishu-ops-bot", cli_digest.stdout)
        self.assertNotIn(RAW_BEARER_SECRET, cli_digest.stdout)

        # Stop the external Feishu bot subprocess cleanly WITHOUT unregistering, then genuinely wait out TTL.
        stop_file.write_text("stop", encoding="utf-8")
        exit_code = proc.wait(timeout=10)
        self.assertEqual(exit_code, 0)
        stopped_at = time.monotonic()

        # Real wall-clock wait until heartbeat_ttl_sec (10s) expires naturally.
        expired_state = None
        expired_listing = None
        deadline = stopped_at + MOUNTED_AGENT_TTL_MIN_SEC + 6.0
        while time.monotonic() < deadline:
            _, cur_list = self._http("GET", port, "/api/mounted-agents")
            bot = next(a for a in cur_list["agents"] if a["agent_id"] == "feishu-ops-bot")
            if bot["status"] == "offline" and bot["ttl_expired"]:
                expired_listing = cur_list
                _, expired_state = self._http("GET", port, "/api/state?force=1")
                break
            time.sleep(0.5)

        elapsed = time.monotonic() - stopped_at
        self.assertIsNotNone(expired_listing, f"feishu-ops-bot did not expire after {elapsed:.1f}s")
        assert expired_listing is not None and expired_state is not None
        self.assertGreaterEqual(elapsed, MOUNTED_AGENT_TTL_MIN_SEC - 1.5)

        bot_after = next(a for a in expired_listing["agents"] if a["agent_id"] == "feishu-ops-bot")
        self.assertEqual(bot_after["status"], "offline")
        self.assertFalse(bot_after["is_active"])
        self.assertTrue(bot_after["ttl_expired"])
        self.assertEqual(expired_listing["summary"]["active"], 1)
        self.assertEqual(expired_listing["summary"]["offline"], 1)

        after_summary = expired_state["summary"]
        self.assertEqual(after_summary["mounted_agents"], 1)
        self.assertEqual(after_summary["standing_agents"], 1)
        self.assertEqual(after_summary["total_agents"], 1)

        # Real CLI also reflects the decrement immediately.
        cli_status_after = self._cli("status", "--json")
        self.assertEqual(cli_status_after.returncode, 0, cli_status_after.stderr)
        self.assertEqual(json.loads(cli_status_after.stdout)["summary"]["mounted_agents"], 1)
        self.assertEqual(json.loads(cli_status_after.stdout)["summary"]["total_agents"], 1)

        cli_sl_after = self._cli("statusline")
        self.assertEqual(cli_sl_after.returncode, 0, cli_sl_after.stderr)
        self.assertIn("M:1", cli_sl_after.stdout)

    # --- TC-02 ---

    def test_tc02_active_mounted_agents_zero_auth_pool_and_nonblocking_dag_dispatch(self) -> None:
        self.cfg.max_active_agents = 1
        self.cfg.auth_pools["fast-api"].max_concurrent = 1

        with FleetDB(self.cfg.db_path) as db:
            seed_sync_monitor_with_finding(db, linked_task_id="T001")
            task = db.create_task("DAG Dispatch Isolation Verification", "core-app")
            apply_plan(
                self.cfg,
                db,
                task["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Fast-exec ready worker under mounted load",
                            "repo": "core-app",
                            "write_scope": ["src/worker_s1.py"],
                            "depends_on": [],
                            "profile": "fast-exec",
                            "qa_mode": "none",
                        }
                    ]
                },
            )

        port = self._start_server()
        # Spawn real external Feishu bot + register 3 more active external mounted agents (total = 5 active > max_active_agents=1).
        self._spawn_external_feishu_bot(port, agent_id="feishu-ops-bot", ttl=60, linked_task="T001")
        for idx in range(3):
            self._http(
                "POST",
                port,
                "/api/mounted-agent/register",
                {
                    "agent_id": f"standing-daemon-{idx}",
                    "name": f"Standing Daemon {idx}",
                    "kind": "watcher",
                    "heartbeat_ttl_sec": 60,
                    "display": {"summary_text": "online"},
                },
            )

        _, state = self._http("GET", port, "/api/state?force=1")
        self.assertEqual(state["summary"]["mounted_agents"], 5)
        self.assertEqual(state["summary"]["task_agents"], 0)
        self.assertEqual(state["summary"]["total_agents"], 5)

        # Every auth pool in /api/state must remain at 0 active/working/blocked.
        pools = state["auth_pools"]
        if isinstance(pools, dict):
            pool_items = list(pools.values())
        else:
            pool_items = list(pools)
        self.assertTrue(len(pool_items) > 0)
        for pool in pool_items:
            self.assertEqual(pool.get("active", 0), 0, f"pool leaked active count: {pool}")
            self.assertEqual(pool.get("working", 0), 0, f"pool leaked working count: {pool}")
            self.assertEqual(pool.get("blocked", 0), 0, f"pool leaked blocked count: {pool}")

        with FleetDB(self.cfg.db_path) as db:
            view = sync_with_herdr(self.cfg, db, IsolatedHerdrClient())
            self.assertEqual(view.mounted_agents, 5)
            self.assertEqual(view.total_agents, 5)
            self.assertEqual(view.task_agents, 0)
            self.assertEqual(view.auth_pools["fast-api"]["active"], 0)
            self.assertEqual(view.auth_pools["fast-api"]["working"], 0)
            self.assertEqual(view.auth_pools["fast-api"]["blocked"], 0)

            # Ready DAG subtask must still be selected cleanly despite 5 active mounted agents and max_active_agents=1.
            selected, held = select_dispatchable_subtasks(self.cfg, db.list_subtasks())
            self.assertEqual([s["id"] for s in selected], [f"{task['id']}-s1"])
            self.assertEqual(held, [])

    # --- TC-03 ---

    def test_tc03_poller_backward_compatibility_and_unified_mounted_projection(self) -> None:
        port = self._start_server()

        # Save builtin poller via legacy /api/poller/save endpoint.
        _, saved = self._http(
            "POST",
            port,
            "/api/poller/save",
            {
                "id": GAME_SERVER_SYNC_MONITOR_ID,
                "name": "游戏服同步监控",
                "kind": GAME_SERVER_SYNC_MONITOR_KIND,
                "interval_sec": 60,
                "enabled": True,
                "config": {"hmh_env": "test", "source": "realm_errors"},
            },
        )
        self.assertTrue(saved["ok"])

        with FleetDB(self.cfg.db_path) as db:
            db.create_task("修复联机同步崩溃 NET-SYNC-004", "ANGE")
            seed_sync_monitor_with_finding(db, linked_task_id="T001")

        # External registration colliding with builtin poller ID must fail closed (409).
        self._http(
            "POST",
            port,
            "/api/mounted-agent/register",
            {"agent_id": GAME_SERVER_SYNC_MONITOR_ID, "kind": "feishu_bot"},
            expect=409,
        )

        # Register external bot alongside builtin poller.
        self._http(
            "POST",
            port,
            "/api/mounted-agent/register",
            {
                "agent_id": "feishu-compat-bot",
                "name": "飞书兼容验证机器人",
                "kind": "feishu_bot",
                "heartbeat_ttl_sec": 120,
                "display": {"summary_text": "正常在线"},
            },
        )

        # Legacy /api/pollers & /api/poller/detail remain fully compatible.
        _, pollers = self._http("GET", port, "/api/pollers")
        self.assertTrue(pollers["ok"])
        self.assertIn("summary", pollers)
        self.assertIn("presets", pollers)
        self.assertEqual([p["id"] for p in pollers["pollers"]], [GAME_SERVER_SYNC_MONITOR_ID])

        _, poller_detail = self._http(
            "GET", port, f"/api/poller/detail?id={GAME_SERVER_SYNC_MONITOR_ID}"
        )
        self.assertTrue(poller_detail["ok"])
        self.assertEqual(poller_detail["poller"]["id"], GAME_SERVER_SYNC_MONITOR_ID)
        self.assertEqual(len(poller_detail["findings"]), 1)
        self.assertEqual(poller_detail["findings"][0]["error_code"], "NET-SYNC-004")

        # Unified /api/mounted-agent/detail projects the builtin poller via display adapter.
        _, mounted_detail = self._http(
            "GET", port, f"/api/mounted-agent/detail?id={GAME_SERVER_SYNC_MONITOR_ID}"
        )
        self.assertTrue(mounted_detail["ok"])
        self.assertEqual(mounted_detail["agent"]["source"], "builtin")
        metric_keys = [m["key"] for m in mounted_detail["agent"]["display"]["metrics"]]
        self.assertEqual(metric_keys, ["cursor_seq", "findings", "bugs_created", "fixed"])
        self.assertEqual(mounted_detail["recent_items"][0]["linked_task_id"], "T001")
        self.assertEqual(mounted_detail["recent_items"][0]["detail"]["exit_code"], 139)

        # Legacy /api/poller/toggle updates both /api/pollers and /api/state mounted counts.
        self._http("POST", port, "/api/poller/toggle", {"id": GAME_SERVER_SYNC_MONITOR_ID, "enabled": False})
        _, state_paused = self._http("GET", port, "/api/state?force=1")
        self.assertEqual(state_paused["summary"]["mounted_agents"], 1)
        self.assertEqual(state_paused["summary"]["total_agents"], 1)

        self._http("POST", port, "/api/poller/toggle", {"id": GAME_SERVER_SYNC_MONITOR_ID, "enabled": True})
        _, state_resumed = self._http("GET", port, "/api/state?force=1")
        self.assertEqual(state_resumed["summary"]["mounted_agents"], 2)
        self.assertEqual(state_resumed["summary"]["total_agents"], 2)
        self.assertIn("pollers", state_resumed)
        self.assertIn("poller_summary", state_resumed)
        self.assertIn("poller_presets", state_resumed)
        self.assertGreater(len(state_resumed["poller_presets"]), 0)
        self.assertIn("mounted_agents", state_resumed)
        self.assertIn("mounted_summary", state_resumed)


if __name__ == "__main__":
    unittest.main()
