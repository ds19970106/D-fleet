"""Integration tests for poller HTTP API, scheduler wiring, CLI commands, and dashboard summary."""

from __future__ import annotations

import json
import os
from pathlib import Path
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
from herdr_fleet.dashboard import format_status_table, view_to_json
from herdr_fleet.db import FleetDB
from herdr_fleet.herdr_client import HerdrClient
from herdr_fleet.poller_registry import build_pollers_api_payload, ensure_builtin_pollers_registered
from herdr_fleet.pollers import (
    PollerFindingDraft,
    PollerTickResult,
    get_poller_handler,
    register_poller_handler,
    run_due_pollers,
    run_poller_once,
    unregister_poller_handler,
)
from herdr_fleet.orchestrator import sync_with_herdr
from herdr_fleet.web_server import _git_ref_exists, _start_poller_scheduler, create_server


class FakeHerdrClient:
    """Minimal Herdr snapshot stub; HTTP/DB/scheduler remain the real implementation."""

    def __init__(self) -> None:
        self._snap = {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


class CacheHerdrClient(HerdrClient):
    """Real HerdrClient subclass forcing the state-cache path while keeping snapshots offline."""

    def __init__(self) -> None:
        super().__init__(binary="herdr-not-installed")
        self._snap = {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


class PollerApiTestBase(unittest.TestCase):
    def setUp(self) -> None:
        ensure_builtin_pollers_registered()
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.cfg.guard.enabled = False
        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.db = FleetDB(self.cfg.db_path)
        self._delay = 0.0
        self._fail_ids: set[str] = set()
        self._orig_observer = get_poller_handler("external_observer")

        def _stub_handler(cfg, db, poller, dry_run):  # noqa: ANN001
            _ = (cfg, dry_run)
            if self._delay:
                time.sleep(self._delay)
            if str(poller.get("id")) in self._fail_ids:
                raise RuntimeError("stub poller boom")
            return PollerTickResult(
                status="ok",
                summary="stub tick ok",
                items_scanned=3,
                items_matched=1,
                new_cursor={"last_event": "evt-1"},
                findings=[
                    PollerFindingDraft(
                        fingerprint="fp-1",
                        source_key="src-1",
                        error_code="NET-SYNC-004",
                        game_id="g-1",
                        replica_id="r-1",
                        title="sync failure",
                        summary="terrain raster missing",
                        anchor={
                            "game_id": "g-1",
                            "replica_id": "r-1",
                            "line_index": 7,
                            "container_id": "c-1",
                            "storage_revision": 3,
                        },
                        state="detected",
                    )
                ],
                details={"stub": True},
            )

        register_poller_handler("external_observer", _stub_handler)

    def tearDown(self) -> None:
        if self._orig_observer is not None:
            register_poller_handler("external_observer", self._orig_observer)
        else:
            unregister_poller_handler("external_observer")
        self.db.close()
        self.tmp.cleanup()

    # --- helpers ---

    def _save_external_observer(self, poller_id: str = "sync-mon", **overrides) -> dict:
        payload = {
            "id": poller_id,
            "name": "Sync Monitor",
            "kind": "external_observer",
            "description": "test poller",
            "interval_sec": 30,
            "enabled": True,
            "config": {"heartbeat_timeout_sec": 120},
        }
        payload.update(overrides)
        return payload

    def _start_server(self) -> int:
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=FakeHerdrClient())
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return port

    def _get(self, port: int, path: str, *, expect: int | None = 200) -> tuple[int, dict]:
        status = 0
        body = b""
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=10) as resp:
                status = int(resp.status)
                body = resp.read()
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            body = exc.read()
            exc.close()
        data = json.loads(body.decode("utf-8")) if body else {}
        if expect is not None:
            self.assertEqual(status, expect, data)
        return status, data

    def _post(self, port: int, path: str, payload: dict | None = None, *, expect: int | None = 200) -> tuple[int, dict]:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=json.dumps(payload or {}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        status = 0
        body = b""
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                status = int(resp.status)
                body = resp.read()
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            body = exc.read()
            exc.close()
        data = json.loads(body.decode("utf-8")) if body else {}
        if expect is not None:
            self.assertEqual(status, expect, data)
        return status, data


class PollerApiLifecycleTests(PollerApiTestBase):
    def test_tc01_http_api_full_lifecycle(self) -> None:
        port = self._start_server()

        _, created = self._post(port, "/api/poller/save", self._save_external_observer())
        self.assertTrue(created["ok"])
        poller = created["poller"]
        for key in (
            "id", "name", "kind", "description", "enabled", "status", "interval_sec",
            "config", "cursor", "last_run_at", "next_run_at", "last_duration_ms",
            "run_count", "hit_count", "error_count", "last_summary", "last_error",
            "created_at", "updated_at", "counts", "recent_findings",
        ):
            self.assertIn(key, poller)
        self.assertEqual(poller["counts"], {"total_findings": 0, "bug_created": 0, "fixing": 0, "fixed": 0})

        _, state = self._get(port, "/api/state?force=1")
        self.assertIn("pollers", state)
        self.assertIn("poller_summary", state)
        self.assertEqual([p["id"] for p in state["pollers"]], ["sync-mon"])
        self.assertEqual(state["poller_summary"]["total"], 1)
        self.assertEqual(state["poller_summary"]["enabled"], 1)

        _, dry = self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": True})
        self.assertTrue(dry["ok"])
        self.assertTrue(dry["result"]["dry_run"])
        self.assertEqual(dry["result"]["findings"][0]["fingerprint"], "fp-1")
        self.assertEqual(dry["result"]["new_findings"], 0)
        self.assertEqual(dry["poller"]["run_count"], 0)
        self.assertEqual(dry["poller"]["status"], "idle")
        self.assertEqual(dry["poller"]["cursor"], {})

        _, real = self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": False})
        self.assertTrue(real["ok"])
        self.assertEqual(real["result"]["new_findings"], 1)
        self.assertTrue(real["result"]["cursor_advanced"])
        self.assertEqual(real["poller"]["run_count"], 1)
        self.assertEqual(real["poller"]["status"], "ok")

        _, detail = self._get(port, "/api/poller/detail?id=sync-mon")
        self.assertTrue(detail["ok"])
        self.assertEqual(len(detail["findings"]), 1)
        self.assertEqual(detail["findings"][0]["anchor"]["line_index"], 7)
        self.assertEqual(detail["poller"]["counts"]["total_findings"], 1)
        self.assertGreaterEqual(len(detail["runs"]), 2)
        run_statuses = {r["status"] for r in detail["runs"]}
        self.assertIn("ok", run_statuses)
        self.assertIn("dry_run", run_statuses)

        _, toggled = self._post(port, "/api/poller/toggle", {"id": "sync-mon", "enabled": False})
        self.assertTrue(toggled["ok"])
        self.assertFalse(toggled["poller"]["enabled"])
        self.assertEqual(toggled["poller"]["status"], "paused")
        _, state_off = self._get(port, "/api/state?force=1")
        self.assertEqual(state_off["poller_summary"]["enabled"], 0)
        self.assertEqual(state_off["poller_summary"]["paused"], 1)

        _, hb = self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "name": "Sync Monitor",
                "status": "ok",
                "summary": "heartbeat ok",
                "items_scanned": 5,
                "items_matched": 1,
                "findings": [
                    {
                        "fingerprint": "fp-2",
                        "error_code": "NET-SYNC-009",
                        "game_id": "g-2",
                        "replica_id": "r-2",
                        "title": "second sync failure",
                        "anchor": {"game_id": "g-2", "replica_id": "r-2", "line_index": 11},
                        "state": "detected",
                    }
                ],
            },
        )
        self.assertTrue(hb["ok"])
        self.assertEqual(hb["poller"]["run_count"], 2)
        self.assertEqual(hb["poller"]["counts"]["total_findings"], 2)
        self.assertEqual(len(hb["poller"]["recent_findings"]), 2)
        recent = hb["poller"]["recent_findings"][0]
        for key in (
            "id", "fingerprint", "error_code", "game_id", "replica_id", "title",
            "bug_record_id", "bug_status", "fleet_task_id", "state", "occurrence_count", "last_seen_at",
        ):
            self.assertIn(key, recent)

        _, deleted = self._post(port, "/api/poller/delete", {"id": "sync-mon"})
        self.assertTrue(deleted["ok"])
        self.assertEqual(deleted["deleted"], "sync-mon")
        _, state_empty = self._get(port, "/api/state?force=1")
        self.assertEqual(state_empty["pollers"], [])
        self._get(port, "/api/poller/detail?id=sync-mon", expect=404)

    def test_tc02_invalid_payloads_fail_closed(self) -> None:
        port = self._start_server()
        base = self._save_external_observer()

        for bad in (
            {**base, "id": "   "},
            {**base, "kind": "bogus_kind"},
            {**base, "interval_sec": 1},
            {**base, "interval_sec": "abc"},
            {**base, "config": ["not", "an", "object"]},
            {**base, "enabled": "yes"},
        ):
            _, err = self._post(port, "/api/poller/save", bad, expect=400)
            self.assertIn("error", err)

        self._get(port, "/api/poller/detail?id=not-exist-mon", expect=404)
        self._get(port, "/api/poller/detail?id=Bad%20ID", expect=400)
        self.assertEqual(self.db.list_pollers(), [])

    def test_tc04_dry_run_has_no_side_effects(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer())

        self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": True})
        pers = self.db.get_poller("sync-mon")
        assert pers is not None
        self.assertEqual(pers["run_count"], 0)
        self.assertEqual(pers["status"], "idle")
        self.assertEqual(pers["cursor"], {})
        self.assertEqual(self.db.list_poller_findings("sync-mon"), [])

        self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": False})
        pers2 = self.db.get_poller("sync-mon")
        assert pers2 is not None
        self.assertEqual(pers2["run_count"], 1)
        self.assertEqual(pers2["cursor"].get("last_event"), "evt-1")
        self.assertEqual(len(self.db.list_poller_findings("sync-mon")), 1)

    def test_tc06_heartbeat_auth_required_does_not_persist_findings_and_recovers(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer())

        _, hb_err = self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "status": "auth_required",
                "summary": "external auth token expired",
                "error": "401 unauthorized",
                "findings": [{"fingerprint": "fp-auth", "title": "should not persist"}],
            },
        )
        self.assertTrue(hb_err["ok"])
        self.assertEqual(hb_err["poller"]["status"], "auth_required")
        self.assertEqual(hb_err["poller"]["error_count"], 1)
        self.assertEqual(hb_err["poller"]["counts"]["total_findings"], 0)
        self.assertEqual(self.db.list_poller_findings("sync-mon"), [])

        _, hb_ok = self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "status": "ok",
                "summary": "recovered",
                "findings": [{"fingerprint": "fp-3", "title": "new sync bug"}],
            },
        )
        self.assertTrue(hb_ok["ok"])
        self.assertEqual(hb_ok["poller"]["status"], "ok")
        self.assertEqual(hb_ok["poller"]["counts"]["total_findings"], 1)

    def test_tc07_save_upsert_preserves_runtime_history(self) -> None:
        port = self._start_server()
        _, first = self._post(port, "/api/poller/save", self._save_external_observer())
        created_at = first["poller"]["created_at"]
        self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": False})

        _, updated = self._post(
            port,
            "/api/poller/save",
            {
                **self._save_external_observer(),
                "name": "Renamed Monitor",
                "interval_sec": 45,
                "config": {"heartbeat_timeout_sec": 300},
            },
        )
        poller = updated["poller"]
        self.assertEqual(poller["name"], "Renamed Monitor")
        self.assertEqual(poller["interval_sec"], 45)
        self.assertEqual(poller["config"], {"heartbeat_timeout_sec": 300})
        self.assertEqual(poller["run_count"], 1)
        self.assertEqual(poller["cursor"].get("last_event"), "evt-1")
        self.assertEqual(poller["created_at"], created_at)

    def test_tc08_concurrent_runs_skip_without_duplication(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer())
        self._delay = 0.4

        results: list[dict] = []
        lock = threading.Lock()

        def _run() -> None:
            _, data = self._post(port, "/api/poller/run", {"id": "sync-mon", "dry_run": False})
            with lock:
                results.append(data)

        threads = [threading.Thread(target=_run) for _ in range(2)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=15)

        self.assertEqual(len(results), 2)
        skipped = [r["result"] for r in results if r["result"].get("skipped")]
        self.assertEqual(len(skipped), 1, results)
        self.assertEqual(skipped[0].get("reason"), "already_running")
        pers = self.db.get_poller("sync-mon")
        assert pers is not None
        self.assertEqual(pers["run_count"], 1)
        self.assertEqual(len(self.db.list_poller_findings("sync-mon")), 1)

    def test_tc09_sensitive_values_are_redacted(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer())
        secret = "sk-" + "abcdefghijklmnop12345"
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "status": "ok",
                "summary": f"Authorization: Bearer {secret}",
                "findings": [
                    {
                        "fingerprint": "fp-secret",
                        "title": f"Bearer {secret}",
                        "anchor": {"note": f"token={secret}"},
                    }
                ],
            },
        )
        _, state = self._get(port, "/api/state?force=1")
        _, detail = self._get(port, "/api/poller/detail?id=sync-mon")
        state_text = json.dumps(state, ensure_ascii=False)
        detail_text = json.dumps(detail, ensure_ascii=False)
        self.assertNotIn(secret, state_text)
        self.assertNotIn(secret, detail_text)
        self.assertIn("[REDACTED]", state_text)
        self.assertIn("[REDACTED]", detail_text)

    def test_tc11_delete_cascades_runs_and_findings(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer("poll-a"))
        self._post(port, "/api/poller/save", self._save_external_observer("poll-b"))
        run_poller_once(self.cfg, self.db, "poll-a")
        run_poller_once(self.cfg, self.db, "poll-b")

        def _count(table: str, pid: str) -> int:
            row = self.db.conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE poller_id = ?", (pid,)
            ).fetchone()
            return int(row[0])

        self.assertEqual(_count("poller_findings", "poll-a"), 1)
        self.assertEqual(_count("poller_runs", "poll-a"), 1)
        self._post(port, "/api/poller/delete", {"id": "poll-a"})
        self.assertEqual(_count("poller_findings", "poll-a"), 0)
        self.assertEqual(_count("poller_runs", "poll-a"), 0)
        self.assertEqual(_count("poller_findings", "poll-b"), 1)
        self._get(port, "/api/poller/detail?id=poll-a", expect=404)


class PollerSchedulerTests(PollerApiTestBase):
    def test_tc05_scheduler_runs_only_due_enabled_and_isolates_failures(self) -> None:
        self.db.upsert_poller(
            "due-a", kind="external_observer", enabled=True, interval_sec=60, config={}
        )
        self.db.upsert_poller(
            "due-b", kind="external_observer", enabled=True, interval_sec=60, config={}
        )
        self.db.upsert_poller(
            "disabled-due", kind="external_observer", enabled=False, interval_sec=60, config={}
        )
        self.db.upsert_poller(
            "future-enabled",
            kind="external_observer",
            enabled=True,
            interval_sec=60,
            next_run_at="2099-01-01T00:00:00Z",
            config={},
        )
        self._fail_ids = {"due-a"}

        result = run_due_pollers(self.cfg, db=self.db)
        self.assertEqual(result["due_count"], 2)
        self.assertEqual(result["executed_count"], 2)
        self.assertEqual(result["error_count"], 1)
        self.assertEqual(result["skipped_count"], 0)
        due_a = self.db.get_poller("due-a")
        due_b = self.db.get_poller("due-b")
        disabled = self.db.get_poller("disabled-due")
        future = self.db.get_poller("future-enabled")
        assert due_a and due_b and disabled and future
        self.assertEqual(due_a["status"], "error")
        self.assertEqual(due_b["status"], "ok")
        self.assertEqual(due_b["run_count"], 1)
        self.assertEqual(disabled["run_count"], 0)
        self.assertEqual(future["run_count"], 0)


class PollerCliAndDashboardTests(PollerApiTestBase):
    def _cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["HERDR_FLEET_STATE_DIR"] = str(self.cfg.state_dir)
        env.pop("HERDR_FLEET_CONFIG", None)
        return subprocess.run(
            [sys.executable, str(ROOT / "bin" / "herdr-fleet"), "--config", str(self.cfg.config_path), *args],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
        )

    def test_tc03_cli_add_idempotent_and_presets_visible(self) -> None:
        add_cmd = (
            "poller",
            "add",
            "service-health-poller",
            "--name",
            "Service Health Poller",
            "--kind",
            "custom_cmd",
            "--interval",
            "90",
            "--config",
            json.dumps({"argv": ["echo", "{}"], "webhook_token": "tok_secret_123"}),
        )
        add_obs = (
            "poller",
            "add",
            "external-webhook-observer",
            "--name",
            "External Observer",
            "--kind",
            "external_observer",
            "--interval",
            "90",
            "--config",
            json.dumps({"stale_after_sec": 180}),
        )
        first = self._cli(*add_cmd)
        self.assertEqual(first.returncode, 0, first.stderr)
        second = self._cli(*add_cmd)
        self.assertEqual(second.returncode, 0, second.stderr)
        third = self._cli(*add_obs)
        self.assertEqual(third.returncode, 0, third.stderr)

        listed = self._cli("poller", "list", "--json")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        data = json.loads(listed.stdout)
        self.assertTrue(data["ok"])
        self.assertEqual(len(data["pollers"]), 2)
        by_id = {p["id"]: p for p in data["pollers"]}
        self.assertEqual(set(by_id), {"service-health-poller", "external-webhook-observer"})
        health = by_id["service-health-poller"]
        obs = by_id["external-webhook-observer"]
        self.assertEqual(health["interval_sec"], 90)
        self.assertEqual(health["config"]["webhook_token"], "[REDACTED]")
        self.assertEqual(obs["config"]["stale_after_sec"], 180)
        for p in data["pollers"]:
            for key in ("id", "name", "kind", "status", "interval_sec", "config", "cursor", "counts", "recent_findings"):
                self.assertIn(key, p)

        port = self._start_server()
        _, api = self._get(port, "/api/pollers")
        self.assertTrue(api["ok"])
        self.assertEqual(api["summary"]["total"], 2)
        self.assertEqual({p["id"] for p in api["pollers"]}, {"service-health-poller", "external-webhook-observer"})
        self.assertEqual({p["id"] for p in api["presets"]}, {"service-health-poller", "external-webhook-observer"})

    def test_tc10_dashboard_status_summary_counts_active_pollers(self) -> None:
        self.db.upsert_poller(
            "dash-poll", kind="external_observer", enabled=True, interval_sec=60, config={}
        )
        with FleetDB(self.cfg.db_path) as db:
            view = sync_with_herdr(self.cfg, db, FakeHerdrClient())
        _, summary = build_pollers_api_payload(self.db)
        text = format_status_table(view, poller_summary=summary)
        self.assertIn("Pollers: 1 active / 1 total", text)
        payload = json.loads(view_to_json(view, poller_summary=summary))
        self.assertEqual(payload["poller_summary"]["enabled"], 1)
        self.assertEqual(payload["poller_summary"]["total"], 1)

    def test_tc_r3_cli_subcommands_and_git_ref_exists_regression(self) -> None:
        add = self._cli(
            "poller",
            "add",
            "poll-cli",
            "--name",
            "CLI Poller",
            "--kind",
            "external_observer",
            "--interval",
            "30",
            "--config",
            '{"heartbeat_timeout_sec": 90}',
        )
        self.assertEqual(add.returncode, 0, add.stderr)
        self.assertEqual(json.loads(add.stdout)["poller"]["id"], "poll-cli")

        listed = self._cli("poller", "list", "--json")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        self.assertIn("poll-cli", {p["id"] for p in json.loads(listed.stdout)["pollers"]})

        dry = self._cli("poller", "run", "poll-cli", "--dry-run")
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertTrue(json.loads(dry.stdout)["result"]["dry_run"])

        real = self._cli("poller", "run", "poll-cli")
        self.assertEqual(real.returncode, 0, real.stderr)
        self.assertEqual(json.loads(real.stdout)["poller"]["run_count"], 1)

        stopped = self._cli("poller", "stop", "poll-cli")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual(json.loads(stopped.stdout)["poller"]["status"], "paused")
        started = self._cli("poller", "start", "poll-cli")
        self.assertEqual(started.returncode, 0, started.stderr)
        self.assertTrue(json.loads(started.stdout)["poller"]["enabled"])

        hb = self._cli(
            "poller", "heartbeat", "poll-cli", "--status", "ok", "--summary", "cli hb", "--scanned", "2", "--matched", "1"
        )
        self.assertEqual(hb.returncode, 0, hb.stderr)
        self.assertEqual(json.loads(hb.stdout)["poller"]["run_count"], 2)

        runs = self._cli("poller", "runs", "poll-cli", "--limit", "5")
        self.assertEqual(runs.returncode, 0, runs.stderr)
        self.assertGreaterEqual(len(json.loads(runs.stdout)), 2)

        findings = self._cli("poller", "findings", "poll-cli", "--json")
        self.assertEqual(findings.returncode, 0, findings.stderr)
        self.assertEqual(json.loads(findings.stdout), [])

        deleted = self._cli("poller", "delete", "poll-cli")
        self.assertEqual(deleted.returncode, 0, deleted.stderr)
        self.assertEqual(json.loads(deleted.stdout)["deleted"], "poll-cli")
        empty = self._cli("poller", "list", "--json")
        self.assertEqual(empty.returncode, 0, empty.stderr)
        self.assertEqual(json.loads(empty.stdout)["pollers"], [])

        repo = self.tmp_path / "gitrepo"
        repo.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@local"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
        (repo / "a.txt").write_text("a", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        self.assertTrue(_git_ref_exists(repo, "HEAD"))
        self.assertFalse(_git_ref_exists(repo, "no-such-branch"))


class PollerCacheAndSecurityTests(PollerApiTestBase):
    def test_tc_r1_state_cache_invalidates_after_writes_and_scheduler_cycles(self) -> None:
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=CacheHerdrClient())
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        _, state0 = self._get(port, "/api/state")
        self.assertEqual(state0["pollers"], [])

        self.db.upsert_poller(
            "auto-poll", kind="external_observer", enabled=True, interval_sec=60, config={}
        )
        stop_event = threading.Event()
        self.addCleanup(stop_event.set)
        _start_poller_scheduler(
            self.cfg,
            stop_event,
            interval_sec=0.1,
            on_cycle=server.invalidate_state_cache,
        )

        deadline = time.time() + 10
        auto_poller = None
        while time.time() < deadline:
            _, state = self._get(port, "/api/state")
            auto_poller = next((p for p in state["pollers"] if p["id"] == "auto-poll"), None)
            if auto_poller is not None and auto_poller["run_count"] >= 1:
                break
            time.sleep(0.2)
        self.assertIsNotNone(auto_poller)
        assert auto_poller is not None
        self.assertGreaterEqual(auto_poller["run_count"], 1)
        self.assertEqual(auto_poller["status"], "ok")

        self._post(port, "/api/poller/save", self._save_external_observer("manual-poll"))
        _, state_after_save = self._get(port, "/api/state")
        ids = {p["id"] for p in state_after_save["pollers"]}
        self.assertIn("manual-poll", ids)
        self.assertEqual(state_after_save["poller_summary"]["total"], 2)

    def test_tc_r2_nested_secret_redaction_and_builtin_handlers_registered(self) -> None:
        self.assertIsNotNone(get_poller_handler("external_observer"))
        self.assertIsNotNone(get_poller_handler("custom_cmd"))

        port = self._start_server()
        secret = "sk-" + "abcdefghijklmnop12345"
        self._post(
            port,
            "/api/poller/save",
            self._save_external_observer(
                config={
                    "api_key": secret,
                    "webhook_base_token": "base_secret_value",
                    "nested": {"password": "p@ssw0rd"},
                    "source": "service_errors",
                }
            ),
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "status": "ok",
                "summary": "ok",
                "cursor": {"access_token": secret},
                "findings": [
                    {
                        "fingerprint": "fp-secret-anchor",
                        "title": "anchor secret",
                        "anchor": {"api_key": secret, "note": f"token={secret}"},
                    }
                ],
            },
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "sync-mon",
                "status": "error",
                "error": f"Authorization: Bearer {secret}",
                "details": {"private_key": secret},
            },
        )

        _, state = self._get(port, "/api/state")
        _, detail = self._get(port, "/api/poller/detail?id=sync-mon")
        state_text = json.dumps(state, ensure_ascii=False)
        detail_text = json.dumps(detail, ensure_ascii=False)
        self.assertNotIn(secret, state_text)
        self.assertNotIn(secret, detail_text)
        self.assertNotIn("base_secret_value", state_text)
        self.assertNotIn("p@ssw0rd", detail_text)

        poller = detail["poller"]
        self.assertEqual(poller["config"]["api_key"], "[REDACTED]")
        self.assertEqual(poller["config"]["webhook_base_token"], "[REDACTED]")
        self.assertEqual(poller["config"]["nested"]["password"], "[REDACTED]")
        self.assertEqual(poller["config"]["source"], "service_errors")
        self.assertEqual(poller["cursor"]["access_token"], "[REDACTED]")
        finding = next(f for f in detail["findings"] if f["fingerprint"] == "fp-secret-anchor")
        self.assertEqual(finding["anchor"]["api_key"], "[REDACTED]")
        self.assertIn("[REDACTED]", finding["anchor"]["note"])
        for run in detail["runs"]:
            self.assertNotIn(secret, json.dumps(run, ensure_ascii=False))


if __name__ == "__main__":
    unittest.main()
