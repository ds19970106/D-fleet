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
from herdr_fleet.poller_registry import (
    build_poller_detail_payload,
    build_pollers_api_payload,
    ensure_builtin_pollers_registered,
)
from herdr_fleet.pollers import (
    PollerFindingDraft,
    PollerTickResult,
    get_poller_handler,
    record_poller_heartbeat,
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
                "summary": "lark token expired",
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

    def test_tc_s2_01_cli_json_matches_http_detail(self) -> None:
        port = self._start_server()
        self._post(port, "/api/poller/save", self._save_external_observer("poller-a", name="Poller A"))
        self._post(port, "/api/poller/save", self._save_external_observer("poller-b", name="Poller B"))
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "poller-a",
                "status": "ok",
                "summary": "A run one",
                "findings": [
                    {
                        "fingerprint": "a-fp-1",
                        "title": "A first finding",
                        "anchor": {"game_id": "a-game", "line_index": 3},
                    }
                ],
            },
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "poller-a",
                "status": "error",
                "summary": "A run two",
                "error": "A run two failed",
                "findings": [
                    {
                        "fingerprint": "a-fp-2",
                        "title": "A second finding",
                        "anchor": {"game_id": "a-game", "line_index": 9},
                    }
                ],
            },
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "poller-b",
                "status": "ok",
                "summary": "B run one",
                "findings": [
                    {
                        "fingerprint": "b-fp-1",
                        "title": "B first finding",
                        "anchor": {"game_id": "b-game", "line_index": 1},
                    }
                ],
            },
        )

        cli = self._cli("poller", "detail", "poller-a", "--json")
        self.assertEqual(cli.returncode, 0, cli.stderr)
        cli_payload = json.loads(cli.stdout)
        _, http_payload = self._get(port, "/api/poller/detail?id=poller-a")

        self.assertEqual(set(cli_payload), {"ok", "poller", "runs", "findings"})
        self.assertTrue(cli_payload["ok"])
        self.assertEqual(cli_payload, http_payload)
        self.assertEqual({f["fingerprint"] for f in cli_payload["findings"]}, {"a-fp-1", "a-fp-2"})
        anchors = {f["fingerprint"]: f["anchor"] for f in cli_payload["findings"]}
        self.assertEqual(anchors["a-fp-1"], {"game_id": "a-game", "line_index": 3})
        self.assertEqual(anchors["a-fp-2"], {"game_id": "a-game", "line_index": 9})
        summaries = {run["summary"] for run in cli_payload["runs"]}
        self.assertEqual(summaries, {"A run one", "A run two"})
        serialized = json.dumps(cli_payload, ensure_ascii=False)
        self.assertNotIn("b-fp-1", serialized)
        self.assertNotIn("b-game", serialized)

    def test_tc_s2_02_text_detail_surfaces_failure(self) -> None:
        port = self._start_server()
        self._post(
            port,
            "/api/poller/save",
            self._save_external_observer("detail-text", name="Detail Text Watcher", interval_sec=45),
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "detail-text",
                "status": "ok",
                "summary": "first probe",
                "findings": [
                    {
                        "fingerprint": "fp-text-1",
                        "error_code": "TEXT-ERR-1",
                        "title": "text finding title",
                        "anchor": {"line_index": 5},
                    }
                ],
            },
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "detail-text",
                "status": "error",
                "summary": "unique failing summary 7c1f",
                "error": "unique failing error 7c1f",
            },
        )

        cli = self._cli("poller", "detail", "detail-text")
        self.assertEqual(cli.returncode, 0, cli.stderr)
        out = cli.stdout
        for expected in (
            "Poller: detail-text",
            "name:         Detail Text Watcher",
            "kind:         external_observer",
            "status:       error",
            "enabled:      yes",
            "interval:     45s",
            "last_run:",
            "last_summary: unique failing summary 7c1f",
            "last_error:   unique failing error 7c1f",
            "counts:       total_findings=1",
            "runs (2):",
            "findings (1):",
            "TEXT-ERR-1",
            "text finding title",
        ):
            self.assertIn(expected, out)
        _, detail = self._get(port, "/api/poller/detail?id=detail-text")
        self.assertEqual(detail["poller"]["last_error"], "unique failing error 7c1f")
        self.assertEqual(detail["poller"]["counts"]["total_findings"], 1)

    def test_tc_s2_03_limits_ordering_and_query_cost(self) -> None:
        self.db.upsert_poller("limits", name="Limits", kind="external_observer", interval_sec=60, config={})
        for i in range(60):
            record_poller_heartbeat(
                self.db,
                "limits",
                summary=f"hb-{i}",
                findings=[{"fingerprint": f"fp-{i}", "title": f"finding {i}"}],
            )

        default = self._cli("poller", "detail", "limits", "--json")
        self.assertEqual(default.returncode, 0, default.stderr)
        default_payload = json.loads(default.stdout)
        self.assertEqual((len(default_payload["runs"]), len(default_payload["findings"])), (30, 50))

        narrow = self._cli(
            "poller", "detail", "limits", "--runs-limit", "2", "--findings-limit", "7", "--json"
        )
        self.assertEqual(narrow.returncode, 0, narrow.stderr)
        narrow_payload = json.loads(narrow.stdout)
        self.assertEqual((len(narrow_payload["runs"]), len(narrow_payload["findings"])), (2, 7))

        clamped = self._cli(
            "poller", "detail", "limits", "--runs-limit", "0", "--findings-limit", "-3", "--json"
        )
        self.assertEqual(clamped.returncode, 0, clamped.stderr)
        clamped_payload = json.loads(clamped.stdout)
        self.assertEqual((len(clamped_payload["runs"]), len(clamped_payload["findings"])), (1, 1))

        for payload in (default_payload, narrow_payload, clamped_payload):
            self.assertEqual(payload["poller"]["counts"]["total_findings"], 60)
            self.assertEqual(
                [r["id"] for r in payload["runs"]],
                sorted((r["id"] for r in payload["runs"]), reverse=True),
            )
            self.assertEqual(
                [(f["last_seen_at"], f["id"]) for f in payload["findings"]],
                sorted(((f["last_seen_at"], f["id"]) for f in payload["findings"]), reverse=True),
            )

        self.db.upsert_poller("limits-big", name="Limits Big", kind="external_observer", interval_sec=60, config={})
        for i in range(600):
            record_poller_heartbeat(
                self.db,
                "limits-big",
                summary=f"big-{i}",
                findings=[{"fingerprint": f"big-fp-{i}", "title": f"big finding {i}"}],
            )

        def _select_count(db: FleetDB) -> int:
            statements: list[str] = []

            def _trace(sql: str) -> None:
                statements.append(sql)

            db.conn.set_trace_callback(_trace)
            try:
                payload = build_poller_detail_payload(db, "limits")
                self.assertIsNotNone(payload)
            finally:
                db.conn.set_trace_callback(None)
            return sum(1 for sql in statements if sql.lstrip().upper().startswith("SELECT"))

        small_selects = _select_count(self.db)
        big_payload = build_poller_detail_payload(self.db, "limits-big")
        self.assertIsNotNone(big_payload)
        self.assertEqual((len(big_payload["runs"]), len(big_payload["findings"])), (30, 50))
        self.assertEqual(big_payload["poller"]["counts"]["total_findings"], 600)

        statements: list[str] = []

        def _trace_big(sql: str) -> None:
            statements.append(sql)

        self.db.conn.set_trace_callback(_trace_big)
        try:
            build_poller_detail_payload(self.db, "limits-big")
        finally:
            self.db.conn.set_trace_callback(None)
        big_selects = sum(1 for sql in statements if sql.lstrip().upper().startswith("SELECT"))
        self.assertEqual(small_selects, big_selects)

    def test_tc_s2_04_invalid_inputs_fail_and_normalize(self) -> None:
        self.db.upsert_poller("detail-ok", name="Detail OK", kind="external_observer", interval_sec=60, config={})

        missing = self._cli("poller", "detail", "Missing-QA", "--json")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("Poller not found: missing-qa", missing.stderr)
        self.assertEqual(missing.stdout.strip(), "")

        bad_id = self._cli("poller", "detail", "bad/id", "--json")
        self.assertNotEqual(bad_id.returncode, 0)
        self.assertIn("Invalid poller_id", bad_id.stderr)
        self.assertEqual(bad_id.stdout.strip(), "")

        bad_runs = self._cli("poller", "detail", "detail-ok", "--runs-limit", "nope", "--json")
        self.assertNotEqual(bad_runs.returncode, 0)
        self.assertIn("--runs-limit", bad_runs.stderr)
        self.assertEqual(bad_runs.stdout.strip(), "")

        bad_findings = self._cli("poller", "detail", "detail-ok", "--findings-limit", "nope", "--json")
        self.assertNotEqual(bad_findings.returncode, 0)
        self.assertIn("--findings-limit", bad_findings.stderr)
        self.assertEqual(bad_findings.stdout.strip(), "")

        fixed = self._cli("poller", "detail", "DETAIL-OK", "--json")
        self.assertEqual(fixed.returncode, 0, fixed.stderr)
        self.assertEqual(json.loads(fixed.stdout)["poller"]["id"], "detail-ok")

    def test_tc_s2_05_detail_redacts_sensitive_values_everywhere(self) -> None:
        port = self._start_server()
        base_token = "BASETOKEN-SENTINEL-9fd1"
        url_path_token = "sk-urltokenpath123456"
        nested_password = "NESTED-PASSWORD-SENTINEL-77aa"
        bearer_token = "BEARER-SENTINEL-55cc77dd"
        private_key = "PRIVATE-KEY-SENTINEL-11ee"
        anchor_api_key = "ANCHOR-API-KEY-SENTINEL-22ff"

        self._post(
            port,
            "/api/poller/save",
            self._save_external_observer(
                "secret-detail",
                name="Secret Detail",
                config={
                    "buglist_base_token": base_token,
                    "buglist_url": f"https://open.feishu.cn/base/{url_path_token}?table=tbl_keep_me",
                    "nested": {"password": nested_password},
                    "buglist_table_id": "tbl_keep_me",
                },
            ),
        )
        self._post(
            port,
            "/api/poller/heartbeat",
            {
                "id": "secret-detail",
                "status": "error",
                "summary": f"Authorization: Bearer {bearer_token}",
                "error": f"Bearer {bearer_token} rejected",
                "details": {"private_key": private_key, "phase": "probe"},
                "findings": [
                    {
                        "fingerprint": "secret-fp",
                        "title": "secret finding",
                        "anchor": {"api_key": anchor_api_key, "line_index": 4},
                    }
                ],
            },
        )

        cli_json = self._cli("poller", "detail", "secret-detail", "--json")
        self.assertEqual(cli_json.returncode, 0, cli_json.stderr)
        cli_text = self._cli("poller", "detail", "secret-detail")
        self.assertEqual(cli_text.returncode, 0, cli_text.stderr)
        _, http_payload = self._get(port, "/api/poller/detail?id=secret-detail")

        haystacks = {
            "http": json.dumps(http_payload, ensure_ascii=False),
            "cli_json": cli_json.stdout,
            "cli_text": cli_text.stdout,
            "cli_stderr": cli_json.stderr + cli_text.stderr,
        }
        for name, text in haystacks.items():
            for sentinel in (
                base_token,
                url_path_token,
                nested_password,
                bearer_token,
                private_key,
                anchor_api_key,
            ):
                self.assertNotIn(sentinel, text, f"{name} leaked {sentinel}")

        payload = json.loads(cli_json.stdout)
        config = payload["poller"]["config"]
        self.assertEqual(config["buglist_base_token"], "[REDACTED]")
        self.assertEqual(config["nested"]["password"], "[REDACTED]")
        self.assertEqual(config["buglist_table_id"], "tbl_keep_me")
        self.assertIn("[REDACTED]", config["buglist_url"])
        run = payload["runs"][0]
        self.assertEqual(run["details"]["private_key"], "[REDACTED]")
        self.assertEqual(run["details"]["phase"], "probe")
        self.assertEqual(payload["findings"][0]["anchor"]["api_key"], "[REDACTED]")
        self.assertEqual(payload["findings"][0]["anchor"]["line_index"], 4)
        self.assertNotIn(bearer_token, run["summary"])
        self.assertNotIn(bearer_token, run["error"])

    def test_tc_s2_06_detail_reads_are_side_effect_free(self) -> None:
        self.db.upsert_poller(
            "idle-detail", name="Idle Detail", kind="external_observer", interval_sec=60, config={}
        )

        def _snapshot() -> str:
            return json.dumps(
                {
                    "poller": self.db.get_poller("idle-detail"),
                    "runs": self.db.list_poller_runs("idle-detail", limit=1000),
                    "findings": self.db.list_poller_findings("idle-detail", limit=1000),
                },
                ensure_ascii=False,
                sort_keys=True,
            )

        initial = _snapshot()
        first_json = self._cli("poller", "detail", "idle-detail", "--json")
        self.assertEqual(first_json.returncode, 0, first_json.stderr)
        first_payload = json.loads(first_json.stdout)
        self.assertEqual(first_payload["runs"], [])
        self.assertEqual(first_payload["findings"], [])
        first_text = self._cli("poller", "detail", "idle-detail")
        self.assertEqual(first_text.returncode, 0, first_text.stderr)
        self.assertEqual(_snapshot(), initial)

        record_poller_heartbeat(self.db, "idle-detail", summary="post heartbeat summary")
        after_heartbeat = _snapshot()
        second_json = self._cli("poller", "detail", "idle-detail", "--json")
        self.assertEqual(second_json.returncode, 0, second_json.stderr)
        second_payload = json.loads(second_json.stdout)
        self.assertEqual(len(second_payload["runs"]), 1)
        self.assertEqual(second_payload["poller"]["last_summary"], "post heartbeat summary")
        second_text = self._cli("poller", "detail", "idle-detail")
        self.assertEqual(second_text.returncode, 0, second_text.stderr)
        self.assertIn("post heartbeat summary", second_text.stdout)
        self.assertEqual(_snapshot(), after_heartbeat)

    def test_tc03_cli_init_pair_idempotent_and_visible(self) -> None:
        init_args = (
            "poller",
            "init-sync-bug-monitor",
            "--env",
            "test",
            "--base-token",
            "base_tok",
            "--table-id",
            "tbl_1",
            "--view-id",
            "view_1",
            "--owner",
            "ou_owner",
            "--mode",
            "native",
            "--interval",
            "90",
        )
        first = self._cli(*init_args)
        self.assertEqual(first.returncode, 0, first.stderr)
        second = self._cli(*init_args)
        self.assertEqual(second.returncode, 0, second.stderr)

        listed = self._cli("poller", "list", "--json")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        data = json.loads(listed.stdout)
        self.assertTrue(data["ok"])
        self.assertEqual(len(data["pollers"]), 2)
        by_id = {p["id"]: p for p in data["pollers"]}
        self.assertEqual(set(by_id), {"game-server-sync-monitor", "feishu-buglist-watcher"})
        game = by_id["game-server-sync-monitor"]
        bug = by_id["feishu-buglist-watcher"]
        self.assertEqual(game["interval_sec"], 90)
        self.assertEqual(game["config"]["hmh_env"], "test")
        self.assertEqual(game["config"]["source"], "realm_errors")
        self.assertEqual(game["config"]["buglist_base_token"], "[REDACTED]")
        self.assertEqual(bug["config"]["mode"], "native")
        self.assertTrue(bug["config"]["only_sync_bugs"])
        self.assertEqual(bug["config"]["fleet_repo"], "CROSS")
        self.assertEqual(bug["config"]["fleet_priority"], "P1")
        self.assertEqual(bug["config"]["owner_open_id"], "ou_owner")
        for p in data["pollers"]:
            for key in ("id", "name", "kind", "status", "interval_sec", "config", "cursor", "counts", "recent_findings"):
                self.assertIn(key, p)

        port = self._start_server()
        _, api = self._get(port, "/api/pollers")
        self.assertTrue(api["ok"])
        self.assertEqual(api["summary"]["total"], 2)
        self.assertEqual({p["id"] for p in api["pollers"]}, {"game-server-sync-monitor", "feishu-buglist-watcher"})
        self.assertEqual({p["id"] for p in api["presets"]}, {"game-server-sync-monitor", "feishu-buglist-watcher"})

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
        self.assertIsNotNone(get_poller_handler("game_server_sync_monitor"))
        self.assertIsNotNone(get_poller_handler("feishu_buglist_watcher"))

        port = self._start_server()
        secret = "sk-" + "abcdefghijklmnop12345"
        self._post(
            port,
            "/api/poller/save",
            self._save_external_observer(
                config={
                    "api_key": secret,
                    "buglist_base_token": "base_secret_value",
                    "nested": {"password": "p@ssw0rd"},
                    "source": "realm_errors",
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
        self.assertEqual(poller["config"]["buglist_base_token"], "[REDACTED]")
        self.assertEqual(poller["config"]["nested"]["password"], "[REDACTED]")
        self.assertEqual(poller["config"]["source"], "realm_errors")
        self.assertEqual(poller["cursor"]["access_token"], "[REDACTED]")
        finding = next(f for f in detail["findings"] if f["fingerprint"] == "fp-secret-anchor")
        self.assertEqual(finding["anchor"]["api_key"], "[REDACTED]")
        self.assertIn("[REDACTED]", finding["anchor"]["note"])
        for run in detail["runs"]:
            self.assertNotIn(secret, json.dumps(run, ensure_ascii=False))


if __name__ == "__main__":
    unittest.main()
