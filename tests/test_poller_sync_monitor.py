"""Offline unit tests for the game-server sync monitor poller handler."""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from typing import Any, Callable
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.db import FleetDB
from herdr_fleet.pollers import run_poller_once
from herdr_fleet.poller_sync_monitor import (
    _compute_fingerprint,
    _sanitize_anchor,
    handle_game_server_sync_monitor,
)


def _proc(argv: list[str], payload: Any = None, *, rc: int = 0, raw: str | None = None, stderr: str = ""):
    stdout = raw if raw is not None else json.dumps(payload, ensure_ascii=False)
    return subprocess.CompletedProcess(argv, rc, stdout, stderr)


class CommandStub:
    def __init__(self, responder: Callable[[list[str]], Any]):
        self.responder = responder
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], timeout: float | None = None):
        self.calls.append(list(argv))
        result = self.responder(list(argv))
        if isinstance(result, subprocess.CompletedProcess):
            return result
        if isinstance(result, tuple):
            return _proc(argv, result[0], rc=result[1])
        return _proc(argv, result, rc=0)

    def count(self, needle: str) -> int:
        return sum(1 for call in self.calls if _has(call, needle))


def _has(argv: list[str], token: str) -> bool:
    return any(token in str(arg) for arg in argv)


class PollerSyncMonitorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.db = FleetDB(self.cfg.db_path)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def _poller(self, *, source: str = "realm_errors", cursor: dict[str, Any] | None = None, **overrides: Any) -> dict[str, Any]:
        config = {
            "hmh_bin": "hmh-test",
            "hmh_env": "test",
            "source": source,
            "lark_cli_bin": "lark-cli",
            "buglist_base_token": "base_test",
            "buglist_table_id": "tbl_test",
            "remote_dedup": True,
        }
        config.update(overrides)
        return self.db.upsert_poller(
            "sync-mon",
            kind="game_server_sync_monitor",
            config=config,
            cursor=cursor or {"last_seq": 0},
        )

    def _call(self, runner: CommandStub, *, dry_run: bool = False):
        poller = self.db.get_poller("sync-mon")
        assert poller is not None
        return handle_game_server_sync_monitor(
            self.cfg, self.db, poller, dry_run, cmd_runner=runner
        )

    def _persist(self, result) -> None:
        for draft in result.findings:
            self.db.upsert_poller_finding(
                "sync-mon",
                draft.fingerprint,
                source_key=draft.source_key,
                error_code=draft.error_code,
                game_id=draft.game_id,
                replica_id=draft.replica_id,
                title=draft.title,
                summary=draft.summary,
                anchor=draft.anchor,
                bug_record_id=draft.bug_record_id,
                bug_status=draft.bug_status,
                state=draft.state,
            )
        if result.new_cursor is not None:
            self.db.update_poller_cursor("sync-mon", result.new_cursor)

    @staticmethod
    def _error_event(
        *,
        seq: int = 12,
        code: str = "NET-SYNC-004",
        message: str = "NET-SYNC-004: terrain raster source could not be resolved",
        fingerprint: str = "",
    ) -> dict[str, Any]:
        return {
            "seq": seq,
            "event_id": f"err_{seq:016x}",
            "fingerprint": fingerprint,
            "occurred_at": "2026-12-10T10:00:00Z",
            "error_code": code,
            "category": "sync" if code.startswith("NET-SYNC") else "other",
            "severity": "fatal" if code in ("NET-SYNC-004", "FATAL-SIGSEGV") else "error",
            "message": message,
            "trigger": "runtime_crash",
            "anchor": {
                "game_id": "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
                "replica_id": "6355f06a-07bc-47c9-96d7-e8e8a4350e70",
                "container_id": "daytona-sbx-01",
                "storage_revision": 3,
                "dsl_hash": "a" * 64,
                "active_content_id": "b" * 64,
                "server_image": "registry.example.com/ange/ange-server@sha256:" + "c" * 64,
                "connected_players": 2,
                "exit_code": 1,
                "context_before": ["tick=1 world loading", "tick=2 player joined"],
                "context_after": ["tick=3 replicas draining", "tick=4 container stopped"],
            },
        }

    @classmethod
    def _errors_payload(
        cls,
        *,
        seq: int = 12,
        latest_seq: int | None = None,
        truncated: bool = False,
        event: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        events = [] if event is None and seq == 0 else [event or cls._error_event(seq=seq)]
        return {
            "ok": True,
            "env": "test",
            "data": {
                "latest_seq": seq if latest_seq is None else latest_seq,
                "truncated": truncated,
                "events": events,
            },
        }

    @classmethod
    def _status_payload(cls, *, server_image: str | None = None) -> dict[str, Any]:
        image = (
            "registry.example.com/ange/ange-server@sha256:" + "c" * 64
            if server_image is None
            else server_image
        )
        return {
            "ok": True,
            "env": "test",
            "data": {
                "active_replicas": [
                    {
                        "replica_id": "6355f06a-07bc-47c9-96d7-e8e8a4350e70",
                        "game_id": "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
                        "storage_revision": 3,
                        "dsl_hash": "a" * 64,
                        "active_content_id": "b" * 64,
                        "server_image": image,
                        "state": "ready",
                        "ready": True,
                        "connected_players": 2,
                        "server_endpoint": "10.0.0.10:20001",
                        "udp_port": 20001,
                        "uptime_secs": 120,
                    }
                ]
            },
        }

    @classmethod
    def _logs_payload(cls, lines: list[str], *, server_image: str | None = None) -> dict[str, Any]:
        image = (
            "registry.example.com/ange/ange-server@sha256:" + "c" * 64
            if server_image is None
            else server_image
        )
        return {
            "ok": True,
            "env": "test",
            "data": {
                "replica_id": "6355f06a-07bc-47c9-96d7-e8e8a4350e70",
                "game_id": "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
                "container_id": "daytona-sbx-01",
                "state": "ready",
                "server_image": image,
                "tail": 400,
                "truncated": False,
                "lines": lines,
            },
        }

    @classmethod
    def _errors_payload_events(
        cls, events: list[dict[str, Any]], *, latest_seq: int | None = None
    ) -> dict[str, Any]:
        resolved = (
            max((int(event.get("seq") or 0) for event in events), default=0)
            if latest_seq is None
            else latest_seq
        )
        return {
            "ok": True,
            "env": "test",
            "data": {"latest_seq": resolved, "truncated": False, "events": events},
        }

    @staticmethod
    def _upsert_fields(runner: CommandStub) -> list[dict[str, Any]]:
        return [
            json.loads(call[call.index("--json") + 1])
            for call in runner.calls
            if _has(call, "record-upsert")
        ]

    @staticmethod
    def _upsert_payload(record_id: str = "rec_sync_01") -> dict[str, Any]:
        return {"ok": True, "data": {"created": True, "record": {"record_id": record_id}}}

    @staticmethod
    def _record_list_empty() -> dict[str, Any]:
        return {"ok": True, "data": {"items": []}}

    def _standard_responder(self, *, upsert_payload: dict[str, Any] | None = None):
        def responder(argv: list[str]):
            if _has(argv, "record-list"):
                return self._record_list_empty()
            if _has(argv, "record-upsert"):
                return upsert_payload or self._upsert_payload()
            raise AssertionError(f"unexpected lark command: {argv}")

        return responder

    def test_realm_errors_main_path_creates_bug_and_advances_cursor(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)

        self.assertEqual(result.status, "ok")
        self.assertEqual(result.items_scanned, 1)
        self.assertEqual(result.items_matched, 1)
        self.assertEqual(result.actions_taken, 1)
        self.assertEqual(result.new_cursor["last_seq"], 12)
        self.assertEqual(runner.count("record-upsert"), 1)
        fields = json.loads(runner.calls[-1][runner.calls[-1].index("--json") + 1])
        self.assertIn("[NET-SYNC-004]", fields["描述"])
        self.assertIn("[sync-bug-fp:", fields["描述"])
        self.assertEqual(fields["状态"], "待修复")
        self.assertNotIn("负责人", fields)
        notes = fields["注释"]
        self.assertIn("error_code: NET-SYNC-004", notes)
        self.assertIn("daytona-sbx-01", notes)
        self.assertIn("context_before", notes)
        self.assertIn("tick=2 player joined", notes)
        self.assertIn("context_after", notes)
        self.assertIn("tick=3 replicas draining", notes)

    def test_realm_live_logs_extracts_anchor_context_and_deduplicates_second_scan(self) -> None:
        lines = [
            "Replica: 6355f06a-07bc-47c9-96d7-e8e8a4350e70 (game=..., state=ready)",
            "---",
            "tick=40 connection accepted",
            "tick=41 ownership handshake started",
            "NET-SYNC-003: ownership transfer failed for player 7",
            "tick=42 retrying ownership transfer",
            "tick=43 fallback host elected",
        ]

        def responder(argv: list[str]):
            if "realm" in argv and "status" in argv:
                return self._status_payload()
            if "realm" in argv and "logs" in argv:
                return self._logs_payload(lines)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_live_logs")
        first = self._call(runner)
        self.assertEqual(first.status, "ok")
        self.assertEqual(first.items_scanned, len(lines))
        self.assertEqual(first.items_matched, 1)
        self.assertEqual(first.actions_taken, 1)
        self.assertEqual(first.findings[0].error_code, "NET-SYNC-003")
        self.assertIn("tick=41 ownership handshake started", first.findings[0].anchor["context_before"])
        self.assertIn("tick=42 retrying ownership transfer", first.findings[0].anchor["context_after"])
        anchor = first.findings[0].anchor
        self.assertEqual(
            anchor["server_image"],
            "registry.example.com/ange/ange-server@sha256:" + "c" * 64,
        )
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, anchor)
        notes = self._upsert_fields(runner)[-1]["注释"]
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, notes)
        self.assertNotIn("10.0.0.10:20001", notes)
        self.assertEqual(runner.count("record-upsert"), 1)
        self._persist(first)

        second = self._call(runner)
        self.assertEqual(second.status, "ok")
        self.assertEqual(second.actions_taken, 0)
        self.assertEqual(second.details["deduped"], 1)
        self.assertEqual(runner.count("record-upsert"), 1)
        self._persist(second)
        finding = self.db.get_poller_finding("sync-mon", first.findings[0].fingerprint)
        self.assertIsNotNone(finding)
        self.assertGreaterEqual(finding["occurrence_count"], 2)

    def test_realm_live_logs_strips_privacy_keys_and_defaults_empty_image(self) -> None:
        lines = [
            "tick=40 connection accepted",
            '[ANGE-ERROR-ANCHOR] {"error_code": "NET-SYNC-003", "message": "ownership transfer failed", '
            '"connected_identities": ["open_id_1", "open_id_2"], '
            '"server_endpoint": "10.0.0.10:20001", "udp_port": 20001}',
            "tick=42 retrying ownership transfer",
        ]

        def responder(argv: list[str]):
            if "realm" in argv and "status" in argv:
                return self._status_payload(server_image="")
            if "realm" in argv and "logs" in argv:
                return self._logs_payload(lines, server_image="")
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_live_logs")
        result = self._call(runner)

        self.assertEqual(result.status, "ok")
        self.assertEqual(result.actions_taken, 1)
        anchor = result.findings[0].anchor
        self.assertEqual(anchor["server_image"], "unknown")
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, anchor)
            self.assertNotIn(key, json.dumps(anchor, ensure_ascii=False))
        fields = self._upsert_fields(runner)[-1]
        notes = fields["注释"]
        self.assertIn("server_image: unknown", notes)
        for leaked in ("connected_identities", "server_endpoint", "udp_port", "open_id_1", "10.0.0.10:20001"):
            self.assertNotIn(leaked, notes)

    def test_realm_errors_strips_legacy_privacy_fields_and_normalizes_image(self) -> None:
        event_unknown = self._error_event(seq=11)
        event_unknown["anchor"]["server_image"] = "unknown"
        event_legacy = self._error_event(
            seq=12,
            code="NET-HOST-001",
            message="NET-HOST-001: host bind failed",
        )
        event_legacy["anchor"]["server_image"] = ""
        event_legacy["anchor"]["connected_identities"] = ["open_id_1"]
        event_legacy["anchor"]["server_endpoint"] = "10.0.0.10:20001"
        event_legacy["anchor"]["udp_port"] = 20001

        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload_events([event_unknown, event_legacy], latest_seq=12)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)

        self.assertEqual(result.status, "ok")
        self.assertEqual(result.new_cursor["last_seq"], 12)
        self.assertEqual(len(result.findings), 2)
        for draft in result.findings:
            self.assertEqual(draft.anchor["server_image"], "unknown")
            for key in ("connected_identities", "server_endpoint", "udp_port"):
                self.assertNotIn(key, draft.anchor)

        self._persist(result)
        findings = self.db.list_poller_findings("sync-mon")
        self.assertEqual(len(findings), 2)
        for finding in findings:
            self.assertEqual(finding["anchor"]["server_image"], "unknown")
            for key in ("connected_identities", "server_endpoint", "udp_port"):
                self.assertNotIn(key, finding["anchor"])

        notes_list = [fields["注释"] for fields in self._upsert_fields(runner)]
        self.assertEqual(len(notes_list), 2)
        for notes in notes_list:
            self.assertIn("server_image: unknown", notes)
            for leaked in ("connected_identities", "server_endpoint", "udp_port", "open_id_1", "10.0.0.10:20001"):
                self.assertNotIn(leaked, notes)

    def test_realm_errors_blank_or_missing_server_image_becomes_unknown(self) -> None:
        blank = self._error_event(seq=3, code="NET-SYNC-004")
        blank["anchor"]["server_image"] = "   "
        missing = self._error_event(
            seq=4,
            code="NET-IN-001",
            message="NET-IN-001: inbound frame invalid",
        )
        missing["anchor"].pop("server_image", None)

        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload_events([blank, missing], latest_seq=4)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)

        self.assertEqual(result.status, "ok")
        self.assertEqual(result.new_cursor["last_seq"], 4)
        for draft in result.findings:
            self.assertEqual(draft.anchor["server_image"], "unknown")
        for notes in (fields["注释"] for fields in self._upsert_fields(runner)):
            self.assertIn("server_image: unknown", notes)

    def test_realm_errors_dedup_keeps_sanitized_anchor(self) -> None:
        event = self._error_event(seq=12)
        event["anchor"]["server_image"] = ""
        event["anchor"]["connected_identities"] = ["open_id_1"]
        event["anchor"]["server_endpoint"] = "10.0.0.10:20001"
        event["anchor"]["udp_port"] = 20001

        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12, event=event)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        first = self._call(runner)
        self.assertEqual(first.actions_taken, 1)
        self._persist(first)

        second = self._call(runner)
        self.assertEqual(second.status, "ok")
        self.assertEqual(second.actions_taken, 0)
        self.assertEqual(second.details["deduped"], 1)
        self._persist(second)

        self.assertEqual(runner.count("record-upsert"), 1)
        finding = self.db.get_poller_finding("sync-mon", first.findings[0].fingerprint)
        self.assertIsNotNone(finding)
        self.assertEqual(finding["anchor"]["server_image"], "unknown")
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, finding["anchor"])

    def test_sanitize_anchor_strips_keys_and_normalizes_image(self) -> None:
        original = {
            "server_image": "   ",
            "connected_identities": [{"open_id": "ou_x"}],
            "server_endpoint": "10.0.0.10:20001",
            "udp_port": 20001,
            "game_id": "game-1",
        }
        cleaned = _sanitize_anchor(original)

        self.assertEqual(cleaned["server_image"], "unknown")
        self.assertEqual(cleaned["game_id"], "game-1")
        for key in ("connected_identities", "server_endpoint", "udp_port"):
            self.assertNotIn(key, cleaned)
        self.assertIn("connected_identities", original)
        self.assertEqual(original["server_image"], "   ")
        self.assertEqual(_sanitize_anchor({})["server_image"], "unknown")
        self.assertEqual(
            _sanitize_anchor({"server_image": "registry/x@sha256:abc"})["server_image"],
            "registry/x@sha256:abc",
        )

    def test_dedup_window_counts_duplicate_without_second_bug(self) -> None:
        first_event = self._error_event(seq=12)
        second_event = self._error_event(seq=13)

        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                since = argv[argv.index("--since-seq") + 1]
                if since == "12":
                    return self._errors_payload(seq=13, event=second_event)
                return self._errors_payload(seq=12, event=first_event)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        first = self._call(runner)
        self.assertEqual(first.actions_taken, 1)
        self._persist(first)

        second = self._call(runner)
        self.assertEqual(second.status, "ok")
        self.assertEqual(second.actions_taken, 0)
        self.assertEqual(second.details["deduped"], 1)
        self.assertEqual(second.new_cursor["last_seq"], 13)
        self.assertEqual(runner.count("record-upsert"), 1)

    def test_hmh_auth_required_does_not_advance_cursor(self) -> None:
        def responder(argv: list[str]):
            return _proc(argv, None, rc=3, raw="", stderr="session_expired: please login")

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "auth_required")
        self.assertIn("auth login", result.error)
        self.assertIsNone(result.new_cursor)
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_dry_run_does_not_write_feishu_or_cursor(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            raise AssertionError("dry_run must not call lark-cli")

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner, dry_run=True)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.actions_taken, 0)
        self.assertEqual(result.new_cursor["last_seq"], 12)
        self.assertEqual(len(result.findings), 1)
        self.assertEqual(runner.calls, [runner.calls[0]])
        self.assertNotIn("lark-cli", runner.calls[0])
        self.assertIsNone(self.db.get_poller_finding("sync-mon", result.findings[0].fingerprint))
        self.assertEqual(self.db.get_poller("sync-mon")["cursor"]["last_seq"], 0)

    def test_sensitive_tokens_are_redacted_in_bug_payload(self) -> None:
        secret_msg = (
            "NET-SYNC-004: connect failed "
            "https://oss.example.com/bucket?Signature=rawsig123 "
            "Authorization: Bearer " + "sk-" + "1234567890abcdef password=hunter2"
        )

        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12, event=self._error_event(seq=12, message=secret_msg))
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        payload_text = runner.calls[-1][runner.calls[-1].index("--json") + 1]
        self.assertNotIn("rawsig123", payload_text)
        self.assertNotIn("sk-" + "1234567890abcdef", payload_text)
        self.assertNotIn("hunter2", payload_text)
        self.assertIn("REDACTED", payload_text)

    def test_realm_errors_404_returns_deployment_guidance(self) -> None:
        def responder(argv: list[str]):
            return _proc(
                argv,
                {"ok": False, "error": {"code": "not_found", "message": "目标资源不存在"}},
                rc=4,
            )

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "error")
        self.assertIn("/admin/v1/realm/error-events", result.error)
        self.assertIn("realm_live_logs", result.error)
        self.assertIsNone(result.new_cursor)
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_lark_auth_failure_is_fail_closed(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            if _has(argv, "record-list"):
                return self._record_list_empty()
            return _proc(
                argv,
                {"ok": False, "error": {"code": "unauthorized", "message": "token expired"}},
                rc=1,
            )

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "auth_required")
        self.assertIn("lark-cli auth login", result.error)
        self.assertIsNone(result.new_cursor)

    def test_live_logs_normal_banners_are_not_reported(self) -> None:
        lines = [
            "NET-PRODUCT-READY: ange-server ready",
            "NET-PRODUCT-ACTIVE: session active",
            "[CONTENT-READY] pack mounted",
        ]

        def responder(argv: list[str]):
            if "realm" in argv and "status" in argv:
                return self._status_payload()
            if "realm" in argv and "logs" in argv:
                return self._logs_payload(lines)
            raise AssertionError("normal banners must not call lark-cli")

        runner = CommandStub(responder)
        self._poller(source="realm_live_logs")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.items_scanned, len(lines))
        self.assertEqual(result.items_matched, 0)
        self.assertEqual(result.actions_taken, 0)
        self.assertIsNotNone(result.new_cursor)
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_fingerprint_normalizes_volatile_noise_and_batches_duplicates(self) -> None:
        lines = [
            "NET-SYNC-004: resolve failed [connection=1] tick=12 entity=99 port=20001 addr=0xdeadbeef",
            "NET-SYNC-004: resolve failed [connection=2] tick=98 entity=7 port=20099 addr=0xfeedface",
        ]
        fp1 = _compute_fingerprint(
            "NET-SYNC-004",
            "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
            "a" * 64,
            lines[0],
        )
        fp2 = _compute_fingerprint(
            "NET-SYNC-004",
            "c6165c27-eaaf-41c3-a942-dfcf01b8c593",
            "a" * 64,
            lines[1],
        )
        self.assertEqual(fp1, fp2)

        def responder(argv: list[str]):
            if "realm" in argv and "status" in argv:
                return self._status_payload()
            if "realm" in argv and "logs" in argv:
                return self._logs_payload(lines)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_live_logs")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.items_matched, 2)
        self.assertEqual(result.details["duplicates_in_batch"], 1)
        self.assertEqual(runner.count("record-upsert"), 1)

    def test_remote_marker_prevents_duplicate_bug_after_local_state_loss(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            if _has(argv, "record-list"):
                filter_json = argv[argv.index("--filter-json") + 1]
                marker = re.search(r"\[sync-bug-fp:[0-9a-f]+\]", filter_json)
                assert marker is not None
                return {
                    "ok": True,
                    "data": {
                        "items": [
                            {
                                "record_id": "rec_existing",
                                "fields": {"描述": marker.group(0)},
                            }
                        ]
                    },
                }
            raise AssertionError("record-upsert must not be called when remote marker exists")

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.actions_taken, 0)
        self.assertEqual(result.details["remote_deduped"], 1)
        self.assertEqual(result.findings[0].bug_record_id, "rec_existing")
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_empty_events_align_cursor_to_latest_seq(self) -> None:
        def responder(argv: list[str]):
            return self._errors_payload(seq=0, latest_seq=42)

        runner = CommandStub(responder)
        self._poller(source="realm_errors", cursor={"last_seq": 0})
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.new_cursor["last_seq"], 42)
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_empty_truncated_response_does_not_skip_unfetched_events(self) -> None:
        def responder(argv: list[str]):
            return self._errors_payload(seq=0, latest_seq=99, truncated=True)

        runner = CommandStub(responder)
        self._poller(source="realm_errors", cursor={"last_seq": 5})
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.new_cursor["last_seq"], 5)

    def test_fatal_signal_live_log_is_parsed_and_published(self) -> None:
        lines = [
            "tick=100 running",
            "[ange_dedicated] fatal signal SIGSEGV, backtrace (12 frames):",
            "frame 0: ange::net::sync::apply_snapshot",
            "frame 1: main",
        ]

        def responder(argv: list[str]):
            if "realm" in argv and "status" in argv:
                return self._status_payload()
            if "realm" in argv and "logs" in argv:
                return self._logs_payload(lines)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_live_logs")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.actions_taken, 1)
        self.assertEqual(result.findings[0].error_code, "FATAL-SIGSEGV")
        fields = json.loads(runner.calls[-1][runner.calls[-1].index("--json") + 1])
        self.assertIn("fatal signal SIGSEGV", fields["注释"])
        self.assertIn("frame 0: ange::net::sync::apply_snapshot", fields["注释"])

    def test_unwatched_error_code_is_skipped_without_blocking_cursor(self) -> None:
        event = self._error_event(
            seq=7,
            code="CONTENT-006",
            message="CONTENT-006: pack digest mismatch",
        )

        def responder(argv: list[str]):
            return self._errors_payload(seq=7, event=event)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        result = self._call(runner)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.items_matched, 0)
        self.assertEqual(result.new_cursor["last_seq"], 7)
        self.assertEqual(runner.count("record-upsert"), 0)

    def test_missing_buglist_config_fails_closed(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            raise AssertionError("lark-cli must not be called without buglist config")

        runner = CommandStub(responder)
        self._poller(source="realm_errors", buglist_base_token="", buglist_table_id="")
        result = self._call(runner)
        self.assertEqual(result.status, "error")
        self.assertIn("buglist_base_token", result.error)
        self.assertIn("buglist_table_id", result.error)
        self.assertIsNone(result.new_cursor)

    def test_engine_integration_persists_cursor_and_finding_once(self) -> None:
        def responder(argv: list[str]):
            if "realm" in argv and "errors" in argv:
                return self._errors_payload(seq=12)
            return self._standard_responder()(argv)

        runner = CommandStub(responder)
        self._poller(source="realm_errors")
        with patch("herdr_fleet.poller_sync_monitor._default_cmd_runner", runner):
            result = run_poller_once(self.cfg, self.db, "sync-mon")

        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["new_findings"], 1)
        poller = self.db.get_poller("sync-mon")
        self.assertEqual(poller["cursor"]["last_seq"], 12)
        findings = self.db.list_poller_findings("sync-mon")
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["state"], "bug_created")
        self.assertEqual(findings[0]["bug_record_id"], "rec_sync_01")
        self.assertEqual(findings[0]["occurrence_count"], 1)


if __name__ == "__main__":
    unittest.main()
