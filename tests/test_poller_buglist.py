"""Unit + engine integration tests for the Feishu Bug List watcher poller."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.db import FleetDB
from herdr_fleet import poller_buglist
from herdr_fleet.poller_buglist import handle_feishu_buglist_watcher
from herdr_fleet.pollers import run_poller_once

POLLER_ID = "bugwatch"


def _proc(payload: dict, returncode: int = 0, stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(
        args=["lark-cli"],
        returncode=returncode,
        stdout=json.dumps(payload, ensure_ascii=False),
        stderr=stderr,
    )


def _flag_value(argv: list[str], flag: str) -> str:
    if flag not in argv:
        return ""
    idx = argv.index(flag)
    if idx + 1 >= len(argv):
        return ""
    return argv[idx + 1]


def _ok(data: dict | None = None) -> dict:
    return {"ok": True, "identity": "user", "data": data or {}}


def _err(code: int, message: str, *, subtype: str = "unknown") -> dict:
    return {
        "ok": False,
        "identity": "user",
        "error": {"type": "api", "subtype": subtype, "code": code, "message": message},
    }


class FakeLarkRunner:
    """In-memory Feishu Bug List that records every lark-cli invocation."""

    def __init__(self, records: dict[str, dict] | None = None) -> None:
        self.records = records or {}
        self.calls: list[list[str]] = []
        self.write_calls: list[tuple[str, dict]] = []
        self.wiki_nodes: dict[str, dict] = {}
        self.list_error: dict | None = None
        self.fail_next_status_upsert = False
        self.list_missing_comment = False
        self.output_format = "items"

    def _matrix_payload(self, items: list[dict]) -> dict:
        names = ["描述", "注释", "负责人", "状态"]
        rows: list[list] = []
        for item in items:
            fields = item["fields"]
            row: list = []
            for name in names:
                value = fields.get(name)
                if name in ("描述", "注释"):
                    row.append(value if value not in ("",) else None)
                elif name == "状态":
                    row.append([value] if value else [])
                else:
                    row.append(value if value is not None else [])
            rows.append(row)
        return {
            "fields": names,
            "record_id_list": [item["record_id"] for item in items],
            "data": rows,
            "has_more": False,
        }

    def __call__(self, argv: list[str], *, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        if "+record-list" in argv:
            if self.list_error is not None:
                return _proc(self.list_error, returncode=0)
            items = [
                {"record_id": rid, "fields": dict(fields)}
                for rid, fields in self.records.items()
            ]
            if self.output_format == "matrix":
                return _proc(_ok(self._matrix_payload(items)))
            offset = int(_flag_value(argv, "--offset") or 0)
            limit = int(_flag_value(argv, "--limit") or len(items) or 1)
            page = items[offset : offset + limit]
            has_more = offset + len(page) < len(items)
            return _proc(_ok({"items": page, "has_more": has_more}))
        if "+record-get" in argv:
            rid = _flag_value(argv, "--record-id")
            if rid not in self.records:
                return _proc(_err(91402, "NOTEXIST", subtype="record"))
            fields = dict(self.records[rid])
            if self.list_missing_comment:
                fields.pop("注释", None)
            if self.output_format == "matrix":
                return _proc(_ok(self._matrix_payload([{"record_id": rid, "fields": fields}])))
            return _proc(_ok({"record": {"record_id": rid, "fields": fields}}))
        if "+record-upsert" in argv:
            rid = _flag_value(argv, "--record-id")
            payload = json.loads(_flag_value(argv, "--json") or "{}")
            if self.fail_next_status_upsert and "状态" in payload:
                self.fail_next_status_upsert = False
                return _proc(_err(1254291, "internal transient error", subtype="internal"))
            self.write_calls.append((rid, payload))
            self.records.setdefault(rid, {}).update(payload)
            return _proc(_ok({"record": {"record_id": rid, "fields": dict(self.records[rid])}}))
        if "wiki" in argv and "get_node" in argv:
            params = json.loads(_flag_value(argv, "--params") or "{}")
            token = str(params.get("token") or "")
            payload = self.wiki_nodes.get(token)
            if payload is None:
                return _proc(_err(91402, f"node {token} not found", subtype="node"))
            return _proc(payload)
        raise AssertionError(f"unexpected lark-cli invocation: {argv}")

    def write_args(self) -> list[list[str]]:
        return [call for call in self.calls if "+record-upsert" in call]


class FakeSubmit:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def __call__(
        self,
        cfg,
        db,
        client,
        *,
        title: str,
        description: str,
        repo: str,
        priority: str,
        dedup_key: str,
        async_planner: bool = True,
    ) -> dict:
        self.calls.append(
            {
                "title": title,
                "description": description,
                "repo": repo,
                "priority": priority,
                "dedup_key": dedup_key,
            }
        )
        existing = db.find_recent_duplicate_task(
            title=title,
            repo=repo,
            description=description,
            dedup_key=dedup_key,
            window_sec=0,
        )
        if existing:
            return {**existing, "_deduplicated": True}
        return db.create_task(
            title=title,
            repo=repo,
            description=description,
            dedup_key=dedup_key,
            priority=priority,
            status="planning",
        )


class FakeMergePush:
    def __init__(self, db_getter, *, create_subtask: bool = True) -> None:
        self._db_getter = db_getter
        self.create_subtask = create_subtask
        self.calls: list[str] = []

    def __call__(
        self,
        cfg,
        db,
        client,
        task_id: str,
        *,
        repo_name: str,
        target_branch: str,
        note: str,
        focus: bool = False,
    ) -> dict:
        self.calls.append(task_id)
        if self.create_subtask:
            sid = db.next_merge_push_id(task_id)
            db.upsert_subtask(
                sid,
                task_id,
                "合并推送 ANGE → main",
                "ANGE",
                base_branch=target_branch,
                subtask_kind="merge_push",
                prompt=note,
            )
        return {"ok": True}


class BuglistPollerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.cfg = load_config(
            config_path=self.tmp_path / "config.toml",
            state_dir=self.tmp_path / "state",
        )
        self.cfg.guard.enabled = False
        self.cfg.worktree_root = self.tmp_path / "worktrees"
        self.db = FleetDB(self.cfg.db_path)
        self.addCleanup(self.db.close)
        self.addCleanup(self.tmp.cleanup)

    def make_poller(self, poller_id: str = POLLER_ID, **overrides) -> dict:
        config = {
            "mode": "native",
            "lark_cli_bin": "lark-cli",
            "lark_as": "user",
            "buglist_base_token": "bascn_test",
            "buglist_table_id": "tbl_test",
            "owner_open_id": "ou_self",
            "owner_git_email": "",
            "owner_github_handle": "@ds19970106",
            "owner_repos": [],
            "fleet_repo": "CROSS",
            "fleet_priority": "P1",
            "fleet_target_branch": "main",
            "auto_merge_push": False,
            "feishu_agent_db_glob": str(self.tmp_path / "missing-bugs-*.sqlite3"),
        }
        config.update(overrides)
        return self.db.upsert_poller(
            poller_id,
            "Feishu Bug Watcher",
            "feishu_buglist_watcher",
            config=config,
            interval_sec=60,
        )

    def bug(self, rid: str, **fields) -> dict:
        base = {
            "描述": "",
            "注释": "",
            "负责人": [],
            "状态": "待修复",
        }
        base.update(fields)
        return {rid: base}

    def run_handler(
        self, poller: dict, runner, submit, *, merge_push=None, dry_run=False, poller_id=POLLER_ID
    ):
        return handle_feishu_buglist_watcher(
            self.cfg,
            self.db,
            poller,
            dry_run,
            cmd_runner=runner,
            herdr_client=object(),
            submit_fn=submit,
            merge_push_fn=merge_push or FakeMergePush(lambda: self.db),
        )

    def run_engine_tick(
        self,
        poller: dict,
        runner,
        submit,
        *,
        merge_push=None,
        dry_run=False,
        poller_id=POLLER_ID,
    ):
        merged = merge_push or FakeMergePush(lambda: self.db)
        with (
            mock.patch.object(poller_buglist, "_default_cmd_runner", runner),
            mock.patch.object(poller_buglist, "_default_submit_fn", submit),
            mock.patch.object(poller_buglist, "_default_merge_push_fn", merged),
            mock.patch.object(poller_buglist, "_resolve_client", lambda cfg, client: object()),
        ):
            return run_poller_once(self.cfg, self.db, poller_id, dry_run=dry_run)

    # TC-01
    def test_native_full_closure_claim_dispatch_fix_and_write_back(self) -> None:
        self.make_poller()
        rid = "rec_sync_004"
        runner = FakeLarkRunner(
            self.bug(
                rid,
                描述="NET-SYNC-004 房间同步卡死后客户端掉线 [sync-bug-fp:abc123]",
                注释="[sync-bug-fp:abc123] 原始锚点日志\nserver tick timeout",
            )
        )
        submit = FakeSubmit()

        first = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(first["ok"], first)
        self.assertEqual(len(runner.write_calls), 2)
        self.assertEqual(runner.write_calls[0], (rid, {"负责人": [{"id": "ou_self"}]}))
        self.assertEqual(
            runner.write_calls[1],
            (rid, {"负责人": [{"id": "ou_self"}], "状态": "修复中"}),
        )
        self.assertEqual(len(submit.calls), 1)
        self.assertEqual(submit.calls[0]["dedup_key"], f"bug:{rid}")
        self.assertEqual(submit.calls[0]["repo"], "CROSS")
        self.assertEqual(submit.calls[0]["priority"], "P1")
        self.assertIn("NET-SYNC-004", submit.calls[0]["description"])
        self.assertIn("原始锚点日志", submit.calls[0]["description"])
        self.assertIn("彻底修复根因", submit.calls[0]["description"])

        tasks = self.db.list_tasks()
        self.assertEqual(len(tasks), 1)
        task = tasks[0]
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertIsNotNone(finding)
        self.assertEqual(finding["state"], "fixing")
        self.assertEqual(finding["bug_status"], "修复中")
        self.assertEqual(finding["fleet_task_id"], task["id"])

        self.db.update_task(task["id"], status="done")
        second = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(second["ok"], second)
        self.assertEqual(len(runner.write_calls), 3)
        final_rid, final_fields = runner.write_calls[-1]
        self.assertEqual(final_rid, rid)
        self.assertEqual(final_fields["状态"], "已修复")
        self.assertTrue(final_fields["注释"].startswith("[sync-bug-fp:abc123] 原始锚点日志"))
        self.assertIn(f"[Fleet {task['id']}]", final_fields["注释"])
        self.assertEqual(final_fields["注释"].count(f"[Fleet {task['id']}]"), 1)

        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixed")
        self.assertEqual(finding["bug_status"], "已修复")
        self.assertEqual(len(submit.calls), 1)

    # TC-R1
    def test_base_v3_matrix_format_full_closure(self) -> None:
        self.make_poller()
        rid = "rec_v3_1"
        runner = FakeLarkRunner(
            self.bug(
                rid,
                描述="NET-900 联机同步二维矩阵 [sync-bug-fp:v3]",
                注释="原始矩阵注释\n[FATAL-realm] tick timeout",
            )
        )
        runner.output_format = "matrix"
        submit = FakeSubmit()

        first = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(first["ok"], first)
        self.assertEqual(
            runner.write_calls[0], (rid, {"负责人": [{"id": "ou_self"}]})
        )
        self.assertEqual(
            runner.write_calls[1],
            (rid, {"负责人": [{"id": "ou_self"}], "状态": "修复中"}),
        )
        self.assertEqual(len(submit.calls), 1)
        self.assertEqual(submit.calls[0]["dedup_key"], f"bug:{rid}")
        task = self.db.list_tasks()[0]
        self.assertEqual(
            self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")["state"], "fixing"
        )

        self.db.update_task(task["id"], status="done")
        second = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(second["ok"], second)
        self.assertEqual(len(runner.write_calls), 3)
        fields = runner.write_calls[-1][1]
        self.assertEqual(fields["状态"], "已修复")
        self.assertTrue(fields["注释"].startswith("原始矩阵注释\n[FATAL-realm] tick timeout"))
        self.assertIn(f"[Fleet {task['id']}]", fields["注释"])
        self.assertEqual(
            self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")["state"], "fixed"
        )

    # TC-R2
    def test_self_assigned_bug_skips_ownership_gate(self) -> None:
        self.make_poller(auto_claim_sync_bugs=False, owner_github_handle="", owner_git_email="")
        self.cfg.repos.clear()
        rid = "rec_self"
        runner = FakeLarkRunner(
            self.bug(
                rid,
                描述="联机同步异常，已由本人接单",
                负责人=[{"id": "ou_self", "name": "本人"}],
            )
        )
        submit = FakeSubmit()
        result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(runner.write_calls), 1)
        self.assertEqual(runner.write_calls[0][1]["状态"], "修复中")
        self.assertEqual(len(submit.calls), 1)
        self.assertEqual(submit.calls[0]["dedup_key"], f"bug:{rid}")
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixing")
        self.assertNotEqual(finding["state"], "ignored")

    # TC-02
    def test_skip_bugs_assigned_to_others_and_non_sync_bugs(self) -> None:
        self.make_poller()
        runner = FakeLarkRunner(
            {
                "rec_other": {
                    "描述": "NET-500 联机同步异常",
                    "注释": "",
                    "负责人": [{"id": "ou_other", "name": "队友"}],
                    "状态": "待修复",
                },
                "rec_art": {
                    "描述": "角色皮肤贴图颜色偏暗",
                    "注释": "",
                    "负责人": [],
                    "状态": "待修复",
                },
            }
        )
        submit = FakeSubmit()
        result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertEqual(result.status, "ok")
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        self.assertEqual(result.findings, [])
        self.assertEqual(self.db.list_poller_findings(POLLER_ID), [])

    # TC-03
    def test_failed_blocked_cancelled_tasks_never_mark_bug_fixed(self) -> None:
        self.make_poller()
        rid = "rec_fault"
        for status in ("failed", "blocked", "cancelled"):
            with self.subTest(status=status):
                task = self.db.create_task(f"fix {status}", "CROSS", status=status)
                self.db.upsert_poller_finding(
                    POLLER_ID,
                    f"bug:{rid}",
                    title="联机同步 Bug",
                    bug_record_id=rid,
                    bug_status="修复中",
                    fleet_task_id=task["id"],
                    state="fixing",
                )
                runner = FakeLarkRunner(self.bug(rid, 描述="联机同步异常", 状态="修复中"))
                submit = FakeSubmit()
                result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
                self.assertTrue(result["ok"], result)
                self.assertEqual(runner.write_calls, [])
                self.assertEqual(submit.calls, [])
                finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
                self.assertEqual(finding["state"], "fixing")
                self.assertNotEqual(finding["state"], "fixed")
                self.assertIn(status, finding["summary"])

    # TC-04
    def test_cooperate_mode_reads_sqlite_without_any_writes(self) -> None:
        db_path = self.tmp_path / "bugs-local.sqlite3"
        conn = sqlite3.connect(db_path)
        conn.executescript(
            """
            CREATE TABLE notices (
                mid TEXT PRIMARY KEY, author TEXT, description TEXT, rid TEXT UNIQUE,
                phase TEXT, report TEXT, fleet_task_id TEXT, alert_tag TEXT
            );
            """
        )
        conn.execute(
            "INSERT INTO notices VALUES ('m1','u1','联机同步 bug 一','rec_1','fleet_running','','T101','')"
        )
        conn.execute(
            "INSERT INTO notices VALUES ('m2','u2','联机同步 bug 二','rec_2','done','修复完成','T102','')"
        )
        conn.commit()
        conn.close()
        self.db.create_task("cooperate running", "CROSS", task_id="T101", status="running")
        self.db.create_task("cooperate done", "CROSS", task_id="T102", status="done")
        before = hashlib.sha256(db_path.read_bytes()).hexdigest()

        poller = self.make_poller(mode="cooperate", feishu_agent_db_glob=str(db_path))

        def forbidden(*_args, **_kwargs):
            raise AssertionError("cooperate mode must not call lark-cli or submit tasks")

        result = handle_feishu_buglist_watcher(
            self.cfg,
            self.db,
            poller,
            False,
            cmd_runner=forbidden,
            submit_fn=forbidden,
            merge_push_fn=forbidden,
        )
        self.assertEqual(result.status, "ok", result)
        by_rid = {f.bug_record_id: f for f in result.findings}
        self.assertEqual(by_rid["rec_1"].state, "fixing")
        self.assertEqual(by_rid["rec_1"].fleet_task_id, "T101")
        self.assertEqual(by_rid["rec_2"].state, "fixed")
        self.assertEqual(by_rid["rec_2"].fleet_task_id, "T102")
        after = hashlib.sha256(db_path.read_bytes()).hexdigest()
        self.assertEqual(before, after)

    # TC-05
    def test_dry_run_performs_zero_writes(self) -> None:
        self.make_poller()
        rid = "rec_dry"
        runner = FakeLarkRunner(self.bug(rid, 描述="联机同步 dry run bug"))
        submit = FakeSubmit()
        result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit, dry_run=True)
        self.assertEqual(result.status, "ok")
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        self.assertEqual(len(result.findings), 1)
        self.assertEqual(result.findings[0].state, "detected")
        self.assertIn("dry-run", result.findings[0].summary)
        self.assertEqual(self.db.list_poller_findings(POLLER_ID), [])

    # TC-06
    def test_auth_failure_returns_auth_required_without_bug_writes(self) -> None:
        self.make_poller()
        rid = "rec_auth"
        task = self.db.create_task("done fix", "CROSS", status="done")
        self.db.upsert_poller_finding(
            POLLER_ID,
            f"bug:{rid}",
            bug_record_id=rid,
            bug_status="修复中",
            fleet_task_id=task["id"],
            state="fixing",
            title="联机同步",
        )
        runner = FakeLarkRunner(self.bug(rid, 描述="联机同步", 注释="old"))
        runner.list_error = _err(99991663, "invalid access token", subtype="auth")
        submit = FakeSubmit()
        result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertEqual(result.status, "auth_required", result)
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixing")
        self.assertIn("99991663", result.error)

    # TC-07
    def test_dispatch_is_idempotent_and_recovers_when_status_upsert_fails(self) -> None:
        self.make_poller()
        rid = "rec_retry"
        runner = FakeLarkRunner(
            self.bug(rid, 描述="NET-700 联机同步超时 [sync-bug-fp:retry]")
        )
        runner.fail_next_status_upsert = True
        submit = FakeSubmit()

        first = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertFalse(first["ok"], first)
        self.assertEqual(len(submit.calls), 1)
        self.assertEqual(len(self.db.list_tasks()), 1)
        first_task_id = self.db.list_tasks()[0]["id"]
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "error")
        self.assertEqual(runner.records[rid]["状态"], "待修复")

        second = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(second["ok"], second)
        self.assertEqual(len(submit.calls), 2)
        self.assertEqual(len(self.db.list_tasks()), 1)
        tasks = self.db.list_tasks()
        self.assertEqual(tasks[0]["id"], first_task_id)
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixing")
        self.assertEqual(finding["fleet_task_id"], first_task_id)
        self.assertEqual(runner.records[rid]["状态"], "修复中")

    # TC-08
    def test_auto_merge_push_waits_for_merge_subtasks_before_fixing(self) -> None:
        self.make_poller(auto_merge_push=True)
        rid = "rec_merge"
        task = self.db.create_task("merge fix", "CROSS", status="done")
        self.db.upsert_poller_finding(
            POLLER_ID,
            f"bug:{rid}",
            bug_record_id=rid,
            bug_status="修复中",
            fleet_task_id=task["id"],
            state="fixing",
            title="联机同步",
            summary="已派发",
        )
        runner = FakeLarkRunner(self.bug(rid, 描述="联机同步", 注释="原始注释", 状态="修复中"))
        submit = FakeSubmit()
        merge_push = FakeMergePush(lambda: self.db, create_subtask=True)

        first = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit, merge_push=merge_push)
        self.assertTrue(first["ok"], first)
        self.assertEqual(merge_push.calls, [task["id"]])
        self.assertEqual(runner.write_calls, [])
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixing")
        self.assertTrue(finding["anchor"].get("merge_push_triggered"))
        mp_subs = [s for s in self.db.list_subtasks(task["id"]) if s["subtask_kind"] == "merge_push"]
        self.assertEqual(len(mp_subs), 1)

        second = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit, merge_push=merge_push)
        self.assertTrue(second["ok"], second)
        self.assertEqual(merge_push.calls, [task["id"]])
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")["state"], "fixing")

        self.db.update_subtask(mp_subs[0]["id"], status="done")
        third = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit, merge_push=merge_push)
        self.assertTrue(third["ok"], third)
        self.assertEqual(merge_push.calls, [task["id"]])
        self.assertEqual(len(runner.write_calls), 1)
        self.assertEqual(runner.write_calls[0][1]["状态"], "已修复")
        self.assertIn("原始注释", runner.write_calls[0][1]["注释"])
        self.assertEqual(self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")["state"], "fixed")

    # TC-09
    def test_write_back_is_idempotent_when_marker_already_present(self) -> None:
        self.make_poller()
        rid = "rec_marker"
        task = self.db.create_task("marker fix", "CROSS", status="done")
        original = f"历史锚点日志保留\n[Fleet {task['id']}] 旧摘要"
        self.db.upsert_poller_finding(
            POLLER_ID,
            f"bug:{rid}",
            bug_record_id=rid,
            bug_status="修复中",
            fleet_task_id=task["id"],
            state="fixing",
            title="联机同步",
        )
        runner = FakeLarkRunner(self.bug(rid, 描述="联机同步", 注释=original, 状态="修复中"))
        result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, FakeSubmit())
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(runner.write_calls), 1)
        fields = runner.write_calls[0][1]
        self.assertEqual(fields["状态"], "已修复")
        self.assertEqual(fields["注释"], original)
        self.assertEqual(fields["注释"].count(f"[Fleet {task['id']}]"), 1)
        self.assertEqual(self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")["state"], "fixed")

    # TC-10
    def test_unverifiable_ownership_is_ignored_when_auto_claim_disabled(self) -> None:
        self.make_poller(auto_claim_sync_bugs=False, owner_github_handle="", owner_git_email="")
        self.cfg.repos.clear()
        rid = "rec_unowned"
        runner = FakeLarkRunner(self.bug(rid, 描述="同步偶发断线，原因未知"))
        submit = FakeSubmit()
        result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertEqual(result.status, "ok", result)
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        self.assertEqual(len(result.findings), 1)
        self.assertEqual(result.findings[0].state, "ignored")
        self.assertIn("归属无法核实", result.findings[0].summary)

    # TC-11
    def test_explicit_owner_mention_verifies_ownership_without_auto_claim(self) -> None:
        self.make_poller(
            only_sync_bugs=False,
            auto_claim_sync_bugs=False,
            owner_github_handle="@ds19970106",
        )
        rid = "rec_mention"
        runner = FakeLarkRunner(self.bug(rid, 描述="玩家反馈卡顿，@ds19970106 请看下"))
        submit = FakeSubmit()
        result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(runner.write_calls), 2)
        self.assertEqual(len(submit.calls), 1)
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["state"], "fixing")

    # TC-12
    def test_cooperate_mode_degrades_safely_on_missing_or_corrupt_sqlite(self) -> None:
        missing = self.make_poller(
            mode="cooperate",
            feishu_agent_db_glob=str(self.tmp_path / "does-not-exist-*.sqlite3"),
        )
        result = handle_feishu_buglist_watcher(self.cfg, self.db, missing, False)
        self.assertEqual(result.status, "ok")
        self.assertIn("未找到", result.summary)

        bad_path = self.tmp_path / "bugs-broken.sqlite3"
        bad_path.write_text("this is not a sqlite database", encoding="utf-8")
        broken = self.make_poller(mode="cooperate", feishu_agent_db_glob=str(bad_path))
        result = handle_feishu_buglist_watcher(self.cfg, self.db, broken, False)
        self.assertEqual(result.status, "error")
        self.assertIn("SQLite", result.summary)

    # TC-13
    def test_missing_native_config_fails_closed_without_calls(self) -> None:
        poller = self.make_poller(buglist_base_token="")
        calls: list[list[str]] = []

        def runner(argv, *, timeout=60.0):
            calls.append(argv)
            raise AssertionError("must not call lark-cli")

        result = handle_feishu_buglist_watcher(
            self.cfg,
            self.db,
            poller,
            False,
            cmd_runner=runner,
            submit_fn=FakeSubmit(),
        )
        self.assertEqual(result.status, "error")
        self.assertIn("buglist_base_token", result.summary)
        self.assertEqual(calls, [])

    # TC-R3
    def test_cooperate_distinguishes_skipped_cancelled_report_and_fixed(self) -> None:
        db_path = self.tmp_path / "bugs-r3.sqlite3"
        conn = sqlite3.connect(db_path)
        conn.executescript(
            """
            CREATE TABLE notices (
                mid TEXT PRIMARY KEY, author TEXT, description TEXT, rid TEXT UNIQUE,
                phase TEXT, report TEXT, fleet_task_id TEXT, alert_tag TEXT
            );
            """
        )
        rows = [
            ("m1", "跳过他人 Bug", "rec_skip", "done", "负责人为他人，已跳过", ""),
            ("m2", "任务已取消", "rec_cancel", "done", "关联任务已取消", "T201"),
            ("m3", "合并失败告警", "rec_report", "report", "合并推送失败", "T202"),
            ("m4", "真修复", "rec_fixed", "done", "", "T203"),
            ("m5", "修复中", "rec_running", "fleet_running", "", "T204"),
        ]
        for mid, desc, rid, phase, report, task_id in rows:
            conn.execute(
                "INSERT INTO notices VALUES (?,?,?,?,?,?,?,?)",
                (mid, "u1", desc, rid, phase, report, task_id, ""),
            )
        conn.commit()
        conn.close()
        before = hashlib.sha256(db_path.read_bytes()).hexdigest()
        self.db.create_task("cancelled task", "CROSS", task_id="T201", status="cancelled")
        self.db.create_task("failed task", "CROSS", task_id="T202", status="failed")
        self.db.create_task("done task", "CROSS", task_id="T203", status="done")
        self.db.create_task("running task", "CROSS", task_id="T204", status="running")
        poller = self.make_poller(mode="cooperate", feishu_agent_db_glob=str(db_path))

        def forbidden(*_args, **_kwargs):
            raise AssertionError("cooperate mode must stay read-only")

        result = handle_feishu_buglist_watcher(
            self.cfg,
            self.db,
            poller,
            False,
            cmd_runner=forbidden,
            submit_fn=forbidden,
            merge_push_fn=forbidden,
        )
        self.assertEqual(result.status, "ok", result)
        by_rid = {f.bug_record_id: f for f in result.findings}
        self.assertEqual(by_rid["rec_skip"].state, "ignored")
        self.assertNotEqual(by_rid["rec_skip"].bug_status, "已修复")
        self.assertEqual(by_rid["rec_cancel"].state, "error")
        self.assertNotEqual(by_rid["rec_cancel"].bug_status, "已修复")
        self.assertEqual(by_rid["rec_report"].state, "error")
        self.assertNotEqual(by_rid["rec_report"].bug_status, "已修复")
        self.assertEqual(by_rid["rec_fixed"].state, "fixed")
        self.assertEqual(by_rid["rec_fixed"].bug_status, "已修复")
        self.assertEqual(by_rid["rec_running"].state, "fixing")
        self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), before)

    # TC-R4
    def test_engine_atomic_commit_does_not_double_write_findings(self) -> None:
        self.make_poller()
        rid = "rec_atomic"
        runner = FakeLarkRunner(
            self.bug(rid, 描述="NET-810 联机同步原子提交 [sync-bug-fp:atomic]")
        )
        submit = FakeSubmit()
        result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["new_findings"], 1)
        same_rid = [
            item for item in result["findings"]
            if item.get("fingerprint") == f"bug:{rid}"
        ]
        self.assertEqual(len(same_rid), 1)
        finding = self.db.get_poller_finding(POLLER_ID, f"bug:{rid}")
        self.assertEqual(finding["occurrence_count"], 1)
        self.assertEqual(finding["state"], "fixing")
        events = self.db.recent_events(50)
        self.assertTrue(
            any(
                str(e.get("kind") or "") == "poller_finding"
                or "+1 new finding" in str(e.get("message") or "")
                for e in events
            ),
            events,
        )

    # TC-14
    def test_step_b_updates_multiple_findings_without_state_regression(self) -> None:
        self.make_poller()
        done_task = self.db.create_task("done task", "CROSS", status="done")
        running_task = self.db.create_task("running task", "CROSS", status="running")
        self.db.upsert_poller_finding(
            POLLER_ID,
            "bug:rec_done",
            bug_record_id="rec_done",
            bug_status="修复中",
            fleet_task_id=done_task["id"],
            state="fixing",
            title="联机同步 done",
        )
        self.db.upsert_poller_finding(
            POLLER_ID,
            "bug:rec_running",
            bug_record_id="rec_running",
            bug_status="修复中",
            fleet_task_id=running_task["id"],
            state="dispatched",
            title="联机同步 running",
        )
        runner = FakeLarkRunner(
            {
                "rec_done": {"描述": "联机同步", "注释": "原始日志", "负责人": [], "状态": "修复中"},
            }
        )
        result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, FakeSubmit())
        self.assertTrue(result["ok"], result)
        done = self.db.get_poller_finding(POLLER_ID, "bug:rec_done")
        running = self.db.get_poller_finding(POLLER_ID, "bug:rec_running")
        self.assertEqual(done["state"], "fixed")
        self.assertEqual(running["state"], "dispatched")
        self.assertIn("进行中", running["summary"])

    # TC-S1-01
    def test_base_url_in_url_or_base_token_both_resolve(self) -> None:
        url = "https://qa.feishu.cn/base/baseA?view=viewA&table=tblA"
        rid = "rec_url"
        for channel in ("buglist_url", "buglist_base_token"):
            with self.subTest(channel=channel):
                config = {
                    "buglist_base_token": "",
                    "buglist_table_id": "",
                    "buglist_view_id": "",
                    "buglist_url": "",
                }
                config[channel] = url
                self.make_poller(**config)
                runner = FakeLarkRunner(self.bug(rid, 描述="联机同步已修复", 状态="已修复"))
                submit = FakeSubmit()

                result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit)

                self.assertEqual(result.status, "ok", result)
                self.assertEqual(result.items_scanned, 1)
                list_calls = [c for c in runner.calls if "+record-list" in c]
                self.assertEqual(len(list_calls), 1)
                argv = list_calls[0]
                self.assertEqual(_flag_value(argv, "--base-token"), "baseA")
                self.assertEqual(_flag_value(argv, "--table-id"), "tblA")
                self.assertEqual(_flag_value(argv, "--view-id"), "viewA")
                self.assertEqual(runner.write_calls, [])
                self.assertEqual(submit.calls, [])
                self.assertEqual([c for c in runner.calls if "get_node" in c], [])

    # TC-S1-02
    def test_explicit_fields_win_and_legacy_config_still_works(self) -> None:
        url = "https://qa.feishu.cn/wiki/nodeA?table=tblA&view=viewA"
        cases = [
            ({"buglist_table_id": "tableB"}, ("baseB", "tableB", "viewA")),
            ({"buglist_view_id": "viewB"}, ("baseB", "tblA", "viewB")),
        ]
        for explicit, expected in cases:
            with self.subTest(expected=expected):
                config = {
                    "buglist_url": url,
                    "buglist_base_token": "baseB",
                    "buglist_table_id": "",
                    "buglist_view_id": "",
                }
                config.update(explicit)
                self.make_poller(**config)
                runner = FakeLarkRunner({})
                submit = FakeSubmit()
                result = self.run_handler(self.db.get_poller(POLLER_ID), runner, submit)
                self.assertEqual(result.status, "ok", result)
                self.assertEqual([c for c in runner.calls if "get_node" in c], [])
                list_calls = [c for c in runner.calls if "+record-list" in c]
                self.assertEqual(len(list_calls), 1)
                argv = list_calls[0]
                self.assertEqual(_flag_value(argv, "--base-token"), expected[0])
                self.assertEqual(_flag_value(argv, "--table-id"), expected[1])
                self.assertEqual(_flag_value(argv, "--view-id"), expected[2])

        legacy = self.make_poller(
            buglist_url="",
            buglist_base_token="baseB",
            buglist_table_id="tableB",
            buglist_view_id="",
        )
        runner = FakeLarkRunner({})
        submit = FakeSubmit()
        result = self.run_handler(legacy, runner, submit)
        self.assertEqual(result.status, "ok", result)
        list_calls = [c for c in runner.calls if "+record-list" in c]
        self.assertEqual(len(list_calls), 1)
        argv = list_calls[0]
        self.assertEqual(_flag_value(argv, "--base-token"), "baseB")
        self.assertEqual(_flag_value(argv, "--table-id"), "tableB")
        self.assertNotIn("--view-id", argv)

    # TC-S1-03
    def test_missing_config_fails_closed_names_fields_and_recovers(self) -> None:
        cases = [
            (
                "empty",
                {"buglist_base_token": "", "buglist_table_id": "", "owner_open_id": ""},
                ["buglist_base_token", "buglist_table_id", "owner_open_id"],
            ),
            (
                "no_source",
                {"buglist_base_token": "", "buglist_table_id": "tblX", "owner_open_id": "ou_self"},
                ["buglist_base_token"],
            ),
            (
                "wiki_no_owner",
                {
                    "buglist_base_token": "",
                    "buglist_url": "https://qa.feishu.cn/wiki/nodeA?table=tblA",
                    "buglist_table_id": "",
                    "owner_open_id": "",
                },
                ["owner_open_id"],
            ),
            (
                "wiki_no_table",
                {
                    "buglist_base_token": "",
                    "buglist_url": "https://qa.feishu.cn/wiki/nodeA",
                    "buglist_table_id": "",
                    "owner_open_id": "ou_self",
                },
                ["buglist_table_id"],
            ),
        ]
        for name, overrides, expected_missing in cases:
            with self.subTest(name=name):
                config = {
                    "buglist_base_token": "",
                    "buglist_url": "",
                    "buglist_table_id": "",
                    "owner_open_id": "",
                }
                config.update(overrides)
                self.make_poller(**config)
                calls: list[list[str]] = []

                def runner(argv, *, timeout=60.0):
                    calls.append(argv)
                    raise AssertionError("must not call lark-cli when config is incomplete")

                submit = FakeSubmit()
                result = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
                self.assertFalse(result["ok"], result)
                self.assertEqual(result["status"], "error")
                self.assertEqual(calls, [])
                self.assertEqual(submit.calls, [])
                self.assertEqual(result["new_findings"], 0)
                self.assertEqual(self.db.list_poller_findings(POLLER_ID), [])

                stored = self.db.get_poller(POLLER_ID)
                error = stored["last_error"]
                self.assertIn(
                    "缺少必填配置: " + ", ".join(expected_missing), error
                )
                display = poller_buglist.build_buglist_watcher_display(
                    stored, {}, self.db.list_poller_findings(POLLER_ID)
                )
                hint = display["action_hint"]
                self.assertIn("herdr-fleet poller add feishu-buglist-watcher", hint)
                for token in (
                    "buglist_base_token",
                    "buglist_url",
                    "buglist_table_id",
                    "owner_open_id",
                ):
                    self.assertIn(token, hint)

        recovered = self.make_poller(
            buglist_base_token="bascn_fixed",
            buglist_url="",
            buglist_table_id="tblX",
            owner_open_id="ou_self",
        )
        runner = FakeLarkRunner({})
        submit = FakeSubmit()
        result = self.run_engine_tick(recovered, runner, submit)
        self.assertTrue(result["ok"], result)
        self.assertEqual(len([c for c in runner.calls if "+record-list" in c]), 1)
        stored = self.db.get_poller(POLLER_ID)
        display = poller_buglist.build_buglist_watcher_display(stored, {}, [])
        self.assertEqual(display["action_hint"], "")

    # TC-S1-04
    def test_wiki_resolution_cached_across_connections_and_invalidated_on_switch(self) -> None:
        self.make_poller(
            buglist_base_token="",
            buglist_url="https://qa.feishu.cn/wiki/nodeA?table=tblA&view=viewA",
            buglist_table_id="",
            buglist_view_id="",
            owner_open_id="ou_self",
            lark_as="bot",
        )
        runner = FakeLarkRunner({})
        runner.wiki_nodes["nodeA"] = _ok(
            {"node": {"obj_type": "bitable", "obj_token": "bascn_nodeA"}}
        )
        submit = FakeSubmit()
        for _ in range(100):
            conn_db = FleetDB(self.cfg.db_path)
            try:
                with (
                    mock.patch.object(poller_buglist, "_default_cmd_runner", runner),
                    mock.patch.object(poller_buglist, "_default_submit_fn", submit),
                    mock.patch.object(
                        poller_buglist, "_default_merge_push_fn", FakeMergePush(lambda: conn_db)
                    ),
                    mock.patch.object(
                        poller_buglist, "_resolve_client", lambda cfg, client: object()
                    ),
                ):
                    tick = run_poller_once(self.cfg, conn_db, POLLER_ID)
            finally:
                conn_db.close()
            self.assertTrue(tick["ok"], tick)

        wiki_calls = [c for c in runner.calls if "get_node" in c]
        self.assertEqual(len(wiki_calls), 1)
        self.assertEqual(json.loads(_flag_value(wiki_calls[0], "--params")), {"token": "nodeA"})
        self.assertEqual(_flag_value(wiki_calls[0], "--as"), "bot")
        list_calls = [c for c in runner.calls if "+record-list" in c]
        self.assertEqual(len(list_calls), 100)
        for argv in list_calls:
            self.assertEqual(_flag_value(argv, "--base-token"), "bascn_nodeA")
            self.assertEqual(_flag_value(argv, "--table-id"), "tblA")
            self.assertEqual(_flag_value(argv, "--view-id"), "viewA")

        self.make_poller(
            buglist_base_token="",
            buglist_url="https://qa.feishu.cn/wiki/nodeB?table=tblB",
            buglist_table_id="",
            buglist_view_id="",
            owner_open_id="ou_self",
            lark_as="bot",
        )
        runner.wiki_nodes["nodeB"] = _ok(
            {"node": {"obj_type": "bitable", "obj_token": "bascn_nodeB"}}
        )
        tick = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(tick["ok"], tick)
        wiki_calls = [c for c in runner.calls if "get_node" in c]
        self.assertEqual(len(wiki_calls), 2)
        self.assertEqual(json.loads(_flag_value(wiki_calls[-1], "--params")), {"token": "nodeB"})
        last_list = [c for c in runner.calls if "+record-list" in c][-1]
        self.assertEqual(_flag_value(last_list, "--base-token"), "bascn_nodeB")
        self.assertEqual(_flag_value(last_list, "--table-id"), "tblB")
        self.assertNotIn("--view-id", last_list)

    # TC-S1-05
    def test_wiki_resolution_failures_are_distinguished_and_retried(self) -> None:
        cases = [
            ("auth", _err(99991663, "invalid access token"), "auth_required"),
            ("docx", _ok({"node": {"obj_type": "docx", "obj_token": "doccn_x"}}), "error"),
            ("missing_obj", _ok({"node": {"obj_type": "bitable"}}), "error"),
        ]
        for name, first_payload, expected_status in cases:
            with self.subTest(name=name):
                poller_id = f"bugwatch_{name}"
                self.make_poller(
                    poller_id=poller_id,
                    buglist_base_token="https://qa.feishu.cn/wiki/nodeX?table=tblX",
                    buglist_url="",
                    buglist_table_id="",
                    buglist_view_id="",
                    owner_open_id="ou_self",
                    lark_as="bot",
                )
                runner = FakeLarkRunner({})
                runner.wiki_nodes["nodeX"] = first_payload
                submit = FakeSubmit()

                first = self.run_engine_tick(
                    self.db.get_poller(poller_id), runner, submit, poller_id=poller_id
                )
                self.assertEqual(first["status"], expected_status, first)
                self.assertEqual(len([c for c in runner.calls if "get_node" in c]), 1)
                self.assertEqual([c for c in runner.calls if "+record-list" in c], [])
                self.assertEqual(runner.write_calls, [])
                self.assertEqual(submit.calls, [])
                stored = self.db.get_poller(poller_id)
                self.assertNotIn(
                    "wiki_base_tokens", stored["cursor"] if isinstance(stored["cursor"], dict) else {}
                )
                if expected_status == "auth_required":
                    display = poller_buglist.build_buglist_watcher_display(
                        stored, {}, self.db.list_poller_findings(poller_id)
                    )
                    self.assertIn("lark-cli auth login", display["action_hint"])

                runner.wiki_nodes["nodeX"] = _ok(
                    {"node": {"obj_type": "bitable", "obj_token": f"bascn_{name}"}}
                )
                second = self.run_engine_tick(
                    self.db.get_poller(poller_id), runner, submit, poller_id=poller_id
                )
                self.assertTrue(second["ok"], second)
                list_calls = [c for c in runner.calls if "+record-list" in c]
                self.assertEqual(len(list_calls), 1)
                self.assertEqual(
                    _flag_value(list_calls[0], "--base-token"), f"bascn_{name}"
                )
                stored = self.db.get_poller(poller_id)
                self.assertEqual(
                    stored["cursor"]["wiki_base_tokens"]["nodeX"], f"bascn_{name}"
                )

    # TC-S1-06
    def test_full_page_scan_and_dry_run_cursor_boundary(self) -> None:
        self.make_poller(
            buglist_base_token="",
            buglist_url="https://qa.feishu.cn/wiki/nodeA?table=tblA&view=viewA",
            buglist_table_id="",
            buglist_view_id="",
            owner_open_id="ou_self",
            lark_as="bot",
        )
        records = {
            f"rec_{idx}": {"描述": "已修复", "注释": "", "负责人": [], "状态": "已修复"}
            for idx in range(4000)
        }
        runner = FakeLarkRunner(records)
        runner.wiki_nodes["nodeA"] = _ok(
            {"node": {"obj_type": "bitable", "obj_token": "bascn_nodeA"}}
        )
        submit = FakeSubmit()
        before = self.db.get_poller(POLLER_ID)

        dry = self.run_engine_tick(before, runner, submit, dry_run=True)
        self.assertTrue(dry["ok"], dry)
        self.assertEqual(dry["items_scanned"], 4000)
        self.assertFalse(dry["cursor_advanced"])
        dry_wiki = [c for c in runner.calls if "get_node" in c]
        dry_lists = [c for c in runner.calls if "+record-list" in c]
        self.assertEqual(len(dry_wiki), 1)
        self.assertEqual(len(dry_lists), 20)
        self.assertEqual(
            [int(_flag_value(c, "--offset")) for c in dry_lists],
            [200 * idx for idx in range(20)],
        )
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        stored_after_dry = self.db.get_poller(POLLER_ID)
        self.assertEqual(stored_after_dry["run_count"], before["run_count"])
        self.assertEqual(stored_after_dry["cursor"], before["cursor"])
        runs_after_dry = self.db.list_poller_runs(POLLER_ID, 10)
        self.assertEqual(len(runs_after_dry), 1)
        self.assertEqual(runs_after_dry[0]["status"], "dry_run")

        normal = self.run_engine_tick(self.db.get_poller(POLLER_ID), runner, submit)
        self.assertTrue(normal["ok"], normal)
        self.assertEqual(normal["items_scanned"], 4000)
        self.assertTrue(normal["cursor_advanced"])
        all_wiki = [c for c in runner.calls if "get_node" in c]
        all_lists = [c for c in runner.calls if "+record-list" in c]
        self.assertEqual(len(all_wiki), 2)
        self.assertEqual(len(all_lists), 40)
        self.assertEqual(
            [int(_flag_value(c, "--offset")) for c in all_lists[20:]],
            [200 * idx for idx in range(20)],
        )
        self.assertEqual(runner.write_calls, [])
        self.assertEqual(submit.calls, [])
        stored_after_normal = self.db.get_poller(POLLER_ID)
        self.assertEqual(stored_after_normal["run_count"], before["run_count"] + 1)
        self.assertEqual(
            stored_after_normal["cursor"]["wiki_base_tokens"]["nodeA"], "bascn_nodeA"
        )


if __name__ == "__main__":
    unittest.main()
