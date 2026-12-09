"""SQLite state store for herdr-fleet tasks, subtasks, and execution events."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import math
import sqlite3
from typing import Any

SCHEMA_SQL = """\
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    repo TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    attachments TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'planning',
    priority INTEGER NOT NULL DEFAULT 2,
    workspace_id TEXT,
    planner_agent_name TEXT,
    planner_pane_id TEXT,
    planner_tab_id TEXT,
    planner_workspace_id TEXT,
    dedup_key TEXT,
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
    waiting_on TEXT NOT NULL DEFAULT '[]',
    profile TEXT NOT NULL DEFAULT 'fast-exec',
    assigned_profile TEXT,
    integration_branch TEXT,
    merged_commit TEXT,
    prompt TEXT NOT NULL DEFAULT '',
    verify_cmd TEXT NOT NULL DEFAULT '',
    agent_name TEXT,
    agent_kind TEXT,
    pane_id TEXT,
    tab_id TEXT,
    workspace_id TEXT,
    herdr_status TEXT NOT NULL DEFAULT 'unassigned',
    status TEXT NOT NULL DEFAULT 'pending',
    subtask_kind TEXT NOT NULL DEFAULT 'task',
    modules TEXT NOT NULL DEFAULT '[]',
    scope_summary TEXT NOT NULL DEFAULT '',
    injected_contexts TEXT NOT NULL DEFAULT '[]',
    test_cases TEXT NOT NULL DEFAULT '[]',
    test_review_status TEXT NOT NULL DEFAULT '',
    test_review_summary TEXT NOT NULL DEFAULT '',
    test_review_round INTEGER NOT NULL DEFAULT 0,
    corrections TEXT NOT NULL DEFAULT '[]',
    scope_violations TEXT NOT NULL DEFAULT '[]',
    summary TEXT NOT NULL DEFAULT '',
    artifacts TEXT NOT NULL DEFAULT '[]',
    check_result TEXT NOT NULL DEFAULT '',
    started_at TEXT,
    finished_at TEXT,
    updated_at TEXT NOT NULL,
    FOREIGN KEY(task_id) REFERENCES tasks(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    task_id TEXT,
    subtask_id TEXT,
    kind TEXT NOT NULL,
    message TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_pool_state (
    pool TEXT PRIMARY KEY,
    dispatch_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    cooldown_until TEXT,
    last_error TEXT NOT NULL DEFAULT '',
    last_dispatched_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS profile_usage (
    profile TEXT PRIMARY KEY,
    auth_pool TEXT NOT NULL DEFAULT '',
    dispatch_count INTEGER NOT NULL DEFAULT 0,
    last_dispatched_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subtasks_task_id ON subtasks(task_id);
CREATE INDEX IF NOT EXISTS idx_subtasks_status ON subtasks(status);
CREATE INDEX IF NOT EXISTS idx_subtasks_pane_id ON subtasks(pane_id);
"""


def normalize_priority(raw: int | str | None, default: int = 2) -> int:
    """Normalize task priority to integer 0..3 (P0=urgent/highest, P1=high, P2=normal, P3=low)."""
    if raw is None or raw == "":
        return default
    if isinstance(raw, bool):
        raise ValueError(f"Invalid priority: {raw!r}")
    if isinstance(raw, int):
        if 0 <= raw <= 3:
            return raw
        raise ValueError(f"Priority must be between 0 (P0) and 3 (P3), got {raw}")
    s = str(raw).strip().lower()
    aliases = {
        "0": 0, "p0": 0, "urgent": 0, "critical": 0, "紧急": 0, "最高": 0,
        "1": 1, "p1": 1, "high": 1, "高": 1, "高优": 1,
        "2": 2, "p2": 2, "normal": 2, "medium": 2, "default": 2, "普通": 2, "中": 2,
        "3": 3, "p3": 3, "low": 3, "低": 3, "低优": 3,
    }
    if s in aliases:
        return aliases[s]
    raise ValueError(f"Invalid priority '{raw}'. Expected P0..P3 (or 0..3)")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_utc(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _parse_json_list(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        val = json.loads(raw)
        if isinstance(val, list):
            return [str(x) for x in val]
    except json.JSONDecodeError:
        pass
    return []


def _parse_json_objects(raw: str | None) -> list[dict[str, Any]]:
    if not raw:
        return []
    try:
        val = json.loads(raw)
        if isinstance(val, list):
            return [x for x in val if isinstance(x, dict)]
    except json.JSONDecodeError:
        pass
    return []


VALID_TEST_CASE_STATUSES = ("planned", "drafted", "pass", "fail", "skipped", "revised")


def normalize_test_cases(raw: Any, *, default_source: str = "worker") -> list[dict[str, Any]]:
    """Normalize a list of test case dicts/strings into structured canonical records."""
    if not raw:
        return []
    items = raw if isinstance(raw, list) else [raw]
    out: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(items, start=1):
        if isinstance(item, str):
            text = item.strip()
            if not text:
                continue
            tc_id = f"TC-{idx:02d}"
            while tc_id in seen_ids:
                idx += 1
                tc_id = f"TC-{idx:02d}"
            seen_ids.add(tc_id)
            out.append(
                {
                    "id": tc_id,
                    "title": text[:140],
                    "scenario": text,
                    "expected": "",
                    "kind": "unit",
                    "status": "planned" if default_source == "planner" else "drafted",
                    "evidence": "",
                    "source": default_source,
                    "review_note": "",
                }
            )
            continue
        if not isinstance(item, dict):
            continue
        raw_id = str(item.get("id") or "").strip()
        if not raw_id:
            n = idx
            raw_id = f"TC-{n:02d}"
            while raw_id in seen_ids:
                n += 1
                raw_id = f"TC-{n:02d}"
        seen_ids.add(raw_id)
        title = str(item.get("title") or item.get("name") or item.get("scenario") or raw_id).strip()
        scenario = str(item.get("scenario") or item.get("description") or item.get("given") or "").strip()
        expected = str(item.get("expected") or item.get("assert") or item.get("assertion") or "").strip()
        kind = str(item.get("kind") or item.get("type") or "unit").strip().lower() or "unit"
        status = str(item.get("status") or ("planned" if default_source == "planner" else "drafted")).strip().lower()
        if status == "passed":
            status = "pass"
        elif status == "failed":
            status = "fail"
        if status not in VALID_TEST_CASE_STATUSES:
            status = "drafted"
        source = str(item.get("source") or default_source).strip().lower() or default_source
        out.append(
            {
                "id": raw_id,
                "title": title,
                "scenario": scenario,
                "expected": expected,
                "kind": kind,
                "status": status,
                "evidence": str(item.get("evidence") or item.get("output") or "").strip(),
                "source": source,
                "review_note": str(item.get("review_note") or "").strip(),
            }
        )
    return out


def merge_test_cases(
    existing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
    *,
    preserve_user_cases: bool = True,
) -> list[dict[str, Any]]:
    """Merge incoming test cases into existing ones by ID, preserving user/reviewer pinned cases."""
    merged: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for tc in existing or []:
        cid = str(tc.get("id") or "").strip()
        if not cid:
            continue
        merged[cid] = dict(tc)
        order.append(cid)

    for inc in incoming or []:
        cid = str(inc.get("id") or "").strip()
        if not cid:
            continue
        if cid in merged:
            prev = merged[cid]
            updated = dict(prev)
            for k in ("title", "scenario", "expected", "kind", "status", "evidence", "review_note"):
                val = inc.get(k)
                if val is not None and str(val).strip() != "":
                    updated[k] = val
            # Preserve user/reviewer ownership if previously pinned
            if preserve_user_cases and prev.get("source") in ("user", "reviewer"):
                updated["source"] = prev["source"]
            elif inc.get("source"):
                updated["source"] = inc["source"]
            merged[cid] = updated
        else:
            merged[cid] = dict(inc)
            order.append(cid)
    return [merged[cid] for cid in order]


class FleetDB:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA_SQL)
        self._migrate_columns()
        self.conn.commit()

    def _migrate_columns(self) -> None:
        task_existing = {
            row["name"] for row in self.conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        task_additions = {
            "attachments": "TEXT NOT NULL DEFAULT '[]'",
            "priority": "INTEGER NOT NULL DEFAULT 2",
            "planner_agent_name": "TEXT",
            "planner_pane_id": "TEXT",
            "planner_tab_id": "TEXT",
            "planner_workspace_id": "TEXT",
            "dedup_key": "TEXT",
        }
        for col, spec in task_additions.items():
            if col not in task_existing:
                self.conn.execute(f"ALTER TABLE tasks ADD COLUMN {col} {spec}")

        existing = {
            row["name"] for row in self.conn.execute("PRAGMA table_info(subtasks)").fetchall()
        }
        additions = {
            "waiting_on": "TEXT NOT NULL DEFAULT '[]'",
            "assigned_profile": "TEXT",
            "integration_branch": "TEXT",
            "merged_commit": "TEXT",
            "subtask_kind": "TEXT NOT NULL DEFAULT 'task'",
            "modules": "TEXT NOT NULL DEFAULT '[]'",
            "scope_summary": "TEXT NOT NULL DEFAULT ''",
            "injected_contexts": "TEXT NOT NULL DEFAULT '[]'",
            "test_cases": "TEXT NOT NULL DEFAULT '[]'",
            "test_review_status": "TEXT NOT NULL DEFAULT ''",
            "test_review_summary": "TEXT NOT NULL DEFAULT ''",
            "test_review_round": "INTEGER NOT NULL DEFAULT 0",
            "corrections": "TEXT NOT NULL DEFAULT '[]'",
            "scope_violations": "TEXT NOT NULL DEFAULT '[]'",
        }
        for col, spec in additions.items():
            if col not in existing:
                self.conn.execute(f"ALTER TABLE subtasks ADD COLUMN {col} {spec}")

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "FleetDB":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def next_task_id(self) -> str:
        rows = self.conn.execute("SELECT id FROM tasks").fetchall()
        max_num = 0
        for row in rows:
            tid = str(row["id"])
            if tid.startswith("T") and tid[1:].isdigit():
                max_num = max(max_num, int(tid[1:]))
        return f"T{max_num + 1:03d}"

    def create_task(
        self,
        title: str,
        repo: str,
        description: str = "",
        task_id: str | None = None,
        status: str = "planning",
        attachments: list[str] | None = None,
        dedup_key: str | None = None,
        priority: int | str = 2,
    ) -> dict[str, Any]:
        tid = task_id or self.next_task_id()
        now = utc_now()
        prio = normalize_priority(priority)
        att_list = [str(x) for x in (attachments or []) if str(x).strip()]
        self.conn.execute(
            """
            INSERT INTO tasks (id, title, repo, description, attachments, status, priority, dedup_key, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (tid, title, repo, description, json.dumps(att_list, ensure_ascii=False), status, prio, dedup_key, now, now),
        )
        att_note = f" ({len(att_list)} attachment(s))" if att_list else ""
        prio_note = f" [P{prio}]" if prio != 2 else ""
        self.add_event("task_created", f"Created task {tid}{prio_note} ({repo}): {title}{att_note}", task_id=tid)
        self.conn.commit()
        return self.get_task(tid)  # type: ignore[return-value]

    def find_recent_duplicate_task(
        self,
        *,
        title: str,
        repo: str,
        description: str = "",
        attachments: list[str] | None = None,
        dedup_key: str | None = None,
        window_sec: int = 120,
    ) -> dict[str, Any] | None:
        """Return an existing active task if same request_id or identical content was just submitted."""
        if dedup_key:
            row = self.conn.execute(
                "SELECT * FROM tasks WHERE dedup_key = ? ORDER BY created_at DESC LIMIT 1",
                (dedup_key,),
            ).fetchone()
            if row:
                return self._hydrate_task(row)

        if window_sec <= 0:
            return None

        att_norm = json.dumps([str(x) for x in (attachments or []) if str(x).strip()], ensure_ascii=False)
        rows = self.conn.execute(
            """
            SELECT * FROM tasks
            WHERE title = ? AND repo = ? AND description = ? AND attachments = ?
              AND status != 'cancelled'
            ORDER BY created_at DESC LIMIT 3
            """,
            (title, repo, description, att_norm),
        ).fetchall()
        now_dt = datetime.now(timezone.utc)
        for r in rows:
            try:
                created_dt = datetime.strptime(r["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                if (now_dt - created_dt).total_seconds() <= window_sec:
                    return self._hydrate_task(r)
            except Exception:
                continue
        return None

    def delete_task(self, task_id: str) -> bool:
        task = self.get_task(task_id)
        if not task:
            return False
        self.conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        self.add_event("task_deleted", f"Deleted task {task_id}: {task['title']}")
        self.conn.commit()
        return True

    def _hydrate_task(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["attachments"] = _parse_json_list(d.get("attachments"))
        prio = int(d["priority"]) if d.get("priority") is not None else 2
        d["priority"] = prio
        d["priority_label"] = f"P{prio}"
        return d

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return self._hydrate_task(row) if row else None

    def list_tasks(self, include_done: bool = True) -> list[dict[str, Any]]:
        if include_done:
            rows = self.conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC, id DESC"
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM tasks WHERE status NOT IN ('done', 'cancelled') ORDER BY created_at DESC, id DESC"
            ).fetchall()
        return [self._hydrate_task(r) for r in rows]

    def update_task(self, task_id: str, **fields: Any) -> None:
        if not fields:
            return
        if "attachments" in fields and isinstance(fields["attachments"], list):
            fields["attachments"] = json.dumps(fields["attachments"], ensure_ascii=False)
        if "priority" in fields:
            fields["priority"] = normalize_priority(fields["priority"])
        fields["updated_at"] = utc_now()
        cols = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values()) + [task_id]
        self.conn.execute(f"UPDATE tasks SET {cols} WHERE id = ?", vals)
        self.conn.commit()

    def next_followup_id(self, task_id: str) -> str:
        prefix = f"{task_id}-f"
        rows = self.conn.execute("SELECT id FROM subtasks WHERE task_id = ?", (task_id,)).fetchall()
        max_num = 0
        for r in rows:
            sid = str(r["id"])
            if sid.startswith(prefix) and sid[len(prefix):].isdigit():
                max_num = max(max_num, int(sid[len(prefix):]))
        return f"{prefix}{max_num + 1}"

    def next_merge_push_id(self, task_id: str) -> str:
        prefix = f"{task_id}-mp"
        rows = self.conn.execute("SELECT id FROM subtasks WHERE task_id = ?", (task_id,)).fetchall()
        max_num = 0
        for r in rows:
            sid = str(r["id"])
            if sid.startswith(prefix) and sid[len(prefix):].isdigit():
                max_num = max(max_num, int(sid[len(prefix):]))
        return f"{prefix}{max_num + 1}"

    def next_test_review_id(self, subtask_id: str) -> str:
        prefix = f"{subtask_id}-tr"
        rows = self.conn.execute("SELECT id FROM subtasks WHERE id LIKE ?", (f"{prefix}%",)).fetchall()
        max_num = 0
        for r in rows:
            sid = str(r["id"])
            if sid.startswith(prefix) and sid[len(prefix):].isdigit():
                max_num = max(max_num, int(sid[len(prefix):]))
        return f"{prefix}{max_num + 1}"

    def upsert_subtask(
        self,
        subtask_id: str,
        task_id: str,
        title: str,
        repo: str,
        *,
        base_branch: str = "main",
        write_scope: list[str] | None = None,
        depends_on: list[str] | None = None,
        profile: str = "fast-exec",
        prompt: str = "",
        verify_cmd: str = "",
        subtask_kind: str = "task",
        modules: list[str] | None = None,
        scope_summary: str = "",
        test_cases: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        now = utc_now()
        existing = self.get_subtask(subtask_id)
        ws_json = json.dumps(write_scope or [], ensure_ascii=False)
        dep_json = json.dumps(depends_on or [], ensure_ascii=False)
        mod_json = json.dumps([str(m).strip() for m in (modules or []) if str(m).strip()], ensure_ascii=False)
        norm_tcs = normalize_test_cases(test_cases or [], default_source="planner")
        if existing:
            merged_tcs = merge_test_cases(existing.get("test_cases") or [], norm_tcs) if norm_tcs else (existing.get("test_cases") or [])
            tc_json = json.dumps(merged_tcs, ensure_ascii=False)
            self.conn.execute(
                """
                UPDATE subtasks
                SET title = ?, repo = ?, base_branch = ?, write_scope = ?,
                    depends_on = ?, profile = ?, prompt = ?, verify_cmd = ?,
                    subtask_kind = ?, modules = ?, scope_summary = ?, test_cases = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    title,
                    repo,
                    base_branch,
                    ws_json,
                    dep_json,
                    profile,
                    prompt,
                    verify_cmd,
                    subtask_kind,
                    mod_json,
                    scope_summary or existing.get("scope_summary") or "",
                    tc_json,
                    now,
                    subtask_id,
                ),
            )
        else:
            tc_json = json.dumps(norm_tcs, ensure_ascii=False)
            self.conn.execute(
                """
                INSERT INTO subtasks (
                    id, task_id, title, repo, base_branch, write_scope,
                    depends_on, profile, prompt, verify_cmd, subtask_kind,
                    modules, scope_summary, test_cases, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)
                """,
                (
                    subtask_id,
                    task_id,
                    title,
                    repo,
                    base_branch,
                    ws_json,
                    dep_json,
                    profile,
                    prompt,
                    verify_cmd,
                    subtask_kind,
                    mod_json,
                    scope_summary,
                    tc_json,
                    now,
                ),
            )
        self.conn.commit()
        return self.get_subtask(subtask_id)  # type: ignore[return-value]

    def _hydrate_subtask(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["write_scope"] = _parse_json_list(d.get("write_scope"))
        d["depends_on"] = _parse_json_list(d.get("depends_on"))
        d["waiting_on"] = _parse_json_list(d.get("waiting_on"))
        d["artifacts"] = _parse_json_list(d.get("artifacts"))
        d["modules"] = _parse_json_list(d.get("modules"))
        d["injected_contexts"] = _parse_json_objects(d.get("injected_contexts"))
        d["test_cases"] = _parse_json_objects(d.get("test_cases"))
        d["corrections"] = _parse_json_objects(d.get("corrections"))
        d["scope_violations"] = _parse_json_list(d.get("scope_violations"))
        d["test_review_round"] = int(d.get("test_review_round") or 0)
        return d

    def get_subtask(self, subtask_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM subtasks WHERE id = ?", (subtask_id,)).fetchone()
        return self._hydrate_subtask(row) if row else None

    def list_subtasks(self, task_id: str | None = None) -> list[dict[str, Any]]:
        if task_id:
            rows = self.conn.execute(
                "SELECT * FROM subtasks WHERE task_id = ? ORDER BY id ASC", (task_id,)
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM subtasks ORDER BY task_id DESC, id ASC"
            ).fetchall()
        return [self._hydrate_subtask(r) for r in rows]

    def update_subtask(self, subtask_id: str, **fields: Any) -> None:
        if not fields:
            return
        for key in (
            "write_scope",
            "depends_on",
            "waiting_on",
            "artifacts",
            "modules",
            "injected_contexts",
            "test_cases",
            "corrections",
            "scope_violations",
        ):
            if key in fields and isinstance(fields[key], list):
                fields[key] = json.dumps(fields[key], ensure_ascii=False)
        fields["updated_at"] = utc_now()
        cols = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values()) + [subtask_id]
        self.conn.execute(f"UPDATE subtasks SET {cols} WHERE id = ?", vals)
        self.conn.commit()

    def add_event(
        self,
        kind: str,
        message: str,
        *,
        task_id: str | None = None,
        subtask_id: str | None = None,
    ) -> None:
        self.conn.execute(
            "INSERT INTO events (ts, task_id, subtask_id, kind, message) VALUES (?, ?, ?, ?, ?)",
            (utc_now(), task_id, subtask_id, kind, message),
        )
        self.conn.commit()

    def recent_events(self, limit: int = 20, task_id: str | None = None) -> list[dict[str, Any]]:
        if task_id:
            rows = self.conn.execute(
                "SELECT * FROM events WHERE task_id = ? ORDER BY id DESC LIMIT ?",
                (task_id, limit),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    def recompute_task_status(self, task_id: str) -> str:
        task = self.get_task(task_id)
        if not task:
            return "unknown"
        if task["status"] in ("cancelled", "paused"):
            return task["status"]
        subs = [s for s in self.list_subtasks(task_id) if s.get("subtask_kind", "task") == "task"]
        if not subs:
            return task["status"]
        statuses = {s["status"] for s in subs}
        if statuses == {"done"}:
            new_status = "done"
        elif "blocked" in statuses:
            new_status = "blocked"
        elif "running" in statuses or "verifying" in statuses:
            new_status = "running"
        elif "failed" in statuses and not (statuses & {"pending", "ready"}):
            new_status = "failed"
        elif "done" in statuses or "ready" in statuses or "pending" in statuses:
            new_status = "queued"
        else:
            new_status = task["status"]
        if new_status != task["status"]:
            self.update_task(task_id, status=new_status)
        return new_status

    def _hydrate_pool_state(self, row: sqlite3.Row, now_dt: datetime) -> dict[str, Any]:
        cooldown_until = row["cooldown_until"]
        remaining_sec = 0
        if cooldown_until:
            until_dt = _parse_utc(cooldown_until)
            if until_dt is not None:
                diff = (until_dt - now_dt).total_seconds()
                if diff > 0:
                    remaining_sec = int(math.ceil(diff))
        return {
            "pool": str(row["pool"]),
            "dispatch_count": int(row["dispatch_count"]),
            "error_count": int(row["error_count"]),
            "cooldown_until": cooldown_until,
            "in_cooldown": remaining_sec > 0,
            "cooldown_remaining_sec": remaining_sec,
            "last_error": str(row["last_error"] or ""),
            "last_dispatched_at": row["last_dispatched_at"],
            "updated_at": str(row["updated_at"]),
        }

    def record_dispatch(self, profile_name: str, auth_pool: str = "") -> None:
        now = utc_now()
        prof = str(profile_name or "").strip()
        pool = str(auth_pool or "").strip()
        if prof:
            self.conn.execute(
                """
                INSERT INTO profile_usage (profile, auth_pool, dispatch_count, last_dispatched_at, updated_at)
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT(profile) DO UPDATE SET
                    auth_pool = CASE WHEN excluded.auth_pool != '' THEN excluded.auth_pool ELSE profile_usage.auth_pool END,
                    dispatch_count = profile_usage.dispatch_count + 1,
                    last_dispatched_at = excluded.last_dispatched_at,
                    updated_at = excluded.updated_at
                """,
                (prof, pool, now, now),
            )
        if pool:
            self.conn.execute(
                """
                INSERT INTO auth_pool_state (
                    pool, dispatch_count, error_count, cooldown_until, last_error, last_dispatched_at, updated_at
                ) VALUES (?, 1, 0, NULL, '', ?, ?)
                ON CONFLICT(pool) DO UPDATE SET
                    dispatch_count = auth_pool_state.dispatch_count + 1,
                    last_dispatched_at = excluded.last_dispatched_at,
                    updated_at = excluded.updated_at
                """,
                (pool, now, now),
            )
        if prof or pool:
            self.conn.commit()

    def record_pool_cooldown(self, pool: str, *, reason: str, cooldown_sec: int) -> dict[str, Any]:
        pool_name = str(pool or "").strip()
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        sec = max(0, int(cooldown_sec))
        err = str(reason or "")
        if not pool_name:
            return {
                "pool": "",
                "dispatch_count": 0,
                "error_count": 0,
                "cooldown_until": None,
                "in_cooldown": False,
                "cooldown_remaining_sec": 0,
                "last_error": err,
                "last_dispatched_at": None,
                "updated_at": now_iso,
            }
        until_iso = (now_dt + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%SZ") if sec > 0 else None
        self.conn.execute(
            """
            INSERT INTO auth_pool_state (
                pool, dispatch_count, error_count, cooldown_until, last_error, last_dispatched_at, updated_at
            ) VALUES (?, 0, 1, ?, ?, NULL, ?)
            ON CONFLICT(pool) DO UPDATE SET
                error_count = auth_pool_state.error_count + 1,
                cooldown_until = excluded.cooldown_until,
                last_error = excluded.last_error,
                updated_at = excluded.updated_at
            """,
            (pool_name, until_iso, err, now_iso),
        )
        self.conn.commit()
        row = self.conn.execute(
            "SELECT * FROM auth_pool_state WHERE pool = ?", (pool_name,)
        ).fetchone()
        return self._hydrate_pool_state(row, now_dt)  # type: ignore[arg-type]

    def clear_pool_cooldown(self, pool: str | None = None) -> int:
        now = utc_now()
        if pool is not None:
            pool_name = str(pool).strip()
            cur = self.conn.execute(
                """
                UPDATE auth_pool_state
                SET cooldown_until = NULL, last_error = '', updated_at = ?
                WHERE pool = ? AND (cooldown_until IS NOT NULL OR last_error != '')
                """,
                (now, pool_name),
            )
        else:
            cur = self.conn.execute(
                """
                UPDATE auth_pool_state
                SET cooldown_until = NULL, last_error = '', updated_at = ?
                WHERE cooldown_until IS NOT NULL OR last_error != ''
                """,
                (now,),
            )
        self.conn.commit()
        return int(cur.rowcount or 0)

    def get_pool_states(self) -> dict[str, dict[str, Any]]:
        now_dt = datetime.now(timezone.utc)
        rows = self.conn.execute(
            "SELECT * FROM auth_pool_state ORDER BY pool ASC"
        ).fetchall()
        return {str(r["pool"]): self._hydrate_pool_state(r, now_dt) for r in rows}

    def get_profile_usage(self) -> dict[str, dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM profile_usage ORDER BY profile ASC"
        ).fetchall()
        return {
            str(r["profile"]): {
                "profile": str(r["profile"]),
                "auth_pool": str(r["auth_pool"] or ""),
                "dispatch_count": int(r["dispatch_count"]),
                "last_dispatched_at": r["last_dispatched_at"],
                "updated_at": str(r["updated_at"]),
            }
            for r in rows
        }
