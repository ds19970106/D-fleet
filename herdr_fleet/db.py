"""SQLite state store for herdr-fleet tasks, subtasks, and execution events."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import math
import os
import re
import sqlite3
import threading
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
    qa_status TEXT NOT NULL DEFAULT '',
    qa_mode TEXT NOT NULL DEFAULT '',
    qa_summary TEXT NOT NULL DEFAULT '',
    qa_agent_subtask_id TEXT NOT NULL DEFAULT '',
    qa_round INTEGER NOT NULL DEFAULT 0,
    acceptance_tier TEXT NOT NULL DEFAULT '',
    corrections TEXT NOT NULL DEFAULT '[]',
    scope_violations TEXT NOT NULL DEFAULT '[]',
    watch_notified TEXT NOT NULL DEFAULT '{}',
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

CREATE TABLE IF NOT EXISTS worktree_slots (
    slot_id TEXT PRIMARY KEY,
    repo TEXT NOT NULL,
    slot_path TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL DEFAULT 'idle',
    subtask_id TEXT,
    task_id TEXT,
    last_branch TEXT NOT NULL DEFAULT '',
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

CREATE TABLE IF NOT EXISTS mounted_agents (
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    category TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'external',
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'online',
    enabled INTEGER NOT NULL DEFAULT 1,
    heartbeat_ttl_sec INTEGER NOT NULL DEFAULT 180,
    last_heartbeat_at TEXT,
    capabilities_json TEXT NOT NULL DEFAULT '[]',
    display_json TEXT NOT NULL DEFAULT '{}',
    meta_json TEXT NOT NULL DEFAULT '{}',
    last_error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mounted_agent_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    level TEXT NOT NULL DEFAULT 'info',
    status TEXT NOT NULL DEFAULT '',
    timestamp TEXT NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    tags_json TEXT NOT NULL DEFAULT '[]',
    detail_json TEXT NOT NULL DEFAULT '{}',
    linked_task_id TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    UNIQUE(agent_id, item_id),
    FOREIGN KEY(agent_id) REFERENCES mounted_agents(agent_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_subtasks_task_id ON subtasks(task_id);
CREATE INDEX IF NOT EXISTS idx_subtasks_status ON subtasks(status);
CREATE INDEX IF NOT EXISTS idx_subtasks_pane_id ON subtasks(pane_id);
CREATE INDEX IF NOT EXISTS idx_worktree_slots_repo_state ON worktree_slots(repo, state, updated_at);
CREATE INDEX IF NOT EXISTS idx_pollers_enabled_next ON pollers(enabled, next_run_at);
CREATE INDEX IF NOT EXISTS idx_poller_runs_poller_id ON poller_runs(poller_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_poller_findings_poller_id ON poller_findings(poller_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_poller_findings_bug_record ON poller_findings(bug_record_id);
CREATE INDEX IF NOT EXISTS idx_poller_findings_state ON poller_findings(state);
CREATE INDEX IF NOT EXISTS idx_mounted_agents_status_hb ON mounted_agents(source, status, last_heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_mounted_agent_items_agent_ts ON mounted_agent_items(agent_id, timestamp DESC, id DESC);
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


def _parse_json_dict(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}
    try:
        val = json.loads(raw)
        if isinstance(val, dict):
            return {str(k): str(v) for k, v in val.items()}
    except (json.JSONDecodeError, TypeError):
        pass
    return {}


VALID_TEST_CASE_STATUSES = ("planned", "drafted", "pass", "fail", "skipped", "revised")
VALID_TEST_FIDELITIES = ("L0", "L1", "L2", "L3", "L4", "L5")
VALID_TEST_DIMENSIONS = ("happy", "state", "boundary", "fault", "lifecycle", "ux_sec")
VALID_POOL_SLOT_STATES = ("idle", "leased", "paused_pinned", "broken")
VALID_QA_MODES = ("pre_impl", "post_design", "none")
VALID_ACCEPTANCE_TIERS = ("", "unit", "task_acceptance")
VALID_QA_STATUSES = (
    "",
    "pending",
    "designing",
    "ready",
    "auditing",
    "verified",
    "needs_revision",
    "failed",
    "blocked",
    "skipped",
)

VALID_POLLER_KINDS = (
    "game_server_sync_monitor",
    "feishu_buglist_watcher",
    "external_observer",
    "custom_cmd",
)
VALID_POLLER_STATUSES = ("idle", "polling", "ok", "error", "auth_required", "paused")
VALID_POLLER_RUN_STATUSES = ("ok", "error", "auth_required", "dry_run")
VALID_POLLER_FINDING_STATES = (
    "detected",
    "bug_created",
    "assigned",
    "dispatched",
    "fixing",
    "fixed",
    "ignored",
    "error",
)
POLLER_INTERVAL_MIN_SEC = 10
POLLER_INTERVAL_MAX_SEC = 86400
POLLER_RUNS_RETENTION_LIMIT = 100
_POLLER_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,79}$")
_UNSET: Any = object()

VALID_MOUNTED_AGENT_STATUSES = (
    "online",
    "active",
    "idle",
    "polling",
    "degraded",
    "auth_required",
    "error",
    "offline",
    "paused",
)
VALID_MOUNTED_AGENT_SOURCES = ("external", "builtin")
VALID_MOUNTED_ITEM_LEVELS = ("info", "warn", "error", "fatal", "success")
MOUNTED_AGENT_TTL_MIN_SEC = 10
MOUNTED_AGENT_TTL_MAX_SEC = 86400
MOUNTED_AGENT_TTL_DEFAULT_SEC = 180
MOUNTED_AGENT_ITEMS_RETENTION_LIMIT = 50
_MOUNTED_AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,79}$")
_MOUNTED_AGENT_KIND_RE = re.compile(r"^[a-z0-9][a-z0-9._:-]{0,63}$")


def _parse_json_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        val = json.loads(raw)
        if isinstance(val, dict):
            return val
    except (json.JSONDecodeError, TypeError):
        pass
    return {}


def _dump_json_dict(val: dict[str, Any] | None) -> str:
    if val is None:
        return "{}"
    if not isinstance(val, dict):
        raise ValueError(f"Expected JSON object (dict), got {type(val).__name__}")
    return json.dumps(val, ensure_ascii=False)


def _dump_json_list(val: list[Any] | tuple[Any, ...] | None) -> str:
    if val is None:
        return "[]"
    if not isinstance(val, (list, tuple)):
        raise ValueError(f"Expected JSON array (list), got {type(val).__name__}")
    return json.dumps([str(x) for x in val], ensure_ascii=False)


def _validate_mounted_agent_id(raw: Any) -> str:
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(f"Invalid agent_id {raw!r}: expected non-empty string")
    aid = raw.strip().lower()
    if not aid or not _MOUNTED_AGENT_ID_RE.match(aid):
        raise ValueError(
            f"Invalid agent_id {raw!r}: must match ^[a-z0-9][a-z0-9._-]{{0,79}}$"
        )
    return aid


def _validate_mounted_kind(raw: Any) -> str:
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(f"Invalid kind {raw!r}: expected non-empty string")
    kind = raw.strip().lower()
    if not kind or not _MOUNTED_AGENT_KIND_RE.match(kind):
        raise ValueError(
            f"Invalid kind {raw!r}: must match ^[a-z0-9][a-z0-9._:-]{{0,63}}$"
        )
    return kind


def _validate_mounted_ttl(raw: Any, *, default: int = MOUNTED_AGENT_TTL_DEFAULT_SEC) -> int:
    if raw is None or raw == "":
        return int(default)
    if isinstance(raw, bool):
        raise ValueError(f"Invalid heartbeat_ttl_sec: {raw!r}")
    try:
        val = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid heartbeat_ttl_sec: {raw!r}") from exc
    if val < MOUNTED_AGENT_TTL_MIN_SEC or val > MOUNTED_AGENT_TTL_MAX_SEC:
        raise ValueError(
            f"heartbeat_ttl_sec must be between {MOUNTED_AGENT_TTL_MIN_SEC} and "
            f"{MOUNTED_AGENT_TTL_MAX_SEC} seconds, got {val}"
        )
    return val


def normalize_poller_id(raw: str) -> str:
    pid = str(raw or "").strip().lower()
    if not pid or not _POLLER_ID_RE.match(pid):
        raise ValueError(
            f"Invalid poller_id {raw!r}: must be a lowercase slug matching ^[a-z0-9][a-z0-9._-]{{0,79}}$"
        )
    return pid


def normalize_poller_interval(raw: int | str | None, default: int = 60) -> int:
    if raw is None or raw == "":
        return max(POLLER_INTERVAL_MIN_SEC, min(POLLER_INTERVAL_MAX_SEC, int(default)))
    if isinstance(raw, bool):
        raise ValueError(f"Invalid interval_sec: {raw!r}")
    try:
        val = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid interval_sec: {raw!r}") from exc
    return max(POLLER_INTERVAL_MIN_SEC, min(POLLER_INTERVAL_MAX_SEC, val))


def _normalize_slot_path(slot_path: str | Path) -> str:
    return os.path.normpath(os.path.expanduser(str(slot_path)))


def _canonical_slot_path(slot_path: str | Path) -> str:
    return str(Path(slot_path).expanduser().resolve())


def _normalize_fidelity(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    if s in VALID_TEST_FIDELITIES:
        return s
    return ""


def normalize_acceptance_tier(raw: Any) -> str:
    """Normalize and validate subtask acceptance_tier against VALID_ACCEPTANCE_TIERS."""
    if raw is None:
        return ""
    if isinstance(raw, bool):
        raise ValueError(
            f"Invalid acceptance_tier {raw!r}. Expected one of {VALID_ACCEPTANCE_TIERS}"
        )
    s = str(raw).strip().lower()
    if s not in VALID_ACCEPTANCE_TIERS:
        raise ValueError(
            f"Invalid acceptance_tier {raw!r}. Expected one of {VALID_ACCEPTANCE_TIERS}"
        )
    return s


def _normalize_dimension(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if not s:
        return ""
    aliases = {
        "happy_path": "happy",
        "main": "happy",
        "state_machine": "state",
        "concurrency": "state",
        "edge": "boundary",
        "error": "fault",
        "failure": "fault",
        "recovery": "fault",
        "negative": "fault",
        "cleanup": "lifecycle",
        "leak": "lifecycle",
        "ux": "ux_sec",
        "visual": "ux_sec",
        "security": "ux_sec",
        "perf": "ux_sec",
    }
    return aliases.get(s, s)


def _normalize_mocks(raw: Any) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, str):
        s = raw.strip()
        if not s or s.lower() in ("none", "no", "null", "无", "无mock", "无 mock"):
            return []
        return [p.strip() for p in s.replace("，", ",").split(",") if p.strip()]
    if isinstance(raw, (list, tuple, set)):
        out: list[str] = []
        seen: set[str] = set()
        for item in raw:
            t = str(item or "").strip()
            if not t or t.lower() in ("none", "无"):
                continue
            if t not in seen:
                seen.add(t)
                out.append(t)
        return out
    return []


def _normalize_id_refs(raw: Any) -> list[str]:
    """Normalize a replaces/supersedes reference into a deduped list of non-empty IDs."""
    if not raw:
        return []
    if isinstance(raw, str):
        parts = [p for p in raw.replace("，", ",").split(",")]
    elif isinstance(raw, (list, tuple, set)):
        parts = list(raw)
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in parts:
        t = str(item or "").strip()
        if t and t not in seen:
            seen.add(t)
            out.append(t)
    return out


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
                    "fidelity": "",
                    "dimension": "",
                    "mocks": [],
                    "status": "planned" if default_source == "planner" else "drafted",
                    "evidence": "",
                    "source": default_source,
                    "review_note": "",
                    "replaces": [],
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
        fidelity = _normalize_fidelity(item.get("fidelity") or item.get("level"))
        dimension = _normalize_dimension(item.get("dimension") or item.get("dim"))
        mocks = _normalize_mocks(item.get("mocks") if "mocks" in item else item.get("stubs"))
        source = str(item.get("source") or default_source).strip().lower() or default_source
        default_status = "planned" if source == "planner" else "drafted"
        status = str(item.get("status") or default_status).strip().lower()
        if status == "passed":
            status = "pass"
        elif status == "failed":
            status = "fail"
        if status not in VALID_TEST_CASE_STATUSES:
            status = "drafted"
        replaces = _normalize_id_refs(
            item.get("replaces") if "replaces" in item else item.get("supersedes")
        )
        out.append(
            {
                "id": raw_id,
                "title": title,
                "scenario": scenario,
                "expected": expected,
                "kind": kind,
                "fidelity": fidelity,
                "dimension": dimension,
                "mocks": mocks,
                "status": status,
                "evidence": str(item.get("evidence") or item.get("output") or "").strip(),
                "source": source,
                "review_note": str(item.get("review_note") or "").strip(),
                "replaces": replaces,
            }
        )
    return out


_PROTECTED_TEST_SOURCES = ("user", "reviewer", "qa")
_SPEC_TEST_FIELDS = ("title", "scenario", "expected", "kind", "fidelity", "dimension")
_EXEC_TEST_FIELDS = ("status", "evidence")


def merge_test_cases(
    existing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
    *,
    preserve_user_cases: bool = True,
) -> list[dict[str, Any]]:
    """Merge incoming test cases into existing ones by ID, protecting user/reviewer/qa specs."""
    incoming_ids: set[str] = set()
    replaced_ids: set[str] = set()
    for inc in incoming or []:
        cid = str(inc.get("id") or "").strip()
        if not cid:
            continue
        incoming_ids.add(cid)
        for target in _normalize_id_refs(
            inc.get("replaces") if "replaces" in inc else inc.get("supersedes")
        ):
            replaced_ids.add(target)
    merged: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for tc in existing or []:
        cid = str(tc.get("id") or "").strip()
        if not cid:
            continue
        if cid in replaced_ids and cid not in incoming_ids:
            if preserve_user_cases and tc.get("source") in _PROTECTED_TEST_SOURCES:
                pass  # pinned user/reviewer/qa cases are never removed or superseded
            elif tc.get("source") == "planner" and str(tc.get("status") or "").strip().lower() in ("planned", "drafted"):
                continue  # planner placeholder explicitly superseded by the incoming case(s)
        entry = dict(tc)
        entry["replaces"] = _normalize_id_refs(
            tc.get("replaces") if "replaces" in tc else tc.get("supersedes")
        )
        merged[cid] = entry
        order.append(cid)

    for inc in incoming or []:
        cid = str(inc.get("id") or "").strip()
        if not cid:
            continue
        if cid in merged:
            prev = merged[cid]
            updated = dict(prev)
            prev_source = str(prev.get("source") or "").strip().lower()
            inc_source = str(inc.get("source") or "").strip().lower()

            if preserve_user_cases and prev_source in _PROTECTED_TEST_SOURCES:
                if inc_source not in _PROTECTED_TEST_SOURCES:
                    # Worker / planner / untrusted execution report: only allow execution-state updates
                    for k in _EXEC_TEST_FIELDS:
                        val = inc.get(k)
                        if val is not None and str(val).strip() != "":
                            updated[k] = val
                    if isinstance(inc.get("mocks"), list) and inc["mocks"]:
                        if not (prev.get("mocks") or []):
                            updated["mocks"] = list(inc["mocks"])
                    elif "mocks" not in updated:
                        updated["mocks"] = []
                    updated["source"] = prev_source
                elif prev_source == "user" and inc_source in ("qa", "reviewer"):
                    # "user" source has higher precedence than "qa"/"reviewer"
                    for k in _SPEC_TEST_FIELDS:
                        val = inc.get(k)
                        if (
                            val is not None
                            and str(val).strip() != ""
                            and not str(prev.get(k) or "").strip()
                        ):
                            updated[k] = val
                    for k in ("status", "evidence", "review_note"):
                        val = inc.get(k)
                        if val is not None and str(val).strip() != "":
                            updated[k] = val
                    if isinstance(inc.get("mocks"), list) and inc["mocks"]:
                        if not (prev.get("mocks") or []):
                            updated["mocks"] = list(inc["mocks"])
                    elif "mocks" not in updated:
                        updated["mocks"] = []
                    updated["source"] = "user"
                else:
                    # Same authority (qa/reviewer updating qa/reviewer, user updating user)
                    # or higher authority (user updating qa/reviewer)
                    for k in (*_SPEC_TEST_FIELDS, "status", "evidence", "review_note"):
                        val = inc.get(k)
                        if val is not None and str(val).strip() != "":
                            updated[k] = val
                    if isinstance(inc.get("mocks"), list) and inc["mocks"]:
                        updated["mocks"] = list(inc["mocks"])
                    elif "mocks" not in updated:
                        updated["mocks"] = []
                    updated["source"] = inc_source or prev_source
            else:
                for k in (*_SPEC_TEST_FIELDS, "status", "evidence", "review_note"):
                    val = inc.get(k)
                    if val is not None and str(val).strip() != "":
                        updated[k] = val
                if isinstance(inc.get("mocks"), list) and inc["mocks"]:
                    updated["mocks"] = list(inc["mocks"])
                elif "mocks" not in updated:
                    updated["mocks"] = []
                if inc_source:
                    updated["source"] = inc_source
            inc_replaces = _normalize_id_refs(
                inc.get("replaces") if "replaces" in inc else inc.get("supersedes")
            )
            if inc_replaces:
                updated["replaces"] = _normalize_id_refs(
                    list(prev.get("replaces") or []) + inc_replaces
                )
            elif "replaces" not in updated:
                updated["replaces"] = []
            merged[cid] = updated
        else:
            entry = dict(inc)
            entry["replaces"] = _normalize_id_refs(
                inc.get("replaces") if "replaces" in inc else inc.get("supersedes")
            )
            merged[cid] = entry
            order.append(cid)
    return [merged[cid] for cid in order]


def validate_test_cases_for_done(
    test_cases: list[dict[str, Any]],
) -> tuple[bool, dict[str, list[str]], str]:
    """Hard gate for done reports: every recorded test case must be resolved (pass or explicit exemption)."""
    issues: dict[str, list[str]] = {"failed": [], "dangling": [], "unexempted_skipped": []}
    if not test_cases:
        return True, issues, ""

    for tc in test_cases:
        if not isinstance(tc, dict):
            continue
        cid = str(tc.get("id") or "").strip() or "<no-id>"
        status = str(tc.get("status") or "").strip().lower()
        source = str(tc.get("source") or "").strip().lower()
        if status == "pass":
            continue
        if status == "fail":
            issues["failed"].append(cid)
            continue
        if status == "skipped":
            reason = str(tc.get("evidence") or "").strip() or str(tc.get("review_note") or "").strip()
            if source in ("user", "reviewer") or not reason:
                issues["unexempted_skipped"].append(cid)
            continue
        issues["dangling"].append(cid)

    if not any(issues.values()):
        return True, issues, ""

    parts: list[str] = []
    if issues["failed"]:
        parts.append(
            f"存在失败用例: {', '.join(issues['failed'])}；请修复后重跑并复用原用例 ID 补齐通过结果"
        )
    if issues["dangling"]:
        parts.append(
            f"存在未闭环的悬空用例（planned/drafted/pending/revised 等非终态）: {', '.join(issues['dangling'])}；"
            "请复用原用例 ID 补齐通过结果，或在 test-plan/test-results 中用 \"replaces\": [\"TC-01\"] "
            "显式声明对 Planner 预设占位用例的替代关系"
        )
    if issues["unexempted_skipped"]:
        parts.append(
            f"存在未豁免或不可跳过的 skipped 用例: {', '.join(issues['unexempted_skipped'])}；"
            "skipped 仅允许非 user/reviewer 用例在 evidence 或 review_note 中写明豁免理由，"
            "user/reviewer 固定用例不可替代或跳过，必须实测通过后重新上报 done"
        )
    return False, issues, "；".join(parts)


class FleetDB:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(db_path), timeout=10.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=10000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._ensure_schema()
        self.conn.commit()
        self._last_slot_ts_dt: datetime | None = None

    def _ensure_schema(self) -> None:
        self.conn.executescript(SCHEMA_SQL)
        self._migrate_columns()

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
            "qa_status": "TEXT NOT NULL DEFAULT ''",
            "qa_mode": "TEXT NOT NULL DEFAULT ''",
            "qa_summary": "TEXT NOT NULL DEFAULT ''",
            "qa_agent_subtask_id": "TEXT NOT NULL DEFAULT ''",
            "qa_round": "INTEGER NOT NULL DEFAULT 0",
            "acceptance_tier": "TEXT NOT NULL DEFAULT ''",
            "corrections": "TEXT NOT NULL DEFAULT '[]'",
            "scope_violations": "TEXT NOT NULL DEFAULT '[]'",
            "watch_notified": "TEXT NOT NULL DEFAULT '{}'",
        }
        for col, spec in additions.items():
            if col not in existing:
                self.conn.execute(f"ALTER TABLE subtasks ADD COLUMN {col} {spec}")

        mounted_existing = {
            row["name"] for row in self.conn.execute("PRAGMA table_info(mounted_agents)").fetchall()
        }
        mounted_additions = {
            "category": "TEXT NOT NULL DEFAULT ''",
            "source": "TEXT NOT NULL DEFAULT 'external'",
            "description": "TEXT NOT NULL DEFAULT ''",
            "status": "TEXT NOT NULL DEFAULT 'online'",
            "enabled": "INTEGER NOT NULL DEFAULT 1",
            "heartbeat_ttl_sec": "INTEGER NOT NULL DEFAULT 180",
            "last_heartbeat_at": "TEXT",
            "capabilities_json": "TEXT NOT NULL DEFAULT '[]'",
            "display_json": "TEXT NOT NULL DEFAULT '{}'",
            "meta_json": "TEXT NOT NULL DEFAULT '{}'",
            "last_error": "TEXT NOT NULL DEFAULT ''",
            "created_at": "TEXT NOT NULL DEFAULT ''",
            "updated_at": "TEXT NOT NULL DEFAULT ''",
        }
        for col, spec in mounted_additions.items():
            if col not in mounted_existing:
                self.conn.execute(f"ALTER TABLE mounted_agents ADD COLUMN {col} {spec}")

        items_existing = {
            row["name"] for row in self.conn.execute("PRAGMA table_info(mounted_agent_items)").fetchall()
        }
        items_additions = {
            "title": "TEXT NOT NULL DEFAULT ''",
            "level": "TEXT NOT NULL DEFAULT 'info'",
            "status": "TEXT NOT NULL DEFAULT ''",
            "timestamp": "TEXT NOT NULL DEFAULT ''",
            "summary": "TEXT NOT NULL DEFAULT ''",
            "tags_json": "TEXT NOT NULL DEFAULT '[]'",
            "detail_json": "TEXT NOT NULL DEFAULT '{}'",
            "linked_task_id": "TEXT NOT NULL DEFAULT ''",
            "updated_at": "TEXT NOT NULL DEFAULT ''",
        }
        for col, spec in items_additions.items():
            if col not in items_existing:
                self.conn.execute(f"ALTER TABLE mounted_agent_items ADD COLUMN {col} {spec}")

    def close(self) -> None:
        with self._lock:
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

        incoming_atts = [str(x).strip() for x in (attachments or []) if str(x).strip()]
        incoming_names = [Path(x).name for x in incoming_atts]
        rows = self.conn.execute(
            """
            SELECT * FROM tasks
            WHERE title = ? AND repo = ? AND description = ?
              AND status != 'cancelled'
            ORDER BY created_at DESC LIMIT 5
            """,
            (title, repo, description),
        ).fetchall()
        now_dt = datetime.now(timezone.utc)
        for r in rows:
            try:
                created_dt = datetime.strptime(r["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                if (now_dt - created_dt).total_seconds() > window_sec:
                    continue
            except Exception:
                continue
            stored_atts = _parse_json_list(r["attachments"])
            if stored_atts == incoming_atts:
                return self._hydrate_task(r)
            if incoming_atts:
                own_marker = f"/tasks/{r['id']}/refs/attachments/"
                stored_own = [
                    Path(p).name for p in stored_atts if own_marker in str(p).replace("\\", "/")
                ]
                if stored_own == incoming_names:
                    return self._hydrate_task(r)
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
                "SELECT * FROM tasks WHERE status NOT IN ('done', 'cancelled', 'archived', 'deleting', 'archiving') ORDER BY created_at DESC, id DESC"
            ).fetchall()
        return [self._hydrate_task(r) for r in rows]

    def update_task(self, task_id: str, **fields: Any) -> None:
        if not fields:
            return
        if "attachments" in fields and isinstance(fields["attachments"], list):
            fields["attachments"] = json.dumps(fields["attachments"], ensure_ascii=False)
        if "priority" in fields:
            fields["priority"] = normalize_priority(fields["priority"])
        if "acceptance_tier" in fields:
            fields["acceptance_tier"] = normalize_acceptance_tier(fields["acceptance_tier"])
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

    def next_qa_design_id(self, target_id: str) -> str:
        prefix = f"{target_id}-qa"
        rows = self.conn.execute("SELECT id FROM subtasks WHERE id LIKE ?", (f"{prefix}%",)).fetchall()
        max_num = 0
        for r in rows:
            sid = str(r["id"])
            if sid.startswith(prefix) and sid[len(prefix):].isdigit():
                max_num = max(max_num, int(sid[len(prefix):]))
        return f"{prefix}{max_num + 1}"

    def next_subtask_seq(self, task_id: str) -> int:
        """Return the next available 1-based numeric suffix N for `<task_id>-s<N>` core subtasks."""
        import re as _re

        prefix = f"{task_id}-s"
        rows = self.conn.execute(
            "SELECT id FROM subtasks WHERE task_id = ? AND subtask_kind = 'task'",
            (task_id,),
        ).fetchall()
        max_num = 0
        pat = _re.compile(rf"^{_re.escape(prefix)}(\d+)", _re.IGNORECASE)
        for r in rows:
            m = pat.match(str(r["id"]))
            if m:
                max_num = max(max_num, int(m.group(1)))
        return max(max_num + 1, len(rows) + 1)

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
        qa_mode: str = "",
        qa_status: str = "",
        acceptance_tier: str = "",
    ) -> dict[str, Any]:
        now = utc_now()
        existing = self.get_subtask(subtask_id)
        ws_json = json.dumps(write_scope or [], ensure_ascii=False)
        dep_json = json.dumps(depends_on or [], ensure_ascii=False)
        mod_json = json.dumps([str(m).strip() for m in (modules or []) if str(m).strip()], ensure_ascii=False)
        norm_tcs = normalize_test_cases(test_cases or [], default_source="planner")
        clean_qa_mode = str(qa_mode or "").strip()
        clean_qa_status = str(qa_status or "").strip()
        clean_acceptance_tier = normalize_acceptance_tier(acceptance_tier)
        if existing:
            merged_tcs = merge_test_cases(existing.get("test_cases") or [], norm_tcs) if norm_tcs else (existing.get("test_cases") or [])
            tc_json = json.dumps(merged_tcs, ensure_ascii=False)
            eff_qa_mode = clean_qa_mode or str(existing.get("qa_mode") or "")
            eff_qa_status = clean_qa_status or str(existing.get("qa_status") or "")
            eff_acceptance_tier = clean_acceptance_tier or str(existing.get("acceptance_tier") or "")
            self.conn.execute(
                """
                UPDATE subtasks
                SET title = ?, repo = ?, base_branch = ?, write_scope = ?,
                    depends_on = ?, profile = ?, prompt = ?, verify_cmd = ?,
                    subtask_kind = ?, modules = ?, scope_summary = ?, test_cases = ?,
                    qa_mode = ?, qa_status = ?, acceptance_tier = ?, updated_at = ?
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
                    eff_qa_mode,
                    eff_qa_status,
                    eff_acceptance_tier,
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
                    modules, scope_summary, test_cases, qa_mode, qa_status,
                    acceptance_tier, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)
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
                    clean_qa_mode,
                    clean_qa_status,
                    clean_acceptance_tier,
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
        d["watch_notified"] = _parse_json_dict(d.get("watch_notified"))
        d["test_review_round"] = int(d.get("test_review_round") or 0)
        d["qa_status"] = str(d.get("qa_status") or "")
        d["qa_mode"] = str(d.get("qa_mode") or "")
        d["qa_summary"] = str(d.get("qa_summary") or "")
        d["qa_agent_subtask_id"] = str(d.get("qa_agent_subtask_id") or "")
        d["qa_round"] = int(d.get("qa_round") or 0)
        d["acceptance_tier"] = str(d.get("acceptance_tier") or "")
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
        if "acceptance_tier" in fields:
            fields["acceptance_tier"] = normalize_acceptance_tier(fields["acceptance_tier"])
        if "watch_notified" in fields and isinstance(fields["watch_notified"], dict):
            fields["watch_notified"] = json.dumps(fields["watch_notified"], ensure_ascii=False)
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
        with self._lock:
            self.conn.execute(
                "INSERT INTO events (ts, task_id, subtask_id, kind, message) VALUES (?, ?, ?, ?, ?)",
                (utc_now(), task_id, subtask_id, kind, message),
            )
            self.conn.commit()

    def recent_events(self, limit: int = 20, task_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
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

    def recompute_task_status(self, task_id: str, *, allow_leave_planning: bool = False) -> str:
        task = self.get_task(task_id)
        if not task:
            return "unknown"
        if task["status"] in ("cancelled", "paused", "deleting", "archived", "archiving"):
            return task["status"]
        subs = [s for s in self.list_subtasks(task_id) if s.get("subtask_kind", "task") == "task"]
        if not subs:
            return task["status"]
        statuses = {s["status"] for s in subs}
        has_real_blocked = any(
            s["status"] == "blocked" and not (s.get("waiting_on") or []) for s in subs
        )
        has_waiting_deps = any(
            s["status"] == "blocked" and bool(s.get("waiting_on") or []) for s in subs
        )
        # Preserve `planning` while an extension planner is decomposing a previously-done task
        if task["status"] == "planning" and not allow_leave_planning and statuses <= {"done", "dismissed"}:
            return "planning"
        if statuses <= {"done", "dismissed"}:
            new_status = "done"
        elif has_real_blocked:
            new_status = "blocked"
        elif "running" in statuses or "verifying" in statuses:
            new_status = "running"
        elif has_waiting_deps:
            new_status = "queued"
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

    def reset_profile_usage(self, profile: str | None = None) -> int:
        """Reset historical dispatch_count to 0 so least_loaded / round_robin balancing starts fresh."""
        now = utc_now()
        if profile is not None:
            prof_name = str(profile).strip()
            cur = self.conn.execute(
                "UPDATE profile_usage SET dispatch_count = 0, updated_at = ? WHERE profile = ? AND dispatch_count != 0",
                (now, prof_name),
            )
        else:
            cur = self.conn.execute(
                "UPDATE profile_usage SET dispatch_count = 0, updated_at = ? WHERE dispatch_count != 0",
                (now,),
            )
        self.conn.commit()
        return int(cur.rowcount or 0)

    # --- Worktree pool slot state machine (P1-B) ---

    def _slot_utc_now(self) -> str:
        now = datetime.now(timezone.utc)
        if self._last_slot_ts_dt is not None and now <= self._last_slot_ts_dt:
            now = self._last_slot_ts_dt + timedelta(microseconds=1)
        self._last_slot_ts_dt = now
        return now.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    def _begin_immediate(self) -> None:
        if self.conn.in_transaction:
            self.conn.commit()
        self.conn.execute("BEGIN IMMEDIATE")

    def _hydrate_worktree_slot(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "slot_id": str(row["slot_id"]),
            "repo": str(row["repo"]),
            "slot_path": str(row["slot_path"]),
            "state": str(row["state"]),
            "subtask_id": str(row["subtask_id"]) if row["subtask_id"] is not None else None,
            "task_id": str(row["task_id"]) if row["task_id"] is not None else None,
            "last_branch": str(row["last_branch"] or ""),
            "updated_at": str(row["updated_at"]),
        }

    def ensure_pool_slots(
        self,
        repo: str,
        slot_entries: list[tuple[str, str | Path]],
    ) -> list[dict[str, Any]]:
        repo_name = str(repo or "").strip()
        if not repo_name:
            raise ValueError("repo is required")
        now = self._slot_utc_now()
        self._begin_immediate()
        try:
            existing_rows = self.conn.execute("SELECT slot_id, slot_path FROM worktree_slots").fetchall()
            existing_ids = {str(r["slot_id"]) for r in existing_rows}
            existing_canon_paths = {_canonical_slot_path(str(r["slot_path"])) for r in existing_rows}
            for raw_slot_id, raw_slot_path in slot_entries:
                slot_id = str(raw_slot_id or "").strip()
                if not slot_id:
                    continue
                norm_path = _normalize_slot_path(raw_slot_path)
                canon_path = _canonical_slot_path(raw_slot_path)
                if slot_id in existing_ids or canon_path in existing_canon_paths:
                    continue
                self.conn.execute(
                    """
                    INSERT OR IGNORE INTO worktree_slots (
                        slot_id, repo, slot_path, state, subtask_id, task_id, last_branch, updated_at
                    ) VALUES (?, ?, ?, 'idle', NULL, NULL, '', ?)
                    """,
                    (slot_id, repo_name, norm_path, now),
                )
                existing_ids.add(slot_id)
                existing_canon_paths.add(canon_path)
            self.conn.commit()
        except Exception:
            if self.conn.in_transaction:
                self.conn.rollback()
            raise
        return self.list_pool_slots(repo_name)

    def list_pool_slots(self, repo: str | None = None) -> list[dict[str, Any]]:
        if repo is not None and str(repo).strip():
            rows = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE repo = ? ORDER BY slot_id ASC",
                (str(repo).strip(),),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM worktree_slots ORDER BY repo ASC, slot_id ASC"
            ).fetchall()
        return [self._hydrate_worktree_slot(r) for r in rows]

    def get_pool_slot(self, slot_id: str) -> dict[str, Any] | None:
        sid = str(slot_id or "").strip()
        if not sid:
            return None
        row = self.conn.execute(
            "SELECT * FROM worktree_slots WHERE slot_id = ?",
            (sid,),
        ).fetchone()
        return self._hydrate_worktree_slot(row) if row else None

    def get_pool_slot_by_path(self, slot_path: str | Path) -> dict[str, Any] | None:
        raw = str(slot_path or "").strip()
        if not raw:
            return None
        norm = _normalize_slot_path(raw)
        canon = _canonical_slot_path(raw)
        for candidate in dict.fromkeys((raw, norm, canon)):
            row = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE slot_path = ?",
                (candidate,),
            ).fetchone()
            if row is not None:
                return self._hydrate_worktree_slot(row)
        rows = self.conn.execute("SELECT * FROM worktree_slots").fetchall()
        for row in rows:
            if _canonical_slot_path(str(row["slot_path"])) == canon:
                return self._hydrate_worktree_slot(row)
        return None

    def get_pool_slot_by_subtask(self, subtask_id: str) -> dict[str, Any] | None:
        sid = str(subtask_id or "").strip()
        if not sid:
            return None
        row = self.conn.execute(
            """
            SELECT * FROM worktree_slots
            WHERE subtask_id = ?
            ORDER BY updated_at DESC, slot_id ASC
            LIMIT 1
            """,
            (sid,),
        ).fetchone()
        return self._hydrate_worktree_slot(row) if row else None

    def lease_idle_slot(
        self,
        repo: str,
        *,
        subtask_id: str,
        task_id: str,
        branch: str = "",
    ) -> dict[str, Any] | None:
        repo_name = str(repo or "").strip()
        sub_id = str(subtask_id or "").strip()
        t_id = str(task_id or "").strip()
        br = str(branch or "").strip()
        if not repo_name or not sub_id or not t_id:
            raise ValueError("repo, subtask_id, and task_id are required")

        now = self._slot_utc_now()
        self._begin_immediate()
        try:
            row = self.conn.execute(
                """
                SELECT * FROM worktree_slots
                WHERE repo = ? AND state = 'idle'
                ORDER BY updated_at DESC, slot_id ASC
                LIMIT 1
                """,
                (repo_name,),
            ).fetchone()
            if row is None:
                self.conn.commit()
                return None
            slot_id = str(row["slot_id"])
            cur = self.conn.execute(
                """
                UPDATE worktree_slots
                SET state = 'leased',
                    subtask_id = ?,
                    task_id = ?,
                    last_branch = CASE WHEN ? != '' THEN ? ELSE last_branch END,
                    updated_at = ?
                WHERE slot_id = ? AND state = 'idle'
                """,
                (sub_id, t_id, br, br, now, slot_id),
            )
            if cur.rowcount != 1:
                self.conn.commit()
                return None
            updated = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE slot_id = ?",
                (slot_id,),
            ).fetchone()
            self.conn.commit()
            return self._hydrate_worktree_slot(updated) if updated else None
        except Exception:
            if self.conn.in_transaction:
                self.conn.rollback()
            raise

    def pin_paused_slot(self, subtask_id: str) -> dict[str, Any] | None:
        sub_id = str(subtask_id or "").strip()
        if not sub_id:
            return None
        now = self._slot_utc_now()
        self._begin_immediate()
        try:
            row = self.conn.execute(
                """
                SELECT slot_id FROM worktree_slots
                WHERE subtask_id = ? AND state = 'leased'
                ORDER BY updated_at DESC, slot_id ASC
                LIMIT 1
                """,
                (sub_id,),
            ).fetchone()
            if row is None:
                self.conn.commit()
                return None
            slot_id = str(row["slot_id"])
            self.conn.execute(
                """
                UPDATE worktree_slots
                SET state = 'paused_pinned', updated_at = ?
                WHERE slot_id = ? AND state = 'leased'
                """,
                (now, slot_id),
            )
            updated = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE slot_id = ?",
                (slot_id,),
            ).fetchone()
            self.conn.commit()
            return self._hydrate_worktree_slot(updated) if updated else None
        except Exception:
            if self.conn.in_transaction:
                self.conn.rollback()
            raise

    def resume_pinned_slot(
        self,
        subtask_id: str,
        *,
        branch: str | None = None,
    ) -> dict[str, Any] | None:
        sub_id = str(subtask_id or "").strip()
        if not sub_id:
            return None
        now = self._slot_utc_now()
        self._begin_immediate()
        try:
            row = self.conn.execute(
                """
                SELECT slot_id FROM worktree_slots
                WHERE subtask_id = ? AND state = 'paused_pinned'
                ORDER BY updated_at DESC, slot_id ASC
                LIMIT 1
                """,
                (sub_id,),
            ).fetchone()
            if row is None:
                self.conn.commit()
                return None
            slot_id = str(row["slot_id"])
            if branch is not None:
                self.conn.execute(
                    """
                    UPDATE worktree_slots
                    SET state = 'leased', last_branch = ?, updated_at = ?
                    WHERE slot_id = ? AND state = 'paused_pinned'
                    """,
                    (str(branch).strip(), now, slot_id),
                )
            else:
                self.conn.execute(
                    """
                    UPDATE worktree_slots
                    SET state = 'leased', updated_at = ?
                    WHERE slot_id = ? AND state = 'paused_pinned'
                    """,
                    (now, slot_id),
                )
            updated = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE slot_id = ?",
                (slot_id,),
            ).fetchone()
            self.conn.commit()
            return self._hydrate_worktree_slot(updated) if updated else None
        except Exception:
            if self.conn.in_transaction:
                self.conn.rollback()
            raise

    def _find_slot_id_in_tx(self, slot_id_or_path: str | Path) -> str | None:
        if isinstance(slot_id_or_path, str):
            raw = slot_id_or_path.strip()
            if not raw:
                return None
            row = self.conn.execute(
                "SELECT slot_id FROM worktree_slots WHERE slot_id = ?",
                (raw,),
            ).fetchone()
            if row is not None:
                return str(row["slot_id"])
        else:
            raw = str(slot_id_or_path).strip()
            if not raw:
                return None
        norm = _normalize_slot_path(raw)
        canon = _canonical_slot_path(raw)
        for candidate in dict.fromkeys((raw, norm, canon)):
            row = self.conn.execute(
                "SELECT slot_id FROM worktree_slots WHERE slot_path = ?",
                (candidate,),
            ).fetchone()
            if row is not None:
                return str(row["slot_id"])
        rows = self.conn.execute("SELECT slot_id, slot_path FROM worktree_slots").fetchall()
        for row in rows:
            if _canonical_slot_path(str(row["slot_path"])) == canon:
                return str(row["slot_id"])
        return None

    def release_slot(
        self,
        slot_id_or_path: str | Path,
        *,
        last_branch: str | None = None,
        state: str = "idle",
    ) -> dict[str, Any] | None:
        clean_state = str(state or "").strip()
        if clean_state not in VALID_POOL_SLOT_STATES:
            raise ValueError(
                f"Invalid pool slot state {state!r}. Expected one of {VALID_POOL_SLOT_STATES}"
            )
        now = self._slot_utc_now()
        self._begin_immediate()
        try:
            slot_id = self._find_slot_id_in_tx(slot_id_or_path)
            if slot_id is None:
                self.conn.commit()
                return None
            if last_branch is not None:
                self.conn.execute(
                    """
                    UPDATE worktree_slots
                    SET state = ?, subtask_id = NULL, task_id = NULL, last_branch = ?, updated_at = ?
                    WHERE slot_id = ?
                    """,
                    (clean_state, str(last_branch).strip(), now, slot_id),
                )
            else:
                self.conn.execute(
                    """
                    UPDATE worktree_slots
                    SET state = ?, subtask_id = NULL, task_id = NULL, updated_at = ?
                    WHERE slot_id = ?
                    """,
                    (clean_state, now, slot_id),
                )
            updated = self.conn.execute(
                "SELECT * FROM worktree_slots WHERE slot_id = ?",
                (slot_id,),
            ).fetchone()
            self.conn.commit()
            return self._hydrate_worktree_slot(updated) if updated else None
        except Exception:
            if self.conn.in_transaction:
                self.conn.rollback()
            raise

    def mark_slot_broken(self, slot_id_or_path: str | Path) -> dict[str, Any] | None:
        return self.release_slot(slot_id_or_path, state="broken")

    # --- Polling Agents persistence (pollers / poller_runs / poller_findings) ---

    def _hydrate_poller(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["enabled"] = bool(d.get("enabled"))
        d["interval_sec"] = int(d.get("interval_sec") or 60)
        d["last_duration_ms"] = int(d.get("last_duration_ms") or 0)
        d["run_count"] = int(d.get("run_count") or 0)
        d["hit_count"] = int(d.get("hit_count") or 0)
        d["error_count"] = int(d.get("error_count") or 0)
        d["config"] = _parse_json_dict(d.pop("config_json", None))
        d["cursor"] = _parse_json_dict(d.pop("cursor_json", None))
        return d

    def _hydrate_poller_run(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["id"] = int(d["id"])
        d["duration_ms"] = int(d.get("duration_ms") or 0)
        d["items_scanned"] = int(d.get("items_scanned") or 0)
        d["items_matched"] = int(d.get("items_matched") or 0)
        d["actions_taken"] = int(d.get("actions_taken") or 0)
        d["details"] = _parse_json_dict(d.pop("details_json", None))
        return d

    def _hydrate_poller_finding(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["id"] = int(d["id"])
        d["occurrence_count"] = int(d.get("occurrence_count") or 1)
        d["anchor"] = _parse_json_dict(d.pop("anchor_json", None))
        return d

    def upsert_poller(
        self,
        poller_id: str,
        name: str | None = None,
        kind: str | None = None,
        *,
        description: str | None = None,
        enabled: bool | None = None,
        status: str | None = None,
        interval_sec: int | str | None = None,
        config: dict[str, Any] | None = None,
        cursor: dict[str, Any] | None = None,
        next_run_at: Any = _UNSET,
    ) -> dict[str, Any]:
        pid = normalize_poller_id(poller_id)
        if status is not None:
            clean_status = str(status).strip().lower()
            if clean_status not in VALID_POLLER_STATUSES:
                raise ValueError(
                    f"Invalid poller status {status!r}. Expected one of {VALID_POLLER_STATUSES}"
                )
        else:
            clean_status = None

        now = utc_now()
        with self._lock:
            existing_row = self.conn.execute(
                "SELECT * FROM pollers WHERE id = ?", (pid,)
            ).fetchone()
            if existing_row is None:
                clean_kind = str(kind or "").strip()
                if not clean_kind:
                    raise ValueError("kind is required when creating a poller")
                clean_name = str(name or "").strip() or pid
                clean_desc = str(description or "")
                eff_enabled = True if enabled is None else bool(enabled)
                eff_status = clean_status or ("idle" if eff_enabled else "paused")
                eff_interval = normalize_poller_interval(interval_sec, default=60)
                cfg_json = _dump_json_dict(config)
                cur_json = _dump_json_dict(cursor)
                eff_next = None if next_run_at is _UNSET else next_run_at
                self.conn.execute(
                    """
                    INSERT INTO pollers (
                        id, name, kind, description, enabled, status, interval_sec,
                        config_json, cursor_json, next_run_at, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        pid,
                        clean_name,
                        clean_kind,
                        clean_desc,
                        1 if eff_enabled else 0,
                        eff_status,
                        eff_interval,
                        cfg_json,
                        cur_json,
                        eff_next,
                        now,
                        now,
                    ),
                )
            else:
                updates: dict[str, Any] = {"updated_at": now}
                if name is not None and str(name).strip():
                    updates["name"] = str(name).strip()
                if kind is not None and str(kind).strip():
                    updates["kind"] = str(kind).strip()
                if description is not None:
                    updates["description"] = str(description)
                if enabled is not None:
                    eff_enabled = bool(enabled)
                    updates["enabled"] = 1 if eff_enabled else 0
                    if clean_status is None:
                        if not eff_enabled:
                            updates["status"] = "paused"
                        elif str(existing_row["status"]) == "paused":
                            updates["status"] = "idle"
                if clean_status is not None:
                    updates["status"] = clean_status
                if interval_sec is not None:
                    updates["interval_sec"] = normalize_poller_interval(interval_sec)
                if config is not None:
                    updates["config_json"] = _dump_json_dict(config)
                if cursor is not None:
                    updates["cursor_json"] = _dump_json_dict(cursor)
                if next_run_at is not _UNSET:
                    updates["next_run_at"] = next_run_at
                cols = ", ".join(f"{k} = ?" for k in updates)
                vals = list(updates.values()) + [pid]
                self.conn.execute(f"UPDATE pollers SET {cols} WHERE id = ?", vals)
            self.conn.commit()
            row = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (pid,)).fetchone()
            return self._hydrate_poller(row)  # type: ignore[arg-type]

    def get_poller(self, poller_id: str) -> dict[str, Any] | None:
        raw = str(poller_id or "").strip().lower()
        if not raw:
            return None
        with self._lock:
            row = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (raw,)).fetchone()
            return self._hydrate_poller(row) if row else None

    def list_pollers(
        self,
        *,
        enabled_only: bool = False,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if enabled_only:
            clauses.append("enabled = 1")
        if kind is not None and str(kind).strip():
            clauses.append("kind = ?")
            params.append(str(kind).strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM pollers {where} ORDER BY created_at ASC, id ASC",
                params,
            ).fetchall()
            return [self._hydrate_poller(r) for r in rows]

    def delete_poller(self, poller_id: str) -> bool:
        raw = str(poller_id or "").strip().lower()
        if not raw:
            return False
        with self._lock:
            cur = self.conn.execute("DELETE FROM pollers WHERE id = ?", (raw,))
            self.conn.commit()
            return int(cur.rowcount or 0) > 0

    def set_poller_enabled(self, poller_id: str, enabled: bool) -> dict[str, Any] | None:
        raw = str(poller_id or "").strip().lower()
        if not raw:
            return None
        now = utc_now()
        with self._lock:
            row = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (raw,)).fetchone()
            if row is None:
                return None
            eff_enabled = bool(enabled)
            if not eff_enabled:
                self.conn.execute(
                    "UPDATE pollers SET enabled = 0, status = 'paused', updated_at = ? WHERE id = ?",
                    (now, raw),
                )
            else:
                new_status = "idle" if str(row["status"]) == "paused" else str(row["status"])
                self.conn.execute(
                    "UPDATE pollers SET enabled = 1, status = ?, next_run_at = NULL, updated_at = ? WHERE id = ?",
                    (new_status, now, raw),
                )
            self.conn.commit()
            updated = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (raw,)).fetchone()
            return self._hydrate_poller(updated) if updated else None

    def _apply_poller_runtime_in_tx(self, poller_id: str, fields: dict[str, Any]) -> bool:
        if not fields:
            return True
        set_clauses: list[str] = []
        vals: list[Any] = []
        direct_cols = {
            "name",
            "description",
            "status",
            "last_run_at",
            "next_run_at",
            "last_duration_ms",
            "run_count",
            "hit_count",
            "error_count",
            "last_summary",
            "last_error",
        }
        for key, val in fields.items():
            if key == "status":
                clean = str(val or "").strip().lower()
                if clean not in VALID_POLLER_STATUSES:
                    raise ValueError(
                        f"Invalid poller status {val!r}. Expected one of {VALID_POLLER_STATUSES}"
                    )
                set_clauses.append("status = ?")
                vals.append(clean)
            elif key == "enabled":
                set_clauses.append("enabled = ?")
                vals.append(1 if bool(val) else 0)
            elif key == "interval_sec":
                set_clauses.append("interval_sec = ?")
                vals.append(normalize_poller_interval(val))
            elif key == "config":
                set_clauses.append("config_json = ?")
                vals.append(_dump_json_dict(val))
            elif key == "cursor":
                set_clauses.append("cursor_json = ?")
                vals.append(_dump_json_dict(val))
            elif key == "inc_run_count":
                set_clauses.append("run_count = run_count + ?")
                vals.append(max(0, int(val or 0)))
            elif key == "inc_hit_count":
                set_clauses.append("hit_count = hit_count + ?")
                vals.append(max(0, int(val or 0)))
            elif key == "inc_error_count":
                set_clauses.append("error_count = error_count + ?")
                vals.append(max(0, int(val or 0)))
            elif key in direct_cols:
                if key in ("last_duration_ms", "run_count", "hit_count", "error_count"):
                    vals.append(max(0, int(val or 0)))
                elif key in ("last_summary", "last_error", "name", "description"):
                    vals.append(str(val or ""))
                else:
                    vals.append(val)
                set_clauses.append(f"{key} = ?")
            else:
                raise ValueError(f"Unsupported poller runtime field: {key!r}")

        set_clauses.append("updated_at = ?")
        vals.append(utc_now())
        vals.append(poller_id)
        cur = self.conn.execute(
            f"UPDATE pollers SET {', '.join(set_clauses)} WHERE id = ?",
            vals,
        )
        return int(cur.rowcount or 0) > 0

    def update_poller_runtime(self, poller_id: str, **fields: Any) -> dict[str, Any] | None:
        raw = str(poller_id or "").strip().lower()
        if not raw:
            return None
        with self._lock:
            row = self.conn.execute("SELECT id FROM pollers WHERE id = ?", (raw,)).fetchone()
            if row is None:
                return None
            if fields:
                self._apply_poller_runtime_in_tx(raw, fields)
                self.conn.commit()
            updated = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (raw,)).fetchone()
            return self._hydrate_poller(updated) if updated else None

    def update_poller_cursor(self, poller_id: str, cursor: dict[str, Any]) -> dict[str, Any] | None:
        raw = str(poller_id or "").strip().lower()
        if not raw:
            return None
        cur_json = _dump_json_dict(cursor)
        now = utc_now()
        with self._lock:
            cur = self.conn.execute(
                "UPDATE pollers SET cursor_json = ?, updated_at = ? WHERE id = ?",
                (cur_json, now, raw),
            )
            if int(cur.rowcount or 0) == 0:
                self.conn.commit()
                return None
            self.conn.commit()
            updated = self.conn.execute("SELECT * FROM pollers WHERE id = ?", (raw,)).fetchone()
            return self._hydrate_poller(updated) if updated else None

    def _record_poller_run_in_tx(
        self,
        poller_id: str,
        *,
        started_at: str,
        finished_at: str,
        status: str,
        duration_ms: int = 0,
        items_scanned: int = 0,
        items_matched: int = 0,
        actions_taken: int = 0,
        summary: str = "",
        error: str = "",
        details: dict[str, Any] | None = None,
        retention_limit: int = POLLER_RUNS_RETENTION_LIMIT,
    ) -> dict[str, Any]:
        clean_status = str(status or "").strip().lower()
        if clean_status not in VALID_POLLER_RUN_STATUSES:
            raise ValueError(
                f"Invalid poller_run status {status!r}. Expected one of {VALID_POLLER_RUN_STATUSES}"
            )
        details_json = _dump_json_dict(details)
        cur = self.conn.execute(
            """
            INSERT INTO poller_runs (
                poller_id, started_at, finished_at, status, duration_ms,
                items_scanned, items_matched, actions_taken, summary, error, details_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                poller_id,
                str(started_at or utc_now()),
                str(finished_at or utc_now()),
                clean_status,
                max(0, int(duration_ms or 0)),
                max(0, int(items_scanned or 0)),
                max(0, int(items_matched or 0)),
                max(0, int(actions_taken or 0)),
                str(summary or ""),
                str(error or ""),
                details_json,
            ),
        )
        run_id = int(cur.lastrowid or 0)
        keep = max(1, int(retention_limit or POLLER_RUNS_RETENTION_LIMIT))
        self.conn.execute(
            """
            DELETE FROM poller_runs
            WHERE poller_id = ?
              AND id NOT IN (
                  SELECT id FROM poller_runs
                  WHERE poller_id = ?
                  ORDER BY id DESC
                  LIMIT ?
              )
            """,
            (poller_id, poller_id, keep),
        )
        row = self.conn.execute("SELECT * FROM poller_runs WHERE id = ?", (run_id,)).fetchone()
        return self._hydrate_poller_run(row)  # type: ignore[arg-type]

    def record_poller_run(
        self,
        poller_id: str,
        *,
        started_at: str,
        finished_at: str,
        status: str,
        duration_ms: int = 0,
        items_scanned: int = 0,
        items_matched: int = 0,
        actions_taken: int = 0,
        summary: str = "",
        error: str = "",
        details: dict[str, Any] | None = None,
        retention_limit: int = POLLER_RUNS_RETENTION_LIMIT,
    ) -> dict[str, Any]:
        pid = str(poller_id or "").strip().lower()
        with self._lock:
            self._begin_immediate()
            try:
                res = self._record_poller_run_in_tx(
                    pid,
                    started_at=started_at,
                    finished_at=finished_at,
                    status=status,
                    duration_ms=duration_ms,
                    items_scanned=items_scanned,
                    items_matched=items_matched,
                    actions_taken=actions_taken,
                    summary=summary,
                    error=error,
                    details=details,
                    retention_limit=retention_limit,
                )
                self.conn.commit()
                return res
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise

    def list_poller_runs(self, poller_id: str, limit: int = 30) -> list[dict[str, Any]]:
        pid = str(poller_id or "").strip().lower()
        lim = max(1, int(limit or 30))
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM poller_runs WHERE poller_id = ? ORDER BY id DESC LIMIT ?",
                (pid, lim),
            ).fetchall()
            return [self._hydrate_poller_run(r) for r in rows]

    def _upsert_poller_finding_in_tx(
        self,
        poller_id: str,
        fingerprint: str,
        *,
        source_key: str = "",
        error_code: str = "",
        game_id: str = "",
        replica_id: str = "",
        title: str = "",
        summary: str = "",
        anchor: dict[str, Any] | None = None,
        bug_record_id: str = "",
        bug_status: str = "",
        fleet_task_id: str = "",
        state: str = "",
        seen_at: str | None = None,
        increment_occurrence: bool = True,
        force_state: bool = False,
    ) -> tuple[dict[str, Any], bool]:
        fp = str(fingerprint or "").strip()
        if not fp:
            raise ValueError("fingerprint is required")
        incoming_state = str(state or "").strip().lower()
        if incoming_state and incoming_state not in VALID_POLLER_FINDING_STATES:
            raise ValueError(
                f"Invalid finding state {state!r}. Expected one of {VALID_POLLER_FINDING_STATES}"
            )
        now = utc_now()
        ts = str(seen_at or now)
        existing = self.conn.execute(
            "SELECT * FROM poller_findings WHERE poller_id = ? AND fingerprint = ?",
            (poller_id, fp),
        ).fetchone()
        if existing is None:
            eff_state = incoming_state or "detected"
            anchor_json = _dump_json_dict(anchor)
            self.conn.execute(
                """
                INSERT INTO poller_findings (
                    poller_id, fingerprint, source_key, error_code, game_id, replica_id,
                    title, summary, anchor_json, bug_record_id, bug_status, fleet_task_id,
                    state, first_seen_at, last_seen_at, occurrence_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    poller_id,
                    fp,
                    str(source_key or ""),
                    str(error_code or ""),
                    str(game_id or ""),
                    str(replica_id or ""),
                    str(title or ""),
                    str(summary or ""),
                    anchor_json,
                    str(bug_record_id or ""),
                    str(bug_status or ""),
                    str(fleet_task_id or ""),
                    eff_state,
                    ts,
                    ts,
                    now,
                ),
            )
            created = True
        else:
            prev_state = str(existing["state"] or "detected")
            if force_state and incoming_state:
                eff_state = incoming_state
            elif not incoming_state:
                eff_state = prev_state
            elif incoming_state == "detected" and prev_state != "detected":
                # Do not regress a progressed finding back to 'detected' on duplicate sightings.
                eff_state = prev_state
            else:
                eff_state = incoming_state

            eff_anchor_json = (
                _dump_json_dict(anchor)
                if isinstance(anchor, dict) and len(anchor) > 0
                else str(existing["anchor_json"] or "{}")
            )
            inc = 1 if increment_occurrence else 0
            self.conn.execute(
                """
                UPDATE poller_findings
                SET source_key = CASE WHEN ? != '' THEN ? ELSE source_key END,
                    error_code = CASE WHEN ? != '' THEN ? ELSE error_code END,
                    game_id = CASE WHEN ? != '' THEN ? ELSE game_id END,
                    replica_id = CASE WHEN ? != '' THEN ? ELSE replica_id END,
                    title = CASE WHEN ? != '' THEN ? ELSE title END,
                    summary = CASE WHEN ? != '' THEN ? ELSE summary END,
                    anchor_json = ?,
                    bug_record_id = CASE WHEN ? != '' THEN ? ELSE bug_record_id END,
                    bug_status = CASE WHEN ? != '' THEN ? ELSE bug_status END,
                    fleet_task_id = CASE WHEN ? != '' THEN ? ELSE fleet_task_id END,
                    state = ?,
                    last_seen_at = ?,
                    occurrence_count = occurrence_count + ?,
                    updated_at = ?
                WHERE poller_id = ? AND fingerprint = ?
                """,
                (
                    str(source_key or ""),
                    str(source_key or ""),
                    str(error_code or ""),
                    str(error_code or ""),
                    str(game_id or ""),
                    str(game_id or ""),
                    str(replica_id or ""),
                    str(replica_id or ""),
                    str(title or ""),
                    str(title or ""),
                    str(summary or ""),
                    str(summary or ""),
                    eff_anchor_json,
                    str(bug_record_id or ""),
                    str(bug_record_id or ""),
                    str(bug_status or ""),
                    str(bug_status or ""),
                    str(fleet_task_id or ""),
                    str(fleet_task_id or ""),
                    eff_state,
                    ts,
                    inc,
                    now,
                    poller_id,
                    fp,
                ),
            )
            created = False
        row = self.conn.execute(
            "SELECT * FROM poller_findings WHERE poller_id = ? AND fingerprint = ?",
            (poller_id, fp),
        ).fetchone()
        return self._hydrate_poller_finding(row), created  # type: ignore[arg-type]

    def upsert_poller_finding(
        self,
        poller_id: str,
        fingerprint: str,
        *,
        source_key: str = "",
        error_code: str = "",
        game_id: str = "",
        replica_id: str = "",
        title: str = "",
        summary: str = "",
        anchor: dict[str, Any] | None = None,
        bug_record_id: str = "",
        bug_status: str = "",
        fleet_task_id: str = "",
        state: str = "",
        seen_at: str | None = None,
        increment_occurrence: bool = True,
        force_state: bool = False,
    ) -> dict[str, Any]:
        pid = str(poller_id or "").strip().lower()
        with self._lock:
            self._begin_immediate()
            try:
                finding, _ = self._upsert_poller_finding_in_tx(
                    pid,
                    fingerprint,
                    source_key=source_key,
                    error_code=error_code,
                    game_id=game_id,
                    replica_id=replica_id,
                    title=title,
                    summary=summary,
                    anchor=anchor,
                    bug_record_id=bug_record_id,
                    bug_status=bug_status,
                    fleet_task_id=fleet_task_id,
                    state=state,
                    seen_at=seen_at,
                    increment_occurrence=increment_occurrence,
                    force_state=force_state,
                )
                self.conn.commit()
                return finding
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise

    def get_poller_finding(self, poller_id: str, fingerprint: str) -> dict[str, Any] | None:
        pid = str(poller_id or "").strip().lower()
        fp = str(fingerprint or "").strip()
        if not pid or not fp:
            return None
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM poller_findings WHERE poller_id = ? AND fingerprint = ?",
                (pid, fp),
            ).fetchone()
            return self._hydrate_poller_finding(row) if row else None

    def find_finding_by_bug_record(self, bug_record_id: str) -> dict[str, Any] | None:
        bid = str(bug_record_id or "").strip()
        if not bid:
            return None
        with self._lock:
            row = self.conn.execute(
                """
                SELECT * FROM poller_findings
                WHERE bug_record_id = ?
                ORDER BY updated_at DESC, id DESC
                LIMIT 1
                """,
                (bid,),
            ).fetchone()
            return self._hydrate_poller_finding(row) if row else None

    def list_findings_by_bug_record(self, bug_record_id: str) -> list[dict[str, Any]]:
        bid = str(bug_record_id or "").strip()
        if not bid:
            return []
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT * FROM poller_findings
                WHERE bug_record_id = ?
                ORDER BY updated_at DESC, id DESC
                """,
                (bid,),
            ).fetchall()
            return [self._hydrate_poller_finding(r) for r in rows]

    def list_poller_findings(
        self,
        poller_id: str | None = None,
        limit: int = 50,
        *,
        state: str | None = None,
    ) -> list[dict[str, Any]]:
        lim = max(1, int(limit or 50))
        clauses: list[str] = []
        params: list[Any] = []
        if poller_id is not None and str(poller_id).strip():
            clauses.append("poller_id = ?")
            params.append(str(poller_id).strip().lower())
        if state is not None and str(state).strip():
            clauses.append("state = ?")
            params.append(str(state).strip().lower())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(lim)
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM poller_findings {where} ORDER BY last_seen_at DESC, id DESC LIMIT ?",
                params,
            ).fetchall()
            return [self._hydrate_poller_finding(r) for r in rows]

    def get_poller_finding_counts(self) -> dict[str, dict[str, int]]:
        """Aggregate exact per-poller finding counters across all stored findings."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT
                    poller_id,
                    COUNT(*) AS total_findings,
                    SUM(
                        CASE
                            WHEN bug_record_id != ''
                              OR state IN ('bug_created', 'assigned', 'dispatched', 'fixing', 'fixed')
                            THEN 1 ELSE 0
                        END
                    ) AS bugs_created,
                    SUM(
                        CASE
                            WHEN (
                                bug_record_id != ''
                                OR state IN ('bug_created', 'assigned', 'dispatched', 'fixing')
                            )
                              AND state NOT IN ('fixed', 'ignored')
                            THEN 1 ELSE 0
                        END
                    ) AS open_bugs,
                    SUM(
                        CASE
                            WHEN fleet_task_id != '' OR state IN ('dispatched', 'fixing')
                            THEN 1 ELSE 0
                        END
                    ) AS fleet_dispatched,
                    SUM(
                        CASE
                            WHEN state IN ('dispatched', 'fixing')
                            THEN 1 ELSE 0
                        END
                    ) AS fixing,
                    SUM(
                        CASE
                            WHEN state = 'fixed'
                            THEN 1 ELSE 0
                        END
                    ) AS fixed
                FROM poller_findings
                GROUP BY poller_id
                """
            ).fetchall()
            out: dict[str, dict[str, int]] = {}
            for r in rows:
                out[str(r["poller_id"])] = {
                    "total_findings": int(r["total_findings"] or 0),
                    "bugs_created": int(r["bugs_created"] or 0),
                    "open_bugs": int(r["open_bugs"] or 0),
                    "fleet_dispatched": int(r["fleet_dispatched"] or 0),
                    "fixing": int(r["fixing"] or 0),
                    "fixed": int(r["fixed"] or 0),
                }
            return out

    def commit_poller_tick(
        self,
        poller_id: str,
        *,
        runtime_fields: dict[str, Any] | None = None,
        new_cursor: dict[str, Any] | None = None,
        findings: list[dict[str, Any]] | None = None,
        run_record: dict[str, Any] | None = None,
        retention_limit: int = POLLER_RUNS_RETENTION_LIMIT,
    ) -> dict[str, Any]:
        """Atomically persist poller runtime update, optional cursor, findings batch, and run history."""
        pid = str(poller_id or "").strip().lower()
        with self._lock:
            self._begin_immediate()
            try:
                exists = self.conn.execute(
                    "SELECT id FROM pollers WHERE id = ?", (pid,)
                ).fetchone()
                if exists is None:
                    raise ValueError(f"Poller not found: {poller_id}")

                fields = dict(runtime_fields or {})
                if new_cursor is not None:
                    fields["cursor"] = new_cursor
                if fields:
                    self._apply_poller_runtime_in_tx(pid, fields)

                persisted_findings: list[dict[str, Any]] = []
                new_findings = 0
                for item in findings or []:
                    finding_row, was_new = self._upsert_poller_finding_in_tx(
                        pid,
                        str(item["fingerprint"]),
                        source_key=str(item.get("source_key") or ""),
                        error_code=str(item.get("error_code") or ""),
                        game_id=str(item.get("game_id") or ""),
                        replica_id=str(item.get("replica_id") or ""),
                        title=str(item.get("title") or ""),
                        summary=str(item.get("summary") or ""),
                        anchor=item.get("anchor") if isinstance(item.get("anchor"), dict) else {},
                        bug_record_id=str(item.get("bug_record_id") or ""),
                        bug_status=str(item.get("bug_status") or ""),
                        fleet_task_id=str(item.get("fleet_task_id") or ""),
                        state=str(item.get("state") or ""),
                        seen_at=item.get("seen_at"),
                        increment_occurrence=bool(item.get("increment_occurrence", True)),
                        force_state=bool(item.get("force_state", False)),
                    )
                    persisted_findings.append(finding_row)
                    if was_new:
                        new_findings += 1

                run_row: dict[str, Any] | None = None
                if run_record is not None:
                    run_row = self._record_poller_run_in_tx(
                        pid,
                        started_at=str(run_record.get("started_at") or utc_now()),
                        finished_at=str(run_record.get("finished_at") or utc_now()),
                        status=str(run_record.get("status") or "ok"),
                        duration_ms=int(run_record.get("duration_ms") or 0),
                        items_scanned=int(run_record.get("items_scanned") or 0),
                        items_matched=int(run_record.get("items_matched") or 0),
                        actions_taken=int(run_record.get("actions_taken") or 0),
                        summary=str(run_record.get("summary") or ""),
                        error=str(run_record.get("error") or ""),
                        details=run_record.get("details") if isinstance(run_record.get("details"), dict) else {},
                        retention_limit=retention_limit,
                    )

                poller_row = self.conn.execute(
                    "SELECT * FROM pollers WHERE id = ?", (pid,)
                ).fetchone()
                self.conn.commit()
                return {
                    "poller": self._hydrate_poller(poller_row),  # type: ignore[arg-type]
                    "run": run_row,
                    "findings": persisted_findings,
                    "new_findings": new_findings,
                }
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise

    # --- Generic Mounted Agents persistence (mounted_agents / mounted_agent_items) ---

    def _hydrate_mounted_agent(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["enabled"] = bool(d.get("enabled"))
        d["heartbeat_ttl_sec"] = int(d.get("heartbeat_ttl_sec") or MOUNTED_AGENT_TTL_DEFAULT_SEC)
        d["capabilities"] = _parse_json_list(d.pop("capabilities_json", None))
        d["display"] = _parse_json_dict(d.pop("display_json", None))
        d["meta"] = _parse_json_dict(d.pop("meta_json", None))
        return d

    def _hydrate_mounted_agent_item(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["id"] = int(d["id"])
        d["tags"] = _parse_json_list(d.pop("tags_json", None))
        d["detail"] = _parse_json_dict(d.pop("detail_json", None))
        return d

    def upsert_mounted_agent(
        self,
        agent_id: str,
        *,
        name: str | None = None,
        kind: str | None = None,
        category: str | None = None,
        source: str | None = None,
        description: str | None = None,
        status: str | None = None,
        enabled: bool | None = None,
        heartbeat_ttl_sec: int | None = None,
        last_heartbeat_at: Any = _UNSET,
        capabilities: list[str] | None = None,
        display: dict[str, Any] | None = None,
        meta: dict[str, Any] | None = None,
        last_error: str | None = None,
    ) -> dict[str, Any]:
        aid = _validate_mounted_agent_id(agent_id)
        clean_kind: str | None = _validate_mounted_kind(kind) if kind is not None else None
        clean_source: str | None = None
        if source is not None:
            clean_source = str(source).strip().lower()
            if clean_source not in VALID_MOUNTED_AGENT_SOURCES:
                raise ValueError(
                    f"Invalid mounted agent source {source!r}. Expected one of {VALID_MOUNTED_AGENT_SOURCES}"
                )
        clean_status: str | None = None
        if status is not None:
            clean_status = str(status).strip().lower()
            if clean_status not in VALID_MOUNTED_AGENT_STATUSES:
                raise ValueError(
                    f"Invalid mounted agent status {status!r}. Expected one of {VALID_MOUNTED_AGENT_STATUSES}"
                )
        if enabled is not None and not isinstance(enabled, bool):
            raise ValueError(f"enabled must be a boolean, got {enabled!r}")
        eff_ttl: int | None = (
            _validate_mounted_ttl(heartbeat_ttl_sec) if heartbeat_ttl_sec is not None else None
        )

        now = utc_now()
        with self._lock:
            self._begin_immediate()
            try:
                existing_row = self.conn.execute(
                    "SELECT * FROM mounted_agents WHERE agent_id = ?", (aid,)
                ).fetchone()
                if existing_row is None:
                    if not clean_kind:
                        raise ValueError("kind is required when creating a mounted agent")
                    clean_name = str(name or "").strip() or aid
                    clean_category = str(category or "").strip()
                    eff_source = clean_source or "external"
                    clean_desc = str(description or "")
                    eff_enabled = True if enabled is None else bool(enabled)
                    eff_status = clean_status or ("online" if eff_enabled else "paused")
                    final_ttl = (
                        eff_ttl if eff_ttl is not None else MOUNTED_AGENT_TTL_DEFAULT_SEC
                    )
                    eff_hb = None if last_heartbeat_at is _UNSET else last_heartbeat_at
                    caps_json = _dump_json_list(capabilities)
                    disp_json = _dump_json_dict(display)
                    meta_json = _dump_json_dict(meta)
                    clean_err = str(last_error or "")
                    self.conn.execute(
                        """
                        INSERT INTO mounted_agents (
                            agent_id, name, kind, category, source, description, status,
                            enabled, heartbeat_ttl_sec, last_heartbeat_at,
                            capabilities_json, display_json, meta_json, last_error,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            aid,
                            clean_name,
                            clean_kind,
                            clean_category,
                            eff_source,
                            clean_desc,
                            eff_status,
                            1 if eff_enabled else 0,
                            final_ttl,
                            eff_hb,
                            caps_json,
                            disp_json,
                            meta_json,
                            clean_err,
                            now,
                            now,
                        ),
                    )
                else:
                    updates: dict[str, Any] = {"updated_at": now}
                    if name is not None and str(name).strip():
                        updates["name"] = str(name).strip()
                    if clean_kind is not None:
                        updates["kind"] = clean_kind
                    if category is not None:
                        updates["category"] = str(category).strip()
                    if clean_source is not None:
                        updates["source"] = clean_source
                    if description is not None:
                        updates["description"] = str(description)
                    if enabled is not None:
                        updates["enabled"] = 1 if enabled else 0
                        if clean_status is None:
                            if not enabled:
                                updates["status"] = "paused"
                            elif str(existing_row["status"]) == "paused":
                                updates["status"] = "online"
                    if clean_status is not None:
                        updates["status"] = clean_status
                    if eff_ttl is not None:
                        updates["heartbeat_ttl_sec"] = eff_ttl
                    if last_heartbeat_at is not _UNSET:
                        updates["last_heartbeat_at"] = last_heartbeat_at
                    if capabilities is not None:
                        updates["capabilities_json"] = _dump_json_list(capabilities)
                    if display is not None:
                        updates["display_json"] = _dump_json_dict(display)
                    if meta is not None:
                        updates["meta_json"] = _dump_json_dict(meta)
                    if last_error is not None:
                        updates["last_error"] = str(last_error)
                    cols = ", ".join(f"{k} = ?" for k in updates)
                    vals = list(updates.values()) + [aid]
                    self.conn.execute(
                        f"UPDATE mounted_agents SET {cols} WHERE agent_id = ?", vals
                    )
                row = self.conn.execute(
                    "SELECT * FROM mounted_agents WHERE agent_id = ?", (aid,)
                ).fetchone()
                self.conn.commit()
                return self._hydrate_mounted_agent(row)  # type: ignore[arg-type]
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise

    def get_mounted_agent(self, agent_id: str) -> dict[str, Any] | None:
        raw = str(agent_id or "").strip().lower()
        if not raw:
            return None
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM mounted_agents WHERE agent_id = ?", (raw,)
            ).fetchone()
            return self._hydrate_mounted_agent(row) if row else None

    def list_mounted_agents(
        self,
        *,
        source: str | None = None,
        kind: str | None = None,
        enabled_only: bool = False,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if source is not None and str(source).strip():
            clauses.append("source = ?")
            params.append(str(source).strip().lower())
        if kind is not None and str(kind).strip():
            clauses.append("kind = ?")
            params.append(str(kind).strip().lower())
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM mounted_agents {where} ORDER BY created_at ASC, agent_id ASC",
                params,
            ).fetchall()
            return [self._hydrate_mounted_agent(r) for r in rows]

    def delete_mounted_agent(self, agent_id: str) -> bool:
        raw = str(agent_id or "").strip().lower()
        if not raw:
            return False
        with self._lock:
            self._begin_immediate()
            try:
                cur = self.conn.execute(
                    "DELETE FROM mounted_agents WHERE agent_id = ?", (raw,)
                )
                self.conn.commit()
                return int(cur.rowcount or 0) > 0
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise

    def list_mounted_agent_items(
        self,
        agent_id: str,
        limit: int = MOUNTED_AGENT_ITEMS_RETENTION_LIMIT,
    ) -> list[dict[str, Any]]:
        raw = str(agent_id or "").strip().lower()
        if not raw:
            return []
        lim = max(1, int(limit or MOUNTED_AGENT_ITEMS_RETENTION_LIMIT))
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT * FROM mounted_agent_items
                WHERE agent_id = ?
                ORDER BY timestamp DESC, id DESC
                LIMIT ?
                """,
                (raw, lim),
            ).fetchall()
            return [self._hydrate_mounted_agent_item(r) for r in rows]

    def _apply_mounted_agent_runtime_in_tx(
        self,
        agent_id: str,
        fields: dict[str, Any],
    ) -> bool:
        if not fields:
            return True
        set_clauses: list[str] = []
        vals: list[Any] = []
        direct_str_cols = {"name", "category", "description", "last_error"}
        for key, val in fields.items():
            if key == "status":
                clean = str(val or "").strip().lower()
                if clean not in VALID_MOUNTED_AGENT_STATUSES:
                    raise ValueError(
                        f"Invalid mounted agent status {val!r}. Expected one of {VALID_MOUNTED_AGENT_STATUSES}"
                    )
                set_clauses.append("status = ?")
                vals.append(clean)
            elif key == "kind":
                set_clauses.append("kind = ?")
                vals.append(_validate_mounted_kind(val))
            elif key == "source":
                clean_src = str(val or "").strip().lower()
                if clean_src not in VALID_MOUNTED_AGENT_SOURCES:
                    raise ValueError(
                        f"Invalid mounted agent source {val!r}. Expected one of {VALID_MOUNTED_AGENT_SOURCES}"
                    )
                set_clauses.append("source = ?")
                vals.append(clean_src)
            elif key == "enabled":
                if not isinstance(val, bool):
                    raise ValueError(f"enabled must be a boolean, got {val!r}")
                set_clauses.append("enabled = ?")
                vals.append(1 if val else 0)
            elif key == "heartbeat_ttl_sec":
                set_clauses.append("heartbeat_ttl_sec = ?")
                vals.append(_validate_mounted_ttl(val))
            elif key == "last_heartbeat_at":
                set_clauses.append("last_heartbeat_at = ?")
                vals.append(None if val is None else str(val))
            elif key == "capabilities":
                set_clauses.append("capabilities_json = ?")
                vals.append(_dump_json_list(val))
            elif key == "display":
                set_clauses.append("display_json = ?")
                vals.append(_dump_json_dict(val))
            elif key == "meta":
                set_clauses.append("meta_json = ?")
                vals.append(_dump_json_dict(val))
            elif key in direct_str_cols:
                set_clauses.append(f"{key} = ?")
                vals.append(str(val or ""))
            else:
                raise ValueError(f"Unsupported mounted_agent runtime field: {key!r}")

        set_clauses.append("updated_at = ?")
        vals.append(utc_now())
        vals.append(agent_id)
        cur = self.conn.execute(
            f"UPDATE mounted_agents SET {', '.join(set_clauses)} WHERE agent_id = ?",
            vals,
        )
        return int(cur.rowcount or 0) > 0

    def _upsert_mounted_agent_item_in_tx(
        self,
        agent_id: str,
        item: dict[str, Any],
    ) -> dict[str, Any]:
        if not isinstance(item, dict):
            raise ValueError(f"mounted_agent item must be a dict, got {type(item).__name__}")
        raw_item_id = item.get("item_id") if item.get("item_id") is not None else item.get("id")
        item_id = str(raw_item_id or "").strip()
        if not item_id:
            raise ValueError("mounted_agent item requires a non-empty item_id/id")
        level = str(item.get("level") or "info").strip().lower()
        if level not in VALID_MOUNTED_ITEM_LEVELS:
            raise ValueError(
                f"Invalid mounted_agent item level {item.get('level')!r}. Expected one of {VALID_MOUNTED_ITEM_LEVELS}"
            )
        now = utc_now()
        ts = str(item.get("timestamp") or now)
        tags_json = _dump_json_list(item.get("tags"))
        detail_json = _dump_json_dict(item.get("detail"))
        self.conn.execute(
            """
            INSERT INTO mounted_agent_items (
                agent_id, item_id, title, level, status, timestamp,
                summary, tags_json, detail_json, linked_task_id, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(agent_id, item_id) DO UPDATE SET
                title = excluded.title,
                level = excluded.level,
                status = excluded.status,
                timestamp = excluded.timestamp,
                summary = excluded.summary,
                tags_json = excluded.tags_json,
                detail_json = excluded.detail_json,
                linked_task_id = excluded.linked_task_id,
                updated_at = excluded.updated_at
            """,
            (
                agent_id,
                item_id,
                str(item.get("title") or ""),
                level,
                str(item.get("status") or ""),
                ts,
                str(item.get("summary") or ""),
                tags_json,
                detail_json,
                str(item.get("linked_task_id") or ""),
                now,
            ),
        )
        row = self.conn.execute(
            "SELECT * FROM mounted_agent_items WHERE agent_id = ? AND item_id = ?",
            (agent_id, item_id),
        ).fetchone()
        return self._hydrate_mounted_agent_item(row)  # type: ignore[arg-type]

    def commit_mounted_agent_report(
        self,
        agent_id: str,
        *,
        runtime_fields: dict[str, Any] | None = None,
        display: dict[str, Any] | None = None,
        items: list[dict[str, Any]] | None = None,
        replace_items: bool = False,
        retention_limit: int = MOUNTED_AGENT_ITEMS_RETENTION_LIMIT,
    ) -> dict[str, Any]:
        """Atomically update a mounted agent's runtime/display fields and upsert/replace/prune its items."""
        aid = _validate_mounted_agent_id(agent_id)
        if retention_limit is None:
            keep = MOUNTED_AGENT_ITEMS_RETENTION_LIMIT
        elif isinstance(retention_limit, bool) or int(retention_limit) < 0:
            raise ValueError(f"Invalid retention_limit: {retention_limit!r}")
        else:
            keep = int(retention_limit)

        with self._lock:
            self._begin_immediate()
            try:
                exists = self.conn.execute(
                    "SELECT agent_id FROM mounted_agents WHERE agent_id = ?", (aid,)
                ).fetchone()
                if exists is None:
                    raise LookupError(f"Mounted agent not found: {agent_id}")

                fields = dict(runtime_fields or {})
                if display is not None:
                    fields["display"] = display
                if fields:
                    self._apply_mounted_agent_runtime_in_tx(aid, fields)
                else:
                    self.conn.execute(
                        "UPDATE mounted_agents SET updated_at = ? WHERE agent_id = ?",
                        (utc_now(), aid),
                    )

                if replace_items:
                    self.conn.execute(
                        "DELETE FROM mounted_agent_items WHERE agent_id = ?", (aid,)
                    )

                for item in items or []:
                    self._upsert_mounted_agent_item_in_tx(aid, item)

                if keep == 0:
                    self.conn.execute(
                        "DELETE FROM mounted_agent_items WHERE agent_id = ?", (aid,)
                    )
                else:
                    self.conn.execute(
                        """
                        DELETE FROM mounted_agent_items
                        WHERE agent_id = ?
                          AND id NOT IN (
                              SELECT id FROM mounted_agent_items
                              WHERE agent_id = ?
                              ORDER BY timestamp DESC, id DESC
                              LIMIT ?
                          )
                        """,
                        (aid, aid, keep),
                    )

                agent_row = self.conn.execute(
                    "SELECT * FROM mounted_agents WHERE agent_id = ?", (aid,)
                ).fetchone()
                item_rows = self.conn.execute(
                    """
                    SELECT * FROM mounted_agent_items
                    WHERE agent_id = ?
                    ORDER BY timestamp DESC, id DESC
                    LIMIT ?
                    """,
                    (aid, max(1, keep)),
                ).fetchall()
                self.conn.commit()
                return {
                    "agent": self._hydrate_mounted_agent(agent_row),  # type: ignore[arg-type]
                    "items": [self._hydrate_mounted_agent_item(r) for r in item_rows],
                }
            except Exception:
                if self.conn.in_transaction:
                    self.conn.rollback()
                raise
