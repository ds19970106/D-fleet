"""Generic Polling Agent runtime engine, plugin registry, scheduler, and state projection."""

from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import inspect
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from typing import Any, Callable

from .config import FleetConfig
from .db import (
    FleetDB,
    VALID_POLLER_FINDING_STATES,
    VALID_POLLER_STATUSES,
    _parse_utc,
    normalize_poller_id,
    utc_now,
)

# --- Sensitive data redaction ---

_REDACTED = "[REDACTED]"

_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.IGNORECASE,
)
_AUTH_SCHEME_RE = re.compile(
    r"\b(Bearer|Basic)\s+([A-Za-z0-9._~+/=-]{6,})",
    re.IGNORECASE,
)
_URL_SECRET_PARAM_RE = re.compile(
    r"([?&](?:OSSAccessKeyId|Signature|security-token|x-oss-signature|x-oss-security-token|"
    r"x-oss-credential|x-amz-signature|x-amz-security-token|x-amz-credential|"
    r"access_token|refresh_token|id_token|api_key|apikey|token|secret|password|passwd|auth)=)"
    r"([^&\s'\"<>]+)",
    re.IGNORECASE,
)
_JSON_SECRET_KV_RE = re.compile(
    r'("(?:authorization|x-api-key|api_key|apikey|access_token|refresh_token|id_token|'
    r'client_secret|app_secret|secret_key|access_key_secret|access_key_id|private_key|'
    r'auth_token|bearer_token|password|passwd|pwd|secret|token|signature|cookie)"\s*:\s*")'
    r'([^"]+)(")',
    re.IGNORECASE,
)
_PLAIN_SECRET_KV_RE = re.compile(
    r"(?<![A-Za-z0-9_-])"
    r"((?:authorization|x-api-key|api_key|apikey|access_token|refresh_token|id_token|"
    r"client_secret|app_secret|secret_key|access_key_secret|access_key_id|private_key|"
    r"auth_token|bearer_token|password|passwd|pwd|secret|token|signature)\s*[:=]\s*)"
    r"(?!\[REDACTED\])"
    r"(['\"]?)([^\s,;'\")}\]]+)(\2)",
    re.IGNORECASE,
)
_KNOWN_KEY_PREFIX_RE = re.compile(
    r"\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{16,}|AKIA[0-9A-Z]{16}|LTAI[A-Za-z0-9]{12,})\b"
)
_SENSITIVE_DICT_KEYS = frozenset(
    {
        "authorization",
        "x-api-key",
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "id_token",
        "client_secret",
        "app_secret",
        "secret_key",
        "access_key_secret",
        "access_key_id",
        "private_key",
        "auth_token",
        "bearer_token",
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "signature",
        "security_token",
        "security-token",
        "ossaccesskeyid",
        "cookie",
    }
)


def redact_sensitive_text(text: str) -> str:
    """Redact Bearer/Basic tokens, secret/password/API key fields, and OSS presigned query params."""
    if not text:
        return ""
    out = str(text)
    out = _PEM_PRIVATE_KEY_RE.sub("[REDACTED_PRIVATE_KEY]", out)
    out = _AUTH_SCHEME_RE.sub(lambda m: f"{m.group(1)} {_REDACTED}", out)
    out = _URL_SECRET_PARAM_RE.sub(lambda m: f"{m.group(1)}{_REDACTED}", out)
    out = _JSON_SECRET_KV_RE.sub(
        lambda m: m.group(0)
        if m.group(2) == _REDACTED
        else f"{m.group(1)}{_REDACTED}{m.group(3)}",
        out,
    )

    def _plain_repl(m: re.Match[str]) -> str:
        val = m.group(3)
        if val.lower() in ("bearer", "basic", "true", "false", "null", "none", ""):
            return m.group(0)
        return f"{m.group(1)}{m.group(2)}{_REDACTED}{m.group(4)}"

    out = _PLAIN_SECRET_KV_RE.sub(_plain_repl, out)
    out = _KNOWN_KEY_PREFIX_RE.sub(_REDACTED, out)
    return out


def redact_sensitive_data(value: Any) -> Any:
    """Recursively redact sensitive strings and secret-named keys in nested JSON-like structures."""
    if isinstance(value, str):
        return redact_sensitive_text(value)
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if key_str.strip().lower() in _SENSITIVE_DICT_KEYS and isinstance(v, str) and v.strip():
                sanitized[key_str] = _REDACTED
            else:
                sanitized[key_str] = redact_sensitive_data(v)
        return sanitized
    if isinstance(value, list):
        return [redact_sensitive_data(item) for item in value]
    if isinstance(value, tuple):
        return [redact_sensitive_data(item) for item in value]
    return value


# --- Standard Polling Agent data structures & plugin protocol ---

VALID_TICK_STATUSES = ("ok", "error", "auth_required")

_POLLER_KIND_MODEL_LABELS = {
    "game_server_sync_monitor": "sync-mon",
    "feishu_buglist_watcher": "bug-watch",
    "external_observer": "ext-obs",
    "custom_cmd": "cmd-poll",
}


@dataclass
class PollerFindingDraft:
    fingerprint: str
    source_key: str = ""
    error_code: str = ""
    game_id: str = ""
    replica_id: str = ""
    title: str = ""
    summary: str = ""
    anchor: dict[str, Any] = field(default_factory=dict)
    bug_record_id: str = ""
    bug_status: str = ""
    fleet_task_id: str = ""
    state: str = "detected"


@dataclass
class PollerTickResult:
    status: str = "ok"  # "ok" | "error" | "auth_required"
    summary: str = ""
    error: str = ""
    items_scanned: int = 0
    items_matched: int = 0
    actions_taken: int = 0
    new_cursor: dict[str, Any] | None = None
    findings: list[PollerFindingDraft] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)


PollerHandler = Callable[[FleetConfig, FleetDB, dict[str, Any], bool], PollerTickResult]

_HANDLER_REGISTRY_LOCK = threading.RLock()
_HANDLER_REGISTRY: dict[str, PollerHandler] = {}

_POLLER_LOCKS_GUARD = threading.Lock()
_POLLER_LOCKS: dict[tuple[str, str], threading.Lock] = {}


def register_poller_handler(kind: str, handler: PollerHandler) -> None:
    """Register a handler callable for a poller kind."""
    clean_kind = str(kind or "").strip()
    if not clean_kind:
        raise ValueError("poller kind must be a non-empty string")
    if not callable(handler):
        raise TypeError("handler must be callable")
    with _HANDLER_REGISTRY_LOCK:
        _HANDLER_REGISTRY[clean_kind] = handler


def unregister_poller_handler(kind: str) -> None:
    """Remove a registered poller handler (primarily for tests)."""
    clean_kind = str(kind or "").strip()
    if not clean_kind:
        return
    with _HANDLER_REGISTRY_LOCK:
        _HANDLER_REGISTRY.pop(clean_kind, None)


def get_poller_handler(kind: str) -> PollerHandler | None:
    clean_kind = str(kind or "").strip()
    if not clean_kind:
        return None
    with _HANDLER_REGISTRY_LOCK:
        return _HANDLER_REGISTRY.get(clean_kind)


def list_registered_poller_kinds() -> list[str]:
    with _HANDLER_REGISTRY_LOCK:
        return sorted(_HANDLER_REGISTRY.keys())


def _get_poller_lock(db: FleetDB, poller_id: str) -> threading.Lock:
    db_key = str(Path(db.db_path).expanduser().resolve())
    lock_key = (db_key, poller_id)
    with _POLLER_LOCKS_GUARD:
        lock = _POLLER_LOCKS.get(lock_key)
        if lock is None:
            lock = threading.Lock()
            _POLLER_LOCKS[lock_key] = lock
        return lock


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _coerce_utc(ts: datetime | str | float | int | None) -> datetime:
    if ts is None:
        return datetime.now(timezone.utc)
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    if isinstance(ts, (int, float)) and not isinstance(ts, bool):
        return datetime.fromtimestamp(float(ts), tz=timezone.utc)
    parsed = _parse_utc(str(ts))
    if parsed is None:
        raise ValueError(f"Invalid timestamp: {ts!r}")
    return parsed


def _draft_to_sanitized_dict(item: PollerFindingDraft | dict[str, Any]) -> dict[str, Any] | None:
    if isinstance(item, PollerFindingDraft):
        raw = asdict(item)
    elif isinstance(item, dict):
        raw = dict(item)
    else:
        return None
    fp = str(raw.get("fingerprint") or "").strip()
    if not fp:
        return None
    state = str(raw.get("state") or "detected").strip().lower()
    if state not in VALID_POLLER_FINDING_STATES:
        state = "detected"
    anchor = raw.get("anchor")
    safe_anchor = redact_sensitive_data(anchor) if isinstance(anchor, dict) else {}
    return {
        "fingerprint": fp,
        "source_key": redact_sensitive_text(str(raw.get("source_key") or "")),
        "error_code": redact_sensitive_text(str(raw.get("error_code") or "")),
        "game_id": redact_sensitive_text(str(raw.get("game_id") or "")),
        "replica_id": redact_sensitive_text(str(raw.get("replica_id") or "")),
        "title": redact_sensitive_text(str(raw.get("title") or "")),
        "summary": redact_sensitive_text(str(raw.get("summary") or "")),
        "anchor": safe_anchor,
        "bug_record_id": str(raw.get("bug_record_id") or "").strip(),
        "bug_status": str(raw.get("bug_status") or "").strip(),
        "fleet_task_id": str(raw.get("fleet_task_id") or "").strip(),
        "state": state,
    }


def _emit_poller_event_if_needed(
    db: FleetDB,
    *,
    poller_id: str,
    prev_status: str,
    final_status: str,
    new_findings: int,
    summary: str,
    error: str,
) -> bool:
    """Record a concise event only on status transitions or brand-new findings (anti-spam)."""
    status_changed = prev_status != final_status
    if not status_changed and new_findings <= 0:
        return False

    parts: list[str] = [f"Poller {poller_id}"]
    if status_changed:
        parts.append(f"status {prev_status} -> {final_status}")
    if new_findings > 0:
        parts.append(f"+{new_findings} new finding(s)")
    detail = error if final_status in ("error", "auth_required") and error else summary
    if detail:
        parts.append(detail[:200])

    event_kind = "poller_finding" if new_findings > 0 and not status_changed else "poller_status_changed"
    db.add_event(event_kind, " | ".join(parts))
    return True


# --- Built-in lightweight handlers ---


def external_observer_handler(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    dry_run: bool,
) -> PollerTickResult:
    """Observe externally heartbeating processes and flag stale heartbeats as error/stale."""
    _ = (cfg, db, dry_run)
    config = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    cursor = poller.get("cursor") if isinstance(poller.get("cursor"), dict) else {}
    interval_sec = max(10, int(poller.get("interval_sec") or 60))
    raw_timeout = config.get("heartbeat_timeout_sec")
    try:
        timeout_sec = max(10, int(raw_timeout)) if raw_timeout is not None else max(interval_sec * 3, 180)
    except (TypeError, ValueError):
        timeout_sec = max(interval_sec * 3, 180)

    now_dt = datetime.now(timezone.utc)
    last_hb_at = str(cursor.get("last_heartbeat_at") or "").strip()
    if not last_hb_at:
        if bool(config.get("require_heartbeat", False)):
            created_dt = _parse_utc(poller.get("created_at"))
            age_sec = max(0, int((now_dt - created_dt).total_seconds())) if created_dt else timeout_sec + 1
            if age_sec > timeout_sec:
                return PollerTickResult(
                    status="error",
                    summary=f"No external heartbeat received within {timeout_sec}s",
                    error=f"stale: no external heartbeat received ({age_sec}s > {timeout_sec}s)",
                    details={
                        "stale": True,
                        "heartbeat_received": False,
                        "age_sec": age_sec,
                        "timeout_sec": timeout_sec,
                    },
                )
        return PollerTickResult(
            status="ok",
            summary="Waiting for external heartbeat",
            details={
                "stale": False,
                "heartbeat_received": False,
                "timeout_sec": timeout_sec,
            },
        )

    hb_dt = _parse_utc(last_hb_at)
    if hb_dt is None:
        return PollerTickResult(
            status="error",
            summary="Invalid last_heartbeat_at timestamp",
            error=f"stale: invalid last_heartbeat_at={last_hb_at}",
            details={"stale": True, "last_heartbeat_at": last_hb_at, "timeout_sec": timeout_sec},
        )

    age_sec = max(0, int((now_dt - hb_dt).total_seconds()))
    if age_sec > timeout_sec:
        return PollerTickResult(
            status="error",
            summary=f"External heartbeat stale ({age_sec}s > {timeout_sec}s)",
            error=f"stale: heartbeat timed out ({age_sec}s > {timeout_sec}s, last={last_hb_at})",
            details={
                "stale": True,
                "heartbeat_received": True,
                "heartbeat_age_sec": age_sec,
                "timeout_sec": timeout_sec,
                "last_heartbeat_at": last_hb_at,
            },
        )

    hb_status = str(cursor.get("last_heartbeat_status") or "ok").strip().lower()
    if hb_status not in VALID_TICK_STATUSES:
        hb_status = "ok"
    hb_summary = str(cursor.get("last_heartbeat_summary") or f"External heartbeat healthy ({age_sec}s ago)")
    hb_error = str(cursor.get("last_heartbeat_error") or "")
    return PollerTickResult(
        status=hb_status,
        summary=hb_summary,
        error=hb_error,
        details={
            "stale": False,
            "heartbeat_received": True,
            "heartbeat_age_sec": age_sec,
            "timeout_sec": timeout_sec,
            "last_heartbeat_at": last_hb_at,
        },
    )


def custom_cmd_handler(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    dry_run: bool,
) -> PollerTickResult:
    """Execute a controlled non-shell argv command and parse its JSON stdout into PollerTickResult."""
    _ = (cfg, db)
    config = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    argv = config.get("argv")
    if not isinstance(argv, list) or not argv or not all(isinstance(x, str) and x for x in argv):
        return PollerTickResult(
            status="error",
            summary="Invalid custom_cmd config",
            error="custom_cmd requires config.argv as a non-empty list of strings (shell=False)",
        )

    raw_timeout = config.get("timeout_sec", 30)
    try:
        timeout_sec = max(1, min(300, int(raw_timeout)))
    except (TypeError, ValueError):
        timeout_sec = 30

    cwd_val = config.get("cwd")
    cwd_str: str | None = None
    if cwd_val:
        cwd_path = Path(str(cwd_val)).expanduser()
        if not cwd_path.exists() or not cwd_path.is_dir():
            return PollerTickResult(
                status="error",
                summary="Invalid custom_cmd cwd",
                error=f"custom_cmd cwd does not exist: {cwd_path}",
            )
        cwd_str = str(cwd_path)

    env = dict(os.environ)
    env["HERDR_POLLER_ID"] = str(poller.get("id") or "")
    env["HERDR_POLLER_DRY_RUN"] = "1" if dry_run else "0"
    env["HERDR_POLLER_CURSOR_JSON"] = json.dumps(poller.get("cursor") or {}, ensure_ascii=False)

    try:
        proc = subprocess.run(
            argv,
            shell=False,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            cwd=cwd_str,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return PollerTickResult(
            status="error",
            summary=f"custom_cmd timed out after {timeout_sec}s",
            error=f"custom_cmd timed out after {timeout_sec}s",
            details={"timeout_sec": timeout_sec},
        )
    except OSError as exc:
        return PollerTickResult(
            status="error",
            summary="custom_cmd failed to spawn",
            error=redact_sensitive_text(f"custom_cmd spawn error: {exc}"),
        )

    stdout = (proc.stdout or "").strip()
    stderr = (proc.stderr or "").strip()

    parsed: dict[str, Any] | None = None
    if stdout:
        try:
            obj = json.loads(stdout)
            if isinstance(obj, dict):
                parsed = obj
        except json.JSONDecodeError:
            parsed = None

    if proc.returncode != 0:
        if parsed and str(parsed.get("status") or "").strip().lower() in VALID_TICK_STATUSES:
            pass
        else:
            err_msg = redact_sensitive_text(stderr or stdout or f"exit code {proc.returncode}")
            return PollerTickResult(
                status="error",
                summary=f"custom_cmd exited with code {proc.returncode}",
                error=err_msg,
                details={"returncode": proc.returncode},
            )

    if not stdout:
        return PollerTickResult(status="ok", summary="custom_cmd succeeded (empty output)")

    if parsed is None:
        return PollerTickResult(
            status="error",
            summary="custom_cmd output is not a JSON object",
            error="custom_cmd stdout must be a valid JSON object",
            details={"stdout_preview": redact_sensitive_text(stdout[:240])},
        )

    status = str(parsed.get("status") or "ok").strip().lower()
    if status not in VALID_TICK_STATUSES:
        status = "error"

    drafts: list[PollerFindingDraft] = []
    for raw_f in parsed.get("findings") or []:
        if not isinstance(raw_f, dict):
            continue
        fp = str(raw_f.get("fingerprint") or "").strip()
        if not fp:
            continue
        drafts.append(
            PollerFindingDraft(
                fingerprint=fp,
                source_key=str(raw_f.get("source_key") or ""),
                error_code=str(raw_f.get("error_code") or ""),
                game_id=str(raw_f.get("game_id") or ""),
                replica_id=str(raw_f.get("replica_id") or ""),
                title=str(raw_f.get("title") or ""),
                summary=str(raw_f.get("summary") or ""),
                anchor=raw_f.get("anchor") if isinstance(raw_f.get("anchor"), dict) else {},
                bug_record_id=str(raw_f.get("bug_record_id") or ""),
                bug_status=str(raw_f.get("bug_status") or ""),
                fleet_task_id=str(raw_f.get("fleet_task_id") or ""),
                state=str(raw_f.get("state") or "detected"),
            )
        )

    raw_cursor = parsed.get("new_cursor")
    new_cursor = raw_cursor if isinstance(raw_cursor, dict) else None
    raw_details = parsed.get("details")
    details = raw_details if isinstance(raw_details, dict) else {}

    return PollerTickResult(
        status=status,
        summary=str(parsed.get("summary") or ""),
        error=str(parsed.get("error") or ""),
        items_scanned=max(0, int(parsed.get("items_scanned") or 0)),
        items_matched=max(0, int(parsed.get("items_matched") or 0)),
        actions_taken=max(0, int(parsed.get("actions_taken") or 0)),
        new_cursor=new_cursor,
        findings=drafts,
        details=details,
    )


register_poller_handler("external_observer", external_observer_handler)
register_poller_handler("custom_cmd", custom_cmd_handler)


# --- Execution engine & scheduler ---


def _invoke_poller_handler(
    handler: PollerHandler,
    cfg: FleetConfig,
    db: FleetDB,
    poller_snapshot: dict[str, Any],
    dry_run: bool,
    *,
    herdr: Any = None,
) -> PollerTickResult:
    if herdr is not None:
        try:
            sig = inspect.signature(handler)
            if "herdr_client" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            ):
                return handler(cfg, db, poller_snapshot, dry_run, herdr_client=herdr)  # type: ignore[call-arg]
        except (TypeError, ValueError):
            pass
    return handler(cfg, db, poller_snapshot, dry_run)


def run_poller_once(
    cfg: FleetConfig,
    db: FleetDB,
    poller_id: str,
    *,
    dry_run: bool = False,
    force: bool = False,
    herdr: Any = None,
) -> dict[str, Any]:
    """Run a single poller tick with in-process non-blocking lock, redaction, and atomic persistence."""
    pid = normalize_poller_id(poller_id)
    initial_poller = db.get_poller(pid)
    if initial_poller is None:
        raise ValueError(f"Poller not found: {poller_id}")

    if not initial_poller["enabled"] and not force and not dry_run:
        return {
            "ok": False,
            "skipped": True,
            "reason": "disabled",
            "poller_id": pid,
            "poller": initial_poller,
        }

    lock = _get_poller_lock(db, pid)
    if not lock.acquire(blocking=False):
        return {
            "ok": False,
            "skipped": True,
            "reason": "already_running",
            "poller_id": pid,
        }

    try:
        poller = db.get_poller(pid)
        if poller is None:
            raise ValueError(f"Poller not found: {poller_id}")

        prev_status = str(poller.get("status") or "idle")
        started_dt = datetime.now(timezone.utc)
        started_at = _format_utc(started_dt)
        t0 = time.monotonic()

        handler = get_poller_handler(str(poller.get("kind") or ""))
        if handler is None:
            finished_dt = datetime.now(timezone.utc)
            finished_at = _format_utc(finished_dt)
            duration_ms = max(0, int((time.monotonic() - t0) * 1000))
            err_msg = redact_sensitive_text(
                f"No handler registered for poller kind: {poller.get('kind')}"
            )
            if dry_run:
                run_row = db.record_poller_run(
                    pid,
                    started_at=started_at,
                    finished_at=finished_at,
                    status="dry_run",
                    duration_ms=duration_ms,
                    summary="dry_run failed: missing handler",
                    error=err_msg,
                    details={"dry_run": True, "handler_status": "error"},
                )
                return {
                    "ok": False,
                    "skipped": False,
                    "dry_run": True,
                    "poller_id": pid,
                    "status": "error",
                    "summary": "dry_run failed: missing handler",
                    "error": err_msg,
                    "cursor_advanced": False,
                    "findings": [],
                    "new_findings": 0,
                    "run": run_row,
                    "poller": db.get_poller(pid),
                }

            next_run_at = _format_utc(
                finished_dt + timedelta(seconds=int(poller.get("interval_sec") or 60))
            )
            commit_res = db.commit_poller_tick(
                pid,
                runtime_fields={
                    "status": "error",
                    "last_run_at": finished_at,
                    "next_run_at": next_run_at,
                    "last_duration_ms": duration_ms,
                    "inc_run_count": 1,
                    "inc_error_count": 1,
                    "last_summary": err_msg[:240],
                    "last_error": err_msg,
                },
                new_cursor=None,
                findings=[],
                run_record={
                    "started_at": started_at,
                    "finished_at": finished_at,
                    "status": "error",
                    "duration_ms": duration_ms,
                    "summary": err_msg[:240],
                    "error": err_msg,
                    "details": {"missing_handler": True},
                },
            )
            _emit_poller_event_if_needed(
                db,
                poller_id=pid,
                prev_status=prev_status,
                final_status="error",
                new_findings=0,
                summary=err_msg[:240],
                error=err_msg,
            )
            return {
                "ok": False,
                "skipped": False,
                "dry_run": False,
                "poller_id": pid,
                "status": "error",
                "summary": err_msg[:240],
                "error": err_msg,
                "cursor_advanced": False,
                "findings": [],
                "new_findings": 0,
                "run": commit_res["run"],
                "poller": commit_res["poller"],
            }

        if not dry_run:
            db.update_poller_runtime(pid, status="polling")

        poller_snapshot = copy.deepcopy(poller)
        try:
            tick_result = _invoke_poller_handler(
                handler, cfg, db, poller_snapshot, bool(dry_run), herdr=herdr
            )
            if not isinstance(tick_result, PollerTickResult):
                raise TypeError(
                    f"Poller handler for '{poller['kind']}' must return PollerTickResult, "
                    f"got {type(tick_result).__name__}"
                )
        except Exception as exc:
            finished_dt = datetime.now(timezone.utc)
            finished_at = _format_utc(finished_dt)
            duration_ms = max(0, int((time.monotonic() - t0) * 1000))
            err_msg = redact_sensitive_text(f"{type(exc).__name__}: {exc}")
            summary_msg = f"Exception: {err_msg}"[:240]

            if dry_run:
                run_row = db.record_poller_run(
                    pid,
                    started_at=started_at,
                    finished_at=finished_at,
                    status="dry_run",
                    duration_ms=duration_ms,
                    summary=summary_msg,
                    error=err_msg,
                    details={
                        "dry_run": True,
                        "handler_status": "error",
                        "exception_type": type(exc).__name__,
                    },
                )
                return {
                    "ok": False,
                    "skipped": False,
                    "dry_run": True,
                    "poller_id": pid,
                    "status": "error",
                    "summary": summary_msg,
                    "error": err_msg,
                    "cursor_advanced": False,
                    "findings": [],
                    "new_findings": 0,
                    "run": run_row,
                    "poller": db.get_poller(pid),
                }

            next_run_at = _format_utc(
                finished_dt + timedelta(seconds=int(poller.get("interval_sec") or 60))
            )
            commit_res = db.commit_poller_tick(
                pid,
                runtime_fields={
                    "status": "error",
                    "last_run_at": finished_at,
                    "next_run_at": next_run_at,
                    "last_duration_ms": duration_ms,
                    "inc_run_count": 1,
                    "inc_error_count": 1,
                    "last_summary": summary_msg,
                    "last_error": err_msg,
                },
                new_cursor=None,  # Never advance cursor on exception
                findings=[],
                run_record={
                    "started_at": started_at,
                    "finished_at": finished_at,
                    "status": "error",
                    "duration_ms": duration_ms,
                    "summary": summary_msg,
                    "error": err_msg,
                    "details": {"exception_type": type(exc).__name__},
                },
            )
            _emit_poller_event_if_needed(
                db,
                poller_id=pid,
                prev_status=prev_status,
                final_status="error",
                new_findings=0,
                summary=summary_msg,
                error=err_msg,
            )
            return {
                "ok": False,
                "skipped": False,
                "dry_run": False,
                "poller_id": pid,
                "status": "error",
                "summary": summary_msg,
                "error": err_msg,
                "cursor_advanced": False,
                "findings": [],
                "new_findings": 0,
                "run": commit_res["run"],
                "poller": commit_res["poller"],
            }

        finished_dt = datetime.now(timezone.utc)
        finished_at = _format_utc(finished_dt)
        duration_ms = max(0, int((time.monotonic() - t0) * 1000))

        tick_status = str(tick_result.status or "ok").strip().lower()
        if tick_status not in VALID_TICK_STATUSES:
            tick_status = "error"
            raw_err = tick_result.error or f"Invalid tick status returned: {tick_result.status!r}"
        else:
            raw_err = tick_result.error or ""

        safe_summary = redact_sensitive_text(str(tick_result.summary or ""))
        safe_error = redact_sensitive_text(str(raw_err))
        safe_details = (
            redact_sensitive_data(tick_result.details)
            if isinstance(tick_result.details, dict)
            else {}
        )
        items_scanned = max(0, int(tick_result.items_scanned or 0))
        items_matched = max(0, int(tick_result.items_matched or 0))
        actions_taken = max(0, int(tick_result.actions_taken or 0))

        sanitized_findings: list[dict[str, Any]] = []
        for draft in tick_result.findings or []:
            sd = _draft_to_sanitized_dict(draft)
            if sd is not None:
                sanitized_findings.append(sd)

        if dry_run:
            # Dry-run MUST NOT mutate poller cursor, findings, or persistent poller status/counters.
            dry_details = dict(safe_details)
            dry_details["dry_run"] = True
            dry_details["handler_status"] = tick_status
            dry_details["findings_preview_count"] = len(sanitized_findings)
            run_row = db.record_poller_run(
                pid,
                started_at=started_at,
                finished_at=finished_at,
                status="dry_run",
                duration_ms=duration_ms,
                items_scanned=items_scanned,
                items_matched=items_matched,
                actions_taken=actions_taken,
                summary=safe_summary,
                error=safe_error,
                details=dry_details,
            )
            return {
                "ok": tick_status == "ok",
                "skipped": False,
                "dry_run": True,
                "poller_id": pid,
                "status": tick_status,
                "summary": safe_summary,
                "error": safe_error,
                "items_scanned": items_scanned,
                "items_matched": items_matched,
                "actions_taken": actions_taken,
                "cursor_advanced": False,
                "proposed_cursor": (
                    redact_sensitive_data(tick_result.new_cursor)
                    if isinstance(tick_result.new_cursor, dict)
                    else None
                ),
                "findings": sanitized_findings,
                "new_findings": 0,
                "run": run_row,
                "poller": db.get_poller(pid),
            }

        # Cursor rollback-safety invariant:
        # Advance cursor ONLY on non-dry-run, healthy ("ok") completion with dict new_cursor.
        should_advance_cursor = (
            tick_status == "ok"
            and tick_result.new_cursor is not None
            and isinstance(tick_result.new_cursor, dict)
        )
        next_cursor = (
            redact_sensitive_data(tick_result.new_cursor) if should_advance_cursor else None
        )
        findings_to_persist = sanitized_findings if tick_status != "auth_required" else []

        next_run_at = _format_utc(
            finished_dt + timedelta(seconds=int(poller.get("interval_sec") or 60))
        )
        hit_inc = max(items_matched, len(findings_to_persist)) if tick_status == "ok" else 0
        err_inc = 1 if tick_status in ("error", "auth_required") else 0
        last_err_to_store = safe_error if tick_status in ("error", "auth_required") else ""
        last_sum_to_store = safe_summary or (safe_error[:240] if last_err_to_store else "")

        latest_poller = db.get_poller(pid)
        final_status = (
            "paused"
            if (
                latest_poller is not None
                and not latest_poller["enabled"]
                and not force
                and tick_status == "ok"
            )
            else tick_status
        )

        commit_res = db.commit_poller_tick(
            pid,
            runtime_fields={
                "status": final_status,
                "last_run_at": finished_at,
                "next_run_at": next_run_at,
                "last_duration_ms": duration_ms,
                "inc_run_count": 1,
                "inc_hit_count": hit_inc,
                "inc_error_count": err_inc,
                "last_summary": last_sum_to_store,
                "last_error": last_err_to_store,
            },
            new_cursor=next_cursor,
            findings=findings_to_persist,
            run_record={
                "started_at": started_at,
                "finished_at": finished_at,
                "status": tick_status,
                "duration_ms": duration_ms,
                "items_scanned": items_scanned,
                "items_matched": items_matched,
                "actions_taken": actions_taken,
                "summary": last_sum_to_store,
                "error": last_err_to_store,
                "details": safe_details,
            },
        )

        _emit_poller_event_if_needed(
            db,
            poller_id=pid,
            prev_status=prev_status,
            final_status=final_status,
            new_findings=int(commit_res["new_findings"]),
            summary=last_sum_to_store,
            error=last_err_to_store,
        )

        return {
            "ok": tick_status == "ok",
            "skipped": False,
            "dry_run": False,
            "poller_id": pid,
            "status": final_status,
            "summary": last_sum_to_store,
            "error": last_err_to_store,
            "items_scanned": items_scanned,
            "items_matched": items_matched,
            "actions_taken": actions_taken,
            "cursor_advanced": should_advance_cursor,
            "findings": commit_res["findings"],
            "new_findings": int(commit_res["new_findings"]),
            "run": commit_res["run"],
            "poller": commit_res["poller"],
        }
    finally:
        lock.release()


def run_due_pollers(
    cfg: FleetConfig,
    *,
    now_ts: datetime | str | float | int | None = None,
    db: FleetDB | None = None,
    herdr: Any = None,
) -> dict[str, Any]:
    """Trigger all enabled pollers whose next_run_at <= now (or never run), isolating per-poller failures."""
    now_dt = _coerce_utc(now_ts)
    owns_db = db is None
    active_db = db if db is not None else FleetDB(cfg.db_path)
    try:
        enabled_pollers = active_db.list_pollers(enabled_only=True)
        due_pollers: list[dict[str, Any]] = []
        for p in enabled_pollers:
            next_raw = p.get("next_run_at")
            if not next_raw:
                due_pollers.append(p)
                continue
            next_dt = _parse_utc(next_raw)
            if next_dt is None or next_dt <= now_dt:
                due_pollers.append(p)

        results: list[dict[str, Any]] = []
        executed_count = 0
        skipped_count = 0
        error_count = 0

        for p in due_pollers:
            pid = str(p["id"])
            try:
                res = run_poller_once(cfg, active_db, pid, herdr=herdr)
                results.append(res)
                if res.get("skipped"):
                    skipped_count += 1
                else:
                    executed_count += 1
                    if not res.get("ok"):
                        error_count += 1
            except Exception as exc:
                error_count += 1
                err_msg = redact_sensitive_text(f"{type(exc).__name__}: {exc}")
                results.append(
                    {
                        "ok": False,
                        "skipped": False,
                        "poller_id": pid,
                        "status": "error",
                        "error": err_msg,
                    }
                )

        return {
            "now": _format_utc(now_dt),
            "due_count": len(due_pollers),
            "executed_count": executed_count,
            "skipped_count": skipped_count,
            "error_count": error_count,
            "results": results,
        }
    finally:
        if owns_db:
            active_db.close()


def record_poller_heartbeat(
    db: FleetDB,
    poller_id: str,
    *,
    status: str = "ok",
    summary: str = "",
    error: str = "",
    duration_ms: int = 0,
    items_scanned: int = 0,
    items_matched: int = 0,
    actions_taken: int = 0,
    cursor: dict[str, Any] | None = None,
    findings: list[PollerFindingDraft | dict[str, Any]] | None = None,
    details: dict[str, Any] | None = None,
    name: str | None = None,
    interval_sec: int | None = None,
    auto_create: bool = False,
) -> dict[str, Any]:
    """Ingest a status/metrics/findings heartbeat from an external polling process."""
    pid = normalize_poller_id(poller_id)
    poller = db.get_poller(pid)
    if poller is None:
        if auto_create:
            poller = db.upsert_poller(
                pid,
                name=name or pid,
                kind="external_observer",
                interval_sec=interval_sec or 60,
            )
        else:
            raise ValueError(f"Poller not found: {poller_id}")

    prev_status = str(poller.get("status") or "idle")
    clean_status = str(status or "ok").strip().lower()
    if clean_status not in VALID_TICK_STATUSES:
        raise ValueError(
            f"Invalid heartbeat status {status!r}. Expected one of {VALID_TICK_STATUSES}"
        )

    now_dt = datetime.now(timezone.utc)
    now_iso = _format_utc(now_dt)
    eff_interval = int(poller.get("interval_sec") or 60)
    next_run_at = _format_utc(now_dt + timedelta(seconds=eff_interval))

    safe_summary = redact_sensitive_text(str(summary or ""))
    safe_error = redact_sensitive_text(str(error or ""))
    safe_details = redact_sensitive_data(details) if isinstance(details, dict) else {}

    sanitized_findings: list[dict[str, Any]] = []
    if clean_status != "auth_required":
        for item in findings or []:
            sd = _draft_to_sanitized_dict(item)
            if sd is not None:
                sanitized_findings.append(sd)

    merged_cursor = copy.deepcopy(poller.get("cursor") or {})
    if clean_status == "ok" and isinstance(cursor, dict):
        merged_cursor.update(redact_sensitive_data(cursor))
    merged_cursor["last_heartbeat_at"] = now_iso
    merged_cursor["last_heartbeat_status"] = clean_status
    merged_cursor["last_heartbeat_summary"] = safe_summary
    merged_cursor["last_heartbeat_error"] = safe_error

    hit_inc = max(int(items_matched or 0), len(sanitized_findings)) if clean_status == "ok" else 0
    err_inc = 1 if clean_status in ("error", "auth_required") else 0
    last_err = safe_error if clean_status in ("error", "auth_required") else ""
    last_sum = safe_summary or (safe_error[:240] if last_err else "Heartbeat received")

    commit_res = db.commit_poller_tick(
        pid,
        runtime_fields={
            "status": clean_status,
            "last_run_at": now_iso,
            "next_run_at": next_run_at,
            "last_duration_ms": max(0, int(duration_ms or 0)),
            "inc_run_count": 1,
            "inc_hit_count": hit_inc,
            "inc_error_count": err_inc,
            "last_summary": last_sum,
            "last_error": last_err,
        },
        new_cursor=merged_cursor,
        findings=sanitized_findings,
        run_record={
            "started_at": now_iso,
            "finished_at": now_iso,
            "status": clean_status,
            "duration_ms": max(0, int(duration_ms or 0)),
            "items_scanned": max(0, int(items_scanned or 0)),
            "items_matched": max(0, int(items_matched or 0)),
            "actions_taken": max(0, int(actions_taken or 0)),
            "summary": last_sum,
            "error": last_err,
            "details": {**safe_details, "heartbeat": True},
        },
    )

    _emit_poller_event_if_needed(
        db,
        poller_id=pid,
        prev_status=prev_status,
        final_status=clean_status,
        new_findings=int(commit_res["new_findings"]),
        summary=last_sum,
        error=last_err,
    )

    return {
        "ok": clean_status == "ok",
        "poller_id": pid,
        "status": clean_status,
        "poller": commit_res["poller"],
        "run": commit_res["run"],
        "findings": commit_res["findings"],
        "new_findings": int(commit_res["new_findings"]),
    }


# --- Dashboard / API state projection ---


def poller_to_agent_entry(poller: dict[str, Any]) -> dict[str, Any]:
    """Project a poller record into a unified online-Agent display object for the dashboard sidebar."""
    pid = str(poller.get("id") or "")
    kind = str(poller.get("kind") or "poller")
    raw_status = str(poller.get("status") or "idle").strip().lower()
    if raw_status not in VALID_POLLER_STATUSES:
        raw_status = "idle"
    enabled = bool(poller.get("enabled", True))

    if not enabled or raw_status == "paused":
        display_status = "waiting"
        herdr_status = "idle"
        stalled = False
    elif raw_status == "polling":
        display_status = "working"
        herdr_status = "working"
        stalled = False
    elif raw_status in ("error", "auth_required"):
        display_status = "blocked"
        herdr_status = "blocked"
        stalled = True
    else:
        # "ok" | "idle"
        display_status = "idle"
        herdr_status = "idle"
        stalled = False

    last_error = redact_sensitive_text(str(poller.get("last_error") or ""))
    last_summary = redact_sensitive_text(str(poller.get("last_summary") or ""))
    alert_reason = last_error if raw_status in ("error", "auth_required") else ""
    if raw_status == "auth_required" and not alert_reason:
        alert_reason = "Authentication required"

    return {
        "name": str(poller.get("name") or pid),
        "poller_id": pid,
        "pane_id": "",
        "workspace_id": "",
        "workspace_label": "poller",
        "agent_kind": "poller",
        "poller_kind": kind,
        "model": _POLLER_KIND_MODEL_LABELS.get(kind, kind[:12]),
        "profile": kind,
        "auth_pool": "",
        "herdr_status": herdr_status,
        "display_status": display_status,
        "poller_status": raw_status,
        "stalled": stalled,
        "alert_reason": alert_reason,
        "summary": last_summary,
        "task_id": "",
        "subtask_id": pid,
        "subtask_status": raw_status,
        "branch": "",
        "started_at": poller.get("last_run_at") or poller.get("created_at") or "",
        "next_run_at": poller.get("next_run_at"),
        "cwd": "",
        "role": "poller",
        "enabled": enabled,
        "counts": dict(poller.get("counts") or {}),
    }


def build_poller_agent_entries(
    pollers: list[dict[str, Any]],
    *,
    active_only: bool = True,
) -> list[dict[str, Any]]:
    """Convert pollers into unified display objects for the right-hand Online Agents panel."""
    entries: list[dict[str, Any]] = []
    for p in pollers:
        if active_only and not bool(p.get("enabled", True)):
            continue
        entries.append(poller_to_agent_entry(p))
    return entries


def build_pollers_state_payload(
    db: FleetDB,
    *,
    preview_limit: int = 5,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build (pollers, poller_summary) directly consumable by /api/state and dashboard HTML."""
    raw_pollers = db.list_pollers()
    counts_by_poller = db.get_poller_finding_counts()

    pollers_payload: list[dict[str, Any]] = []
    summary: dict[str, Any] = {
        "total": len(raw_pollers),
        "enabled": 0,
        "polling": 0,
        "ok": 0,
        "error": 0,
        "auth_required": 0,
        "paused": 0,
        "idle": 0,
        "total_findings": 0,
        "open_bugs": 0,
        "bugs_created": 0,
        "fleet_dispatched": 0,
        "fixing": 0,
        "fixed": 0,
    }

    for p in raw_pollers:
        pid = str(p["id"])
        status = str(p.get("status") or "idle").strip().lower()
        enabled = bool(p.get("enabled"))
        if enabled:
            summary["enabled"] += 1
        if status in ("polling", "ok", "error", "auth_required", "paused", "idle"):
            summary[status] += 1

        raw_counts = counts_by_poller.get(pid) or {}
        counts = {
            "total_findings": int(raw_counts.get("total_findings", 0)),
            "open_bugs": int(raw_counts.get("open_bugs", 0)),
            "fixing": int(raw_counts.get("fixing", 0)),
            "fixed": int(raw_counts.get("fixed", 0)),
            "bugs_created": int(raw_counts.get("bugs_created", 0)),
            "fleet_dispatched": int(raw_counts.get("fleet_dispatched", 0)),
        }
        summary["total_findings"] += counts["total_findings"]
        summary["open_bugs"] += counts["open_bugs"]
        summary["bugs_created"] += counts["bugs_created"]
        summary["fleet_dispatched"] += counts["fleet_dispatched"]
        summary["fixing"] += counts["fixing"]
        summary["fixed"] += counts["fixed"]

        recent_rows = db.list_poller_findings(pid, limit=max(1, int(preview_limit or 5)))
        recent_preview = [
            {
                "id": f["id"],
                "fingerprint": f["fingerprint"],
                "source_key": f["source_key"],
                "error_code": f["error_code"],
                "game_id": f["game_id"],
                "replica_id": f["replica_id"],
                "title": redact_sensitive_text(f["title"]),
                "summary": redact_sensitive_text(f["summary"]),
                "bug_record_id": f["bug_record_id"],
                "bug_status": f["bug_status"],
                "fleet_task_id": f["fleet_task_id"],
                "state": f["state"],
                "occurrence_count": f["occurrence_count"],
                "first_seen_at": f["first_seen_at"],
                "last_seen_at": f["last_seen_at"],
            }
            for f in recent_rows
        ]

        item = {
            **p,
            "last_summary": redact_sensitive_text(str(p.get("last_summary") or "")),
            "last_error": redact_sensitive_text(str(p.get("last_error") or "")),
            "counts": counts,
            "recent_findings_preview": recent_preview,
        }
        item["agent_entry"] = poller_to_agent_entry(item)
        pollers_payload.append(item)

    summary["active_agents"] = build_poller_agent_entries(pollers_payload, active_only=True)
    return pollers_payload, summary
