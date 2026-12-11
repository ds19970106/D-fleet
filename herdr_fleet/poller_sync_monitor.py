"""Polling handler for game-server sync errors and Feishu Bug List publication."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any, Callable, Sequence

from .config import FleetConfig, get_hmh_bin_env
from .db import FleetDB, _parse_utc, utc_now
from .mounted_agents import MAX_ITEMS_PER_REPORT, register_mounted_display_adapter
from .pollers import (
    PollerFindingDraft,
    PollerTickResult,
    redact_sensitive_text,
    register_poller_handler,
)

DEFAULT_ERROR_CODE_PREFIXES = (
    "NET-SYNC",
    "NET-HOST",
    "NET-OWN",
    "NET-RPC",
    "NET-CP",
    "NET-TICK",
    "NET-TRANSPORT",
    "NET-AUTH",
    "NET-IN",
    "NET-AOI",
    "NET-TAG",
    "MOUNT-",
    "FATAL-",
)

_AUTH_MARKERS = (
    "unauthorized",
    "not_logged_in",
    "not logged in",
    "session_expired",
    "session expired",
    "token expired",
    "invalid access token",
    "invalid token",
    "auth login",
    "登录已过期",
    "登录无效",
    "未登录",
)

_UNSUPPORTED_MARKERS = (
    "404",
    "not_found",
    "not found",
    "unknown command",
    "unrecognized subcommand",
    "not supported",
    "unsupported",
    "尚未部署",
)

_LARK_AUTH_MARKERS = _AUTH_MARKERS + (
    "99991663",
    "99991661",
    "99991668",
    "invalid access token",
    "token invalid",
)

_CLOSED_BUG_STATUSES = frozenset(
    {
        "已修复",
        "已关闭",
        "修复完成",
        "完成",
        "done",
        "closed",
        "fixed",
        "resolved",
        "ignored",
    }
)

_OPEN_FINDING_STATES = frozenset({"bug_created", "assigned", "dispatched", "fixing"})

_TS_PREFIX_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z)\s+(.*)$"
)
_NET_CODE_RE = re.compile(r"\bNET-[A-Z][A-Z0-9]*-[0-9]+\b", re.IGNORECASE)
_MOUNT_CODE_RE = re.compile(r"\bMOUNT-[0-9]+\b", re.IGNORECASE)
_CONTENT_CODE_RE = re.compile(r"\bCONTENT-(?:[A-Z][A-Z0-9]*-)?[0-9]+\b", re.IGNORECASE)
_FATAL_SIGNAL_RE = re.compile(
    r"\[ange_dedicated\]\s*fatal signal\s+([A-Za-z][A-Za-z0-9]*)", re.IGNORECASE
)
_ANCHOR_RE = re.compile(r"\[(?:ANGE-ERROR-ANCHOR|ANGE_ERROR_ANCHOR)\]\s*(.*)$", re.IGNORECASE)

_RFC3339_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\b")
_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_HEX64_RE = re.compile(r"\b[0-9a-fA-F]{64}\b")
_HEX_ADDR_RE = re.compile(r"\b0x[0-9a-fA-F]+\b")
_VOLATILE_KV_RE = re.compile(
    r"\b(?:connection|conn|tick|frame|seq|generation|transfer|entity|pid|port)=[0-9]+\b",
    re.IGNORECASE,
)
_VOLATILE_BRACKET_RE = re.compile(r"\[connection=[0-9]+\]", re.IGNORECASE)
_STANDALONE_NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_-])[0-9]+(?![A-Za-z0-9_-])")

_STRIPPED_ANCHOR_KEYS = frozenset({"connected_identities", "server_endpoint", "udp_port"})


@dataclass
class _CommandResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _default_cmd_runner(argv: Sequence[str], *, timeout: float = 30.0) -> _CommandResult:
    proc = subprocess.run(
        list(argv),
        shell=False,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=dict(os.environ),
    )
    return _CommandResult(proc.returncode, proc.stdout or "", proc.stderr or "")


def _call_runner(
    runner: Callable[..., Any], argv: Sequence[str], timeout: float
) -> _CommandResult:
    """Invoke an injected runner while tolerating simple ``runner(argv)`` stubs."""
    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(runner)
        accepts_kwargs = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
        if "timeout" in sig.parameters or accepts_kwargs:
            kwargs["timeout"] = timeout
    except (TypeError, ValueError):
        kwargs["timeout"] = timeout

    try:
        try:
            raw = runner(list(argv), **kwargs)
        except TypeError:
            if not kwargs:
                raise
            raw = runner(list(argv))
    except subprocess.TimeoutExpired:
        return _CommandResult(124, "", f"command timed out after {timeout:g}s")
    except OSError as exc:
        return _CommandResult(127, "", f"command spawn error: {exc}")

    if isinstance(raw, _CommandResult):
        return raw
    if isinstance(raw, dict):
        return _CommandResult(
            int(raw.get("returncode", raw.get("code", 0)) or 0),
            str(raw.get("stdout", "") or ""),
            str(raw.get("stderr", "") or ""),
        )
    if isinstance(raw, tuple):
        if len(raw) == 3:
            return _CommandResult(int(raw[0]), str(raw[1] or ""), str(raw[2] or ""))
        if len(raw) == 2:
            return _CommandResult(int(raw[0]), str(raw[1] or ""), "")
    return _CommandResult(
        int(getattr(raw, "returncode", 0) or 0),
        str(getattr(raw, "stdout", "") or ""),
        str(getattr(raw, "stderr", "") or ""),
    )


def _parse_json(text: str) -> Any:
    raw = str(text or "").strip()
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        pass
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        try:
            return json.loads(raw[start : end + 1])
        except (json.JSONDecodeError, TypeError):
            return None
    return None


def _sanitize_anchor(anchor: dict[str, Any] | None) -> dict[str, Any]:
    """Return a copy of ``anchor`` without private/network keys and a
    normalized ``server_image`` (blank or missing becomes ``"unknown"``)."""
    cleaned = {
        key: value
        for key, value in (anchor or {}).items()
        if key not in _STRIPPED_ANCHOR_KEYS
    }
    cleaned["server_image"] = str(cleaned.get("server_image") or "").strip() or "unknown"
    return cleaned


def _envelope_error_text(doc: Any) -> str:
    if not isinstance(doc, dict):
        return ""
    err = doc.get("error")
    if isinstance(err, dict):
        return " ".join(str(err.get(k) or "") for k in ("code", "message", "details"))
    if err:
        return str(err)
    return ""


def _payload_data(doc: Any) -> dict[str, Any]:
    if isinstance(doc, dict):
        data = doc.get("data")
        if isinstance(data, dict):
            return data
        return doc
    return {}


def _combined_output(result: _CommandResult) -> str:
    return f"{result.stderr}\n{result.stdout}".strip()


def _is_auth_failure(result: _CommandResult, doc: Any, markers: Sequence[str]) -> bool:
    if result.returncode == 3:
        return True
    stderr_text = result.stderr.lower()
    stdout_text = result.stdout.lower()
    if any(m in stderr_text for m in markers):
        return True
    if result.returncode != 0 and any(m in stdout_text for m in markers):
        return True
    if isinstance(doc, dict) and doc.get("ok") is False:
        return any(m in _envelope_error_text(doc).lower() for m in markers)
    return False


def _is_unsupported_realm_errors(result: _CommandResult, doc: Any) -> bool:
    if result.returncode == 4:
        return True
    haystack = f"{_combined_output(result)}\n{_envelope_error_text(doc)}".lower()
    return any(m in haystack for m in _UNSUPPORTED_MARKERS)


def _command_error_text(result: _CommandResult, doc: Any, fallback: str) -> str:
    detail = _envelope_error_text(doc)
    if not detail:
        detail = (result.stderr or result.stdout or "").strip()
    if not detail:
        detail = fallback
    return redact_sensitive_text(detail[-1200:])


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def _resolve_hmh_bin(config: dict[str, Any], cfg: FleetConfig | None = None) -> str:
    """Resolve the hmh CLI path without ever selecting the hmh_realm binary."""
    configured = str(config.get("hmh_bin") or "").strip()
    if configured:
        return str(Path(configured).expanduser())

    env_bin = get_hmh_bin_env()
    if env_bin:
        return str(Path(env_bin).expanduser())

    found = shutil.which("hmh")
    if found:
        return found

    if cfg is not None:
        repo = cfg.repos.get("hmh_backend_cli") if isinstance(cfg.repos, dict) else None
        if repo is not None:
            target_roots: list[Path] = []
            cargo_target = str(repo.env.get("CARGO_TARGET_DIR") or "").strip()
            if cargo_target:
                target_roots.append(Path(cargo_target).expanduser())
            target_roots.append(Path(repo.path) / "target")
            for root in target_roots:
                for build in ("release", "debug"):
                    candidate = root / build / "hmh"
                    if _is_executable_file(candidate):
                        return str(candidate)

    home = Path.home()
    fallbacks = [
        home / "hmh_backend_cli" / "target" / "release" / "hmh",
        home / "hmh_backend_cli" / "target" / "debug" / "hmh",
        home / "workspace" / "hmh_backend_cli" / "target" / "release" / "hmh",
        home / "workspace" / "hmh_backend_cli" / "target" / "debug" / "hmh",
        home / "workspace" / "ops-cli" / "target" / "release" / "hmh",
        home / "workspace" / "ops-cli" / "target" / "debug" / "hmh",
    ]
    for candidate in fallbacks:
        if _is_executable_file(candidate):
            return str(candidate)
    return str(home / "hmh_backend_cli" / "target" / "debug" / "hmh")


def _coerce_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalize_message(message: str) -> str:
    out = str(message or "")
    out = _VOLATILE_BRACKET_RE.sub("[connection=<n>]", out)
    out = _VOLATILE_KV_RE.sub(lambda m: f"{m.group(0).split('=')[0]}=<n>", out)
    out = _HEX_ADDR_RE.sub("<addr>", out)
    out = _RFC3339_RE.sub("<ts>", out)
    out = _UUID_RE.sub("<uuid>", out)
    out = _HEX64_RE.sub("<hash>", out)
    out = _STANDALONE_NUMBER_RE.sub("<n>", out)
    return re.sub(r"\s+", " ", out).strip()


def _compute_fingerprint(
    error_code: str, game_id: str, dsl_hash: str, message: str, upstream: Any = None
) -> str:
    upstream_fp = str(upstream or "").strip()
    if upstream_fp:
        return upstream_fp
    seed = "\0".join(
        [str(error_code or ""), str(game_id or ""), str(dsl_hash or ""), _normalize_message(message)]
    )
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]


def _category_for(error_code: str) -> str:
    code = str(error_code or "").upper()
    mapping = (
        ("NET-SYNC", "sync"),
        ("NET-HOST", "host"),
        ("NET-RPC", "rpc"),
        ("NET-OWN", "ownership"),
        ("NET-CP", "checkpoint"),
        ("NET-TRANSPORT", "transport"),
        ("NET-AUTH", "auth"),
        ("MOUNT-", "mount"),
        ("FATAL-", "crash"),
        ("CONTENT-", "content"),
    )
    for prefix, category in mapping:
        if code.startswith(prefix):
            return category
    if code.startswith("NET-"):
        return "network"
    return "other"


def _severity_for(error_code: str, declared: Any = None) -> str:
    declared_text = str(declared or "").strip().lower()
    if declared_text in ("fatal", "error", "warning", "info"):
        return declared_text
    code = str(error_code or "").upper()
    if code.startswith("FATAL-") or code in ("NET-SYNC-004", "NET-HOST-001"):
        return "fatal"
    return "error"


def _matches_prefix(error_code: str, prefixes: Sequence[str]) -> bool:
    code = str(error_code or "").upper()
    return any(code.startswith(str(prefix).upper()) for prefix in prefixes if str(prefix).strip())


def _extract_context(lines: Sequence[str], line_index: int) -> tuple[list[str], list[str]]:
    start = max(0, line_index - 15)
    before = [redact_sensitive_text(line) for line in lines[start:line_index]]
    after = [
        redact_sensitive_text(line) for line in lines[line_index + 1 : line_index + 11]
    ]
    return before, after


def _strip_timestamp(line: str) -> tuple[str, str]:
    match = _TS_PREFIX_RE.match(str(line or ""))
    if not match:
        return "", str(line or "")
    return match.group(1), match.group(2)


def _extract_code_from_text(text: str) -> str:
    for regex in (_NET_CODE_RE, _MOUNT_CODE_RE, _CONTENT_CODE_RE):
        match = regex.search(text)
        if match:
            return match.group(0).upper()
    return ""


def _normalize_fatal_signal(raw: str) -> str:
    signal = str(raw or "").strip().upper()
    if not signal:
        return "FATAL-SIGNAL"
    if signal.startswith("SIG"):
        return f"FATAL-{signal}"
    return "FATAL-SIGNAL"


def _live_log_events(logs_payload: dict[str, Any], replica: dict[str, Any], now: str) -> list[dict[str, Any]]:
    lines = logs_payload.get("lines")
    if not isinstance(lines, list):
        return []
    lines = [str(line) for line in lines]
    replica_id = str(logs_payload.get("replica_id") or replica.get("replica_id") or "")
    game_id = str(logs_payload.get("game_id") or replica.get("game_id") or "")
    container_id = str(logs_payload.get("container_id") or "")
    server_image = (
        str(logs_payload.get("server_image") or replica.get("server_image") or "").strip()
        or "unknown"
    )

    anchor_entries: dict[int, dict[str, Any]] = {}
    for idx, line in enumerate(lines):
        ts, body = _strip_timestamp(line)
        match = _ANCHOR_RE.search(body)
        if not match:
            continue
        payload = match.group(1).strip()
        parsed: dict[str, Any] = {}
        if payload.startswith("{"):
            candidate = _parse_json(payload)
            if isinstance(candidate, dict):
                parsed = candidate
        code = str(parsed.get("error_code") or "").strip().upper() or _extract_code_from_text(payload)
        if code:
            anchor_entries[idx] = {
                "code": code,
                "payload": parsed,
                "timestamp": ts,
                "body": body,
            }

    consumed: set[int] = set()
    events: list[dict[str, Any]] = []
    for idx in sorted(anchor_entries):
        anchor = anchor_entries[idx]
        code = anchor["code"]
        partner = -1
        for candidate in (idx + 1, idx - 1):
            if 0 <= candidate < len(lines) and candidate not in anchor_entries:
                _, candidate_body = _strip_timestamp(lines[candidate])
                if _extract_code_from_text(candidate_body) == code:
                    partner = candidate
                    break
        consumed.add(idx)
        focus = partner if partner >= 0 else idx
        if partner >= 0:
            consumed.add(partner)
        focus_ts, focus_body = _strip_timestamp(lines[focus])
        message = str(anchor["payload"].get("message") or focus_body or anchor["body"])
        before, after = _extract_context(lines, focus)
        events.append(
            _build_event(
                error_code=code,
                message=message,
                occurred_at=focus_ts or anchor["timestamp"] or now,
                game_id=game_id,
                replica_id=replica_id,
                container_id=container_id,
                server_image=server_image,
                replica=replica,
                trigger="active_scan",
                line_index=focus,
                context_before=before,
                context_after=after,
                extra_anchor=anchor["payload"],
            )
        )

    for idx, line in enumerate(lines):
        if idx in consumed:
            continue
        ts, body = _strip_timestamp(line)
        fatal = _FATAL_SIGNAL_RE.search(body)
        if fatal:
            code = _normalize_fatal_signal(fatal.group(1))
            before, after = _extract_context(lines, idx)
            events.append(
                _build_event(
                    error_code=code,
                    message=body,
                    occurred_at=ts or now,
                    game_id=game_id,
                    replica_id=replica_id,
                    container_id=container_id,
                    server_image=server_image,
                    replica=replica,
                    trigger="runtime_crash",
                    line_index=idx,
                    context_before=before,
                    context_after=after,
                )
            )
            continue
        code = _extract_code_from_text(body)
        if not code:
            continue
        before, after = _extract_context(lines, idx)
        events.append(
            _build_event(
                error_code=code,
                message=body,
                occurred_at=ts or now,
                game_id=game_id,
                replica_id=replica_id,
                container_id=container_id,
                server_image=server_image,
                replica=replica,
                trigger="active_scan",
                line_index=idx,
                context_before=before,
                context_after=after,
            )
        )
    return sorted(events, key=lambda item: int(item.get("line_index") or 0))


def _build_event(
    *,
    error_code: str,
    message: str,
    occurred_at: str,
    game_id: str,
    replica_id: str,
    container_id: str = "",
    server_image: str = "",
    replica: dict[str, Any] | None = None,
    trigger: str = "",
    line_index: int | None = None,
    context_before: list[str] | None = None,
    context_after: list[str] | None = None,
    extra_anchor: dict[str, Any] | None = None,
) -> dict[str, Any]:
    replica = replica or {}
    extra = dict(extra_anchor or {})
    anchor = {
        "game_id": game_id,
        "replica_id": replica_id,
        "container_id": container_id,
        "storage_revision": replica.get("storage_revision"),
        "dsl_hash": replica.get("dsl_hash") or "",
        "active_content_id": replica.get("active_content_id"),
        "server_image": server_image,
        "replica_state": replica.get("state"),
        "uptime_secs": replica.get("uptime_secs"),
        "connected_players": replica.get("connected_players"),
        "exit_code": extra.get("exit_code"),
        "line_index": line_index,
        "context_before": context_before or [],
        "context_after": context_after or [],
    }
    for key, value in extra.items():
        if key in _STRIPPED_ANCHOR_KEYS or key in anchor or key in ("message", "error_code"):
            continue
        anchor[key] = value
    anchor = _sanitize_anchor(anchor)
    return {
        "seq": None,
        "event_id": "",
        "fingerprint": "",
        "occurred_at": occurred_at,
        "error_code": error_code,
        "category": str(extra.get("category") or _category_for(error_code)),
        "severity": _severity_for(error_code, extra.get("severity")),
        "message": message,
        "trigger": trigger,
        "anchor": anchor,
    }


def _anchor_value(event: dict[str, Any], key: str, default: Any = "") -> Any:
    anchor = event.get("anchor") if isinstance(event.get("anchor"), dict) else {}
    if key in anchor and anchor.get(key) not in (None, ""):
        return anchor.get(key)
    if key in event and event.get(key) not in (None, ""):
        return event.get(key)
    return default


def _short_message(message: str, error_code: str, limit: int = 120) -> str:
    text = re.sub(r"\s+", " ", redact_sensitive_text(str(message or ""))).strip()
    if text.upper().startswith(str(error_code or "").upper()):
        text = text[len(str(error_code)) :].lstrip(": -")
    return (text or str(error_code or "sync error"))[:limit]


def _build_bug_fields(
    event: dict[str, Any],
    *,
    env: str,
    fingerprint: str,
    config: dict[str, Any],
) -> dict[str, Any]:
    error_code = str(event.get("error_code") or "")
    game_id = str(_anchor_value(event, "game_id") or "")
    game_short = game_id[:8] if game_id else "-"
    short_msg = _short_message(str(event.get("message") or ""), error_code)
    description = redact_sensitive_text(
        f"[联机同步报错][{error_code}] {short_msg} "
        f"(env={env}, game={game_short}) [sync-bug-fp:{fingerprint}]"
    )

    anchor = event.get("anchor") if isinstance(event.get("anchor"), dict) else {}
    lines = [
        "【联机同步错误现场】",
        f"error_code: {error_code}",
        f"category: {event.get('category') or _category_for(error_code)}",
        f"severity: {event.get('severity') or _severity_for(error_code)}",
        f"trigger: {event.get('trigger') or '-'}",
        f"occurred_at: {event.get('occurred_at') or '-'}",
        f"game_id: {_anchor_value(event, 'game_id', '-')}",
        f"replica_id: {_anchor_value(event, 'replica_id', '-')}",
        f"container_id: {_anchor_value(event, 'container_id', '-')}",
        f"storage_revision: {_anchor_value(event, 'storage_revision', '-')}",
        f"dsl_hash: {_anchor_value(event, 'dsl_hash', '-')}",
        f"active_content_id: {_anchor_value(event, 'active_content_id', '-')}",
        f"server_image: {_anchor_value(event, 'server_image', '-')}",
        f"connected_players: {_anchor_value(event, 'connected_players', '-')}",
        f"exit_code: {_anchor_value(event, 'exit_code', '-')}",
        "",
        f"message: {event.get('message') or '-'}",
        "",
    ]
    before = anchor.get("context_before") if isinstance(anchor.get("context_before"), list) else []
    after = anchor.get("context_after") if isinstance(anchor.get("context_after"), list) else []
    if before:
        lines.append(f"--- context_before ({len(before)}) ---")
        lines.extend(str(line) for line in before)
        lines.append("")
    if after:
        lines.append(f"--- context_after ({len(after)}) ---")
        lines.extend(str(line) for line in after)
    notes = redact_sensitive_text("\n".join(lines))[:2500]

    fields: dict[str, Any] = {
        str(config.get("buglist_description_field") or "描述"): description,
        str(config.get("buglist_notes_field") or "注释"): notes,
        str(config.get("buglist_status_field") or "状态"): str(
            config.get("default_status") or "待修复"
        ),
    }
    submitter = str(config.get("submitter_open_id") or "").strip()
    if submitter:
        fields[str(config.get("buglist_submitter_field") or "提交人")] = [{"id": submitter}]
    if not bool(config.get("leave_unassigned", True)):
        assignee = str(config.get("assignee_open_id") or "").strip()
        if assignee:
            fields[str(config.get("buglist_assignee_field") or "负责人")] = [{"id": assignee}]
    return fields


def _finding_is_open(finding: dict[str, Any]) -> bool:
    state = str(finding.get("state") or "").strip().lower()
    if state in ("fixed", "ignored"):
        return False
    bug_status = str(finding.get("bug_status") or "").strip().lower()
    if bug_status in _CLOSED_BUG_STATUSES:
        return False
    if str(finding.get("bug_record_id") or "").strip():
        return True
    return state in _OPEN_FINDING_STATES


def _within_dedup_window(finding: dict[str, Any], now_dt: datetime, window_sec: int) -> bool:
    if window_sec <= 0 or not _finding_is_open(finding):
        return False
    seen = _parse_utc(str(finding.get("last_seen_at") or ""))
    if seen is None:
        return True
    return (now_dt - seen).total_seconds() <= window_sec


def _iter_record_ids(value: Any) -> list[str]:
    out: list[str] = []
    if isinstance(value, dict):
        for key in ("record_id", "recordId"):
            rid = value.get(key)
            if isinstance(rid, str) and rid.strip():
                out.append(rid.strip())
        record = value.get("record")
        if isinstance(record, dict):
            rid = record.get("id")
            if isinstance(rid, str) and rid.strip():
                out.append(rid.strip())
        for child in value.values():
            out.extend(_iter_record_ids(child))
    elif isinstance(value, list):
        for child in value:
            out.extend(_iter_record_ids(child))
    return out


def _first_record_id(doc: Any) -> str:
    ids = _iter_record_ids(doc)
    return ids[0] if ids else ""


_RECORD_ECHO_KEYS = frozenset(
    {"request", "request_body", "params", "query", "filter", "filter_json", "conditions"}
)
_MATRIX_RID_KEYS = ("record_id_list", "record_ids", "recordIdList")


def _record_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str).lower()


def _record_marker_hit(value: Any, marker: str) -> tuple[bool, str]:
    """Find a marker only inside actual record rows/objects, never inside request echo data."""
    marker_key = marker.lower()
    if isinstance(value, dict):
        matrix_keys: set[str] = set()
        rows = value.get("data")
        rids: Any = None
        for key in _MATRIX_RID_KEYS:
            if isinstance(value.get(key), list):
                rids = value.get(key)
                break
        if isinstance(rows, list) and isinstance(rids, list):
            matrix_keys = {"data", *[k for k in _MATRIX_RID_KEYS if value.get(k) is rids]}
            if len(rows) == len(rids):
                for row, rid in zip(rows, rids):
                    clean_rid = str(rid or "").strip()
                    if clean_rid and marker_key in _record_dump(row):
                        return True, clean_rid
        for key in ("record_id", "recordId"):
            rid = value.get(key)
            if not (isinstance(rid, str) and rid.strip()):
                continue
            record_fields = {
                k: v
                for k, v in value.items()
                if k not in _RECORD_ECHO_KEYS and k not in matrix_keys
            }
            if marker_key in _record_dump(record_fields):
                return True, rid.strip()
        for key, child in value.items():
            if key in matrix_keys or key in _RECORD_ECHO_KEYS:
                continue
            hit, found = _record_marker_hit(child, marker)
            if hit:
                return True, found
    elif isinstance(value, list):
        for child in value:
            hit, found = _record_marker_hit(child, marker)
            if hit:
                return True, found
    return False, ""


def _remote_marker_exists(
    runner: Callable[..., Any],
    *,
    lark_bin: str,
    lark_as: str,
    base_token: str,
    table_id: str,
    view_id: str,
    marker: str,
    desc_field: str,
    timeout: float,
) -> tuple[bool, str, str, bool]:
    argv = [
        lark_bin,
        "base",
        "+record-list",
        "--base-token",
        base_token,
        "--table-id",
        table_id,
        "--format",
        "json",
        "--limit",
        "200",
        "--filter-json",
        json.dumps(
            {"logic": "and", "conditions": [[desc_field, "intersects", marker]]},
            ensure_ascii=False,
        ),
        "--as",
        lark_as,
    ]
    if view_id:
        argv.extend(["--view-id", view_id])
    result = _call_runner(runner, argv, timeout)
    doc = _parse_json(result.stdout)
    if _is_auth_failure(result, doc, _LARK_AUTH_MARKERS):
        return False, "", redact_sensitive_text(_command_error_text(result, doc, "lark-cli auth failed")), True
    if result.returncode != 0:
        return False, "", redact_sensitive_text(_command_error_text(result, doc, "record-list failed")), False
    if doc is not None:
        hit, rid = _record_marker_hit(doc, marker)
        return hit, rid, "", False
    if marker.lower() in f"{result.stdout}\n{result.stderr}".lower():
        return True, "", "", False
    return False, "", "", False


def _create_bug(
    runner: Callable[..., Any],
    *,
    lark_bin: str,
    lark_as: str,
    base_token: str,
    table_id: str,
    fields: dict[str, Any],
    timeout: float,
) -> tuple[str, str, bool]:
    argv = [
        lark_bin,
        "base",
        "+record-upsert",
        "--base-token",
        base_token,
        "--table-id",
        table_id,
        "--json",
        json.dumps(fields, ensure_ascii=False),
        "--as",
        lark_as,
        "--format",
        "json",
    ]
    result = _call_runner(runner, argv, timeout)
    doc = _parse_json(result.stdout)
    if _is_auth_failure(result, doc, _LARK_AUTH_MARKERS):
        return "", redact_sensitive_text(_command_error_text(result, doc, "lark-cli auth failed")), True
    if result.returncode != 0 or (isinstance(doc, dict) and doc.get("ok") is False):
        return "", redact_sensitive_text(_command_error_text(result, doc, "record-upsert failed")), False
    rid = _first_record_id(doc)
    if not rid:
        return "", "lark-cli record-upsert did not return record_id", False
    return rid, "", False


def _send_notification(
    runner: Callable[..., Any],
    *,
    lark_bin: str,
    lark_as: str,
    chat_id: str,
    open_id: str,
    text: str,
    timeout: float,
) -> str:
    argv = [lark_bin, "im", "+messages-send"]
    if chat_id:
        argv.extend(["--chat-id", chat_id])
    elif open_id:
        argv.extend(["--user-id", open_id])
    else:
        return ""
    argv.extend(["--text", text, "--as", lark_as, "--format", "json"])
    result = _call_runner(runner, argv, timeout)
    doc = _parse_json(result.stdout)
    if result.returncode != 0 or (isinstance(doc, dict) and doc.get("ok") is False):
        return redact_sensitive_text(_command_error_text(result, doc, "notification failed"))
    return ""


def _hmh_global_flags(
    *,
    env: str,
    hmh_config: str = "",
    hmh_credentials: str = "",
) -> list[str]:
    flags = ["--env", env, "--json"]
    if hmh_config:
        flags.extend(["--config", hmh_config])
    if hmh_credentials:
        flags.extend(["--credentials", hmh_credentials])
    return flags


def _fetch_realm_errors(
    runner: Callable[..., Any],
    *,
    hmh_bin: str,
    env: str,
    since_seq: int,
    limit: int,
    error_code: str,
    game_id: str,
    since: str,
    timeout: float,
    hmh_config: str = "",
    hmh_credentials: str = "",
) -> tuple[dict[str, Any] | None, PollerTickResult | None]:
    argv = [
        hmh_bin,
        *_hmh_global_flags(env=env, hmh_config=hmh_config, hmh_credentials=hmh_credentials),
        "realm",
        "errors",
        "--since-seq",
        str(max(0, since_seq)),
        "--limit",
        str(limit),
    ]
    if error_code:
        argv.extend(["--error-code", error_code])
    if game_id:
        argv.extend(["--game", game_id])
    if since:
        argv.extend(["--since", since])
    result = _call_runner(runner, argv, timeout)
    doc = _parse_json(result.stdout)
    if _is_auth_failure(result, doc, _AUTH_MARKERS):
        return None, PollerTickResult(
            status="auth_required",
            summary="hmh login required",
            error=f"hmh 登录会话已过期，请执行: {hmh_bin} --env {env} auth login",
            details={"source": "realm_errors", "env": env},
        )
    if result.returncode != 0 or (isinstance(doc, dict) and doc.get("ok") is False):
        if _is_unsupported_realm_errors(result, doc):
            return None, PollerTickResult(
                status="error",
                summary="realm error-events API not deployed",
                error=(
                    "服务端尚未部署 /admin/v1/realm/error-events；"
                    "可暂时将 source 切为 realm_live_logs，或先上线对应服务端版本"
                ),
                details={
                    "source": "realm_errors",
                    "env": env,
                    "returncode": result.returncode,
                    "stderr": redact_sensitive_text(result.stderr[-600:]),
                },
            )
        return None, PollerTickResult(
            status="error",
            summary="hmh realm errors failed",
            error=_command_error_text(result, doc, "hmh realm errors failed"),
            details={"source": "realm_errors", "env": env, "returncode": result.returncode},
        )
    if not isinstance(doc, dict):
        return None, PollerTickResult(
            status="error",
            summary="hmh realm errors returned invalid JSON",
            error="hmh --json realm errors stdout is not valid JSON",
            details={"stdout_preview": redact_sensitive_text(result.stdout[:400])},
        )
    data = _payload_data(doc)
    if not isinstance(data.get("events"), list):
        return None, PollerTickResult(
            status="error",
            summary="hmh realm errors response missing events",
            error="hmh realm errors response is missing data.events",
            details={"keys": sorted(data.keys())},
        )
    return data, None


def _fetch_realm_log_events(
    runner: Callable[..., Any],
    *,
    hmh_bin: str,
    env: str,
    since: str,
    timeout: float,
    hmh_config: str = "",
    hmh_credentials: str = "",
) -> tuple[list[dict[str, Any]], int, dict[str, Any], PollerTickResult | None]:
    global_flags = _hmh_global_flags(
        env=env, hmh_config=hmh_config, hmh_credentials=hmh_credentials
    )
    status_argv = [hmh_bin, *global_flags, "realm", "status"]
    result = _call_runner(runner, status_argv, timeout)
    doc = _parse_json(result.stdout)
    if _is_auth_failure(result, doc, _AUTH_MARKERS):
        return [], 0, {}, PollerTickResult(
            status="auth_required",
            summary="hmh login required",
            error=f"hmh 登录会话已过期，请执行: {hmh_bin} --env {env} auth login",
            details={"source": "realm_live_logs", "env": env},
        )
    if result.returncode != 0 or (isinstance(doc, dict) and doc.get("ok") is False):
        return [], 0, {}, PollerTickResult(
            status="error",
            summary="hmh realm status failed",
            error=_command_error_text(result, doc, "hmh realm status failed"),
            details={"source": "realm_live_logs", "env": env, "returncode": result.returncode},
        )
    status_data = _payload_data(doc)
    replicas = status_data.get("active_replicas")
    if not isinstance(replicas, list):
        replicas = []
    now = utc_now()
    events: list[dict[str, Any]] = []
    warnings: list[str] = []
    lines_scanned = 0
    for replica in replicas:
        if not isinstance(replica, dict):
            continue
        replica_id = str(replica.get("replica_id") or "").strip()
        if not replica_id:
            continue
        logs_argv = [
            hmh_bin,
            *global_flags,
            "realm",
            "logs",
            replica_id,
            "--tail",
            "400",
            "--since",
            since,
        ]
        logs_result = _call_runner(runner, logs_argv, timeout)
        logs_doc = _parse_json(logs_result.stdout)
        if _is_auth_failure(logs_result, logs_doc, _AUTH_MARKERS):
            return events, lines_scanned, {"warnings": warnings}, PollerTickResult(
                status="auth_required",
                summary="hmh login required",
                error=f"hmh 登录会话已过期，请执行: {hmh_bin} --env {env} auth login",
                details={"source": "realm_live_logs", "env": env, "replica_id": replica_id},
            )
        if logs_result.returncode != 0 or (isinstance(logs_doc, dict) and logs_doc.get("ok") is False):
            message = _command_error_text(logs_result, logs_doc, "hmh realm logs failed")
            warnings.append(redact_sensitive_text(f"{replica_id[:8]}: {message}"))
            continue
        logs_data = _payload_data(logs_doc)
        raw_lines = logs_data.get("lines")
        if isinstance(raw_lines, list):
            lines_scanned += len(raw_lines)
        events.extend(_live_log_events(logs_data, replica, now))
    return events, lines_scanned, {"warnings": warnings, "active_replicas": len(replicas)}, None


def handle_game_server_sync_monitor(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    dry_run: bool = False,
    *,
    cmd_runner: Callable[..., Any] | None = None,
) -> PollerTickResult:
    """Poll hmh for sync errors, deduplicate, and publish new bugs to Feishu Bug List."""
    config = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    cursor = poller.get("cursor") if isinstance(poller.get("cursor"), dict) else {}
    poller_id = str(poller.get("id") or "game-server-sync-monitor")
    runner = cmd_runner or _default_cmd_runner

    hmh_bin = _resolve_hmh_bin(config, cfg)
    hmh_config = str(config.get("hmh_config") or "").strip()
    hmh_credentials = str(config.get("hmh_credentials") or "").strip()
    env = str(config.get("hmh_env") or config.get("env") or "test").strip() or "test"
    source = str(config.get("source") or "realm_errors").strip().lower()
    if source not in ("realm_errors", "realm_live_logs"):
        return PollerTickResult(
            status="error",
            summary="Invalid sync monitor source",
            error=f"source 必须为 realm_errors 或 realm_live_logs，当前为 {source!r}",
            details={"source": source},
        )

    prefixes = config.get("error_code_prefixes")
    if not isinstance(prefixes, list) or not all(isinstance(x, str) for x in prefixes):
        prefixes = list(DEFAULT_ERROR_CODE_PREFIXES)
    prefixes = [p for p in prefixes if p.strip()]

    limit = max(1, min(200, _coerce_int(config.get("limit"), 100)))
    timeout = max(1.0, min(300.0, float(_coerce_int(config.get("cmd_timeout_sec"), 60))))
    dedup_window = max(0, _coerce_int(config.get("dedup_window_sec"), 86400))
    lark_bin = str(config.get("lark_cli_bin") or "lark-cli")
    lark_as = str(config.get("lark_as") or "user").strip().lower()
    if lark_as not in ("user", "bot"):
        lark_as = "user"
    base_token = str(config.get("buglist_base_token") or "").strip()
    table_id = str(config.get("buglist_table_id") or "").strip()
    view_id = str(config.get("buglist_view_id") or "").strip()
    desc_field = str(config.get("buglist_description_field") or "描述")

    last_seq = max(0, _coerce_int(cursor.get("last_seq"), 0))
    error_code_filter = str(config.get("error_code") or "").strip()
    game_filter = str(config.get("game_id") or config.get("game") or "").strip()
    since_filter = str(config.get("since_secs") or config.get("since") or "").strip()
    has_restrictive_filter = bool(error_code_filter or game_filter or since_filter)

    details: dict[str, Any] = {"source": source, "env": env, "dry_run": bool(dry_run)}
    if source == "realm_errors":
        payload, failure = _fetch_realm_errors(
            runner,
            hmh_bin=hmh_bin,
            env=env,
            since_seq=last_seq,
            limit=limit,
            error_code=error_code_filter,
            game_id=game_filter,
            since=since_filter,
            timeout=timeout,
            hmh_config=hmh_config,
            hmh_credentials=hmh_credentials,
        )
        if failure is not None:
            return failure
        if payload is None:
            return PollerTickResult(
                status="error",
                summary="hmh realm errors returned no payload",
                error="hmh realm errors returned no usable data payload",
                details={"source": "realm_errors", "env": env},
            )
        raw_events = payload.get("events") or []
        latest_seq = _coerce_int(payload.get("latest_seq"), last_seq)
        truncated_value = payload.get("truncated", False)
        truncated = truncated_value if isinstance(truncated_value, bool) else False
        cursor_rewind = latest_seq < last_seq
        events: list[dict[str, Any]] = []
        scanned = 0
        for raw in raw_events:
            if not isinstance(raw, dict):
                continue
            scanned += 1
            raw_anchor = raw.get("anchor")
            anchor = _sanitize_anchor(raw_anchor if isinstance(raw_anchor, dict) else {})
            events.append(
                {
                    "seq": _coerce_int(raw.get("seq"), 0),
                    "event_id": str(raw.get("event_id") or ""),
                    "fingerprint": str(raw.get("fingerprint") or ""),
                    "occurred_at": str(raw.get("occurred_at") or ""),
                    "error_code": str(raw.get("error_code") or "").strip().upper(),
                    "category": str(raw.get("category") or ""),
                    "severity": str(raw.get("severity") or ""),
                    "message": str(raw.get("message") or ""),
                    "trigger": str(raw.get("trigger") or ""),
                    "anchor": anchor,
                }
            )
        events.sort(key=lambda item: int(item.get("seq") or 0))
    else:
        since_value = str(config.get("live_logs_since") or config.get("since") or "3600")
        events, live_lines_scanned, extra_details, failure = _fetch_realm_log_events(
            runner,
            hmh_bin=hmh_bin,
            env=env,
            since=since_value,
            timeout=timeout,
            hmh_config=hmh_config,
            hmh_credentials=hmh_credentials,
        )
        if failure is not None:
            return failure
        scanned = live_lines_scanned
        latest_seq = last_seq
        truncated = False
        cursor_rewind = False
        details.update(extra_details)

    items_matched = 0
    created = 0
    deduped = 0
    remote_deduped = 0
    duplicates_in_batch = 0
    notifications = 0
    warnings: list[str] = list(details.get("warnings") or [])
    findings: list[PollerFindingDraft] = []
    processed: set[str] = set()
    now_dt = datetime.now(timezone.utc)
    remote_cache: dict[str, tuple[bool, str]] = {}
    new_cursor: dict[str, Any] = dict(cursor)

    for event in events:
        error_code = str(event.get("error_code") or "")
        if not error_code:
            error_code = _extract_code_from_text(str(event.get("message") or ""))
            event["error_code"] = error_code
        if not _matches_prefix(error_code, prefixes):
            continue
        items_matched += 1
        anchor = event.get("anchor") if isinstance(event.get("anchor"), dict) else {}
        game_id = str(anchor.get("game_id") or event.get("game_id") or "")
        dsl_hash = str(anchor.get("dsl_hash") or event.get("dsl_hash") or "")
        fp = _compute_fingerprint(
            error_code,
            game_id,
            dsl_hash,
            str(event.get("message") or ""),
            event.get("fingerprint"),
        )
        event["fingerprint"] = fp
        if fp in processed:
            duplicates_in_batch += 1
            continue
        processed.add(fp)

        existing = db.get_poller_finding(poller_id, fp)
        if existing is not None and _within_dedup_window(existing, now_dt, dedup_window):
            deduped += 1
            findings.append(
                _draft_for_event(
                    event,
                    fp,
                    state=str(existing.get("state") or "bug_created"),
                    bug_record_id=str(existing.get("bug_record_id") or ""),
                    bug_status=str(existing.get("bug_status") or ""),
                )
            )
            continue

        marker = f"[sync-bug-fp:{fp}]"
        remote_exists = False
        remote_record_id = ""
        remote_check_enabled = bool(config.get("remote_dedup", True)) and not dry_run
        if remote_check_enabled and base_token and table_id:
            if marker in remote_cache:
                remote_exists, remote_record_id = remote_cache[marker]
            else:
                remote_exists, remote_record_id, warning, remote_auth_failed = _remote_marker_exists(
                    runner,
                    lark_bin=lark_bin,
                    lark_as=lark_as,
                    base_token=base_token,
                    table_id=table_id,
                    view_id=view_id,
                    marker=marker,
                    desc_field=desc_field,
                    timeout=timeout,
                )
                remote_cache[marker] = (remote_exists, remote_record_id)
                if warning:
                    if remote_auth_failed:
                        return PollerTickResult(
                            status="auth_required",
                            summary="lark-cli login required",
                            error="lark-cli 登录会话已过期，请执行: lark-cli auth login",
                            items_scanned=scanned,
                            items_matched=items_matched,
                            actions_taken=created,
                            findings=findings,
                            details={**details, "lark_error": warning},
                        )
                    warnings.append(warning)
        if remote_exists:
            remote_deduped += 1
            findings.append(
                _draft_for_event(
                    event,
                    fp,
                    state="bug_created" if remote_record_id else "detected",
                    bug_record_id=remote_record_id,
                    bug_status=str(config.get("default_status") or "待修复"),
                )
            )
            continue

        if not base_token or not table_id:
            return PollerTickResult(
                status="error",
                summary="Bug List is not configured",
                error="缺少 Bug List 配置：请设置 buglist_base_token 与 buglist_table_id",
                items_scanned=scanned,
                items_matched=items_matched,
                actions_taken=created,
                findings=findings,
                details=details,
            )

        fields = _build_bug_fields(event, env=env, fingerprint=fp, config=config)
        if dry_run:
            findings.append(_draft_for_event(event, fp, state="detected"))
            continue

        rid, error, auth_failed = _create_bug(
            runner,
            lark_bin=lark_bin,
            lark_as=lark_as,
            base_token=base_token,
            table_id=table_id,
            fields=fields,
            timeout=timeout,
        )
        if auth_failed:
            return PollerTickResult(
                status="auth_required",
                summary="lark-cli login required",
                error="lark-cli 登录会话已过期，请执行: lark-cli auth login",
                items_scanned=scanned,
                items_matched=items_matched,
                actions_taken=created,
                findings=findings,
                details={**details, "lark_error": error},
            )
        if error or not rid:
            return PollerTickResult(
                status="error",
                summary="Failed to create Feishu bug record",
                error=error or "lark-cli record-upsert did not return record_id",
                items_scanned=scanned,
                items_matched=items_matched,
                actions_taken=created,
                findings=findings,
                details=details,
            )
        created += 1
        findings.append(
            _draft_for_event(
                event,
                fp,
                state="bug_created",
                bug_record_id=rid,
                bug_status=str(config.get("default_status") or "待修复"),
            )
        )

        chat_id = str(config.get("notify_chat_id") or "").strip()
        open_id = str(config.get("notify_open_id") or "").strip()
        if chat_id or open_id:
            text = redact_sensitive_text(
                f"[联机同步报错] {error_code} 已自动登记 Bug List：{rid} (env={env})"
            )
            warning = _send_notification(
                runner,
                lark_bin=lark_bin,
                lark_as=lark_as,
                chat_id=chat_id,
                open_id=open_id,
                text=text,
                timeout=timeout,
            )
            if warning:
                warnings.append(warning)
            else:
                notifications += 1

    if source == "realm_errors":
        reset_on_rewind = bool(config.get("reset_cursor_on_rewind", True))
        if events:
            last_event_seq = max(_coerce_int(event.get("seq"), last_seq) for event in events)
            new_cursor["last_seq"] = max(last_seq, last_event_seq) if not cursor_rewind else last_event_seq
        elif not truncated and not has_restrictive_filter:
            if cursor_rewind:
                new_cursor["last_seq"] = latest_seq if reset_on_rewind else last_seq
            else:
                new_cursor["last_seq"] = max(last_seq, latest_seq)
        else:
            new_cursor["last_seq"] = last_seq
        new_cursor["last_latest_seq"] = latest_seq
        new_cursor["last_source"] = "realm_errors"
        new_cursor["last_poll_at"] = _format_utc(now_dt)
        if cursor_rewind:
            details["cursor_rewind_detected"] = True
            warnings.append(
                f"远端 latest_seq({latest_seq}) 小于本地游标({last_seq})，已按策略处理"
            )
    else:
        new_cursor["last_source"] = "realm_live_logs"
        new_cursor["last_scan_at"] = _format_utc(now_dt)

    details.update(
        {
            "scanned": scanned,
            "matched": items_matched,
            "created": created,
            "deduped": deduped,
            "remote_deduped": remote_deduped,
            "duplicates_in_batch": duplicates_in_batch,
            "notifications": notifications,
            "warnings": warnings,
        }
    )
    summary = (
        f"source={source} scanned={scanned} matched={items_matched} "
        f"created={created} deduped={deduped} remote_deduped={remote_deduped}"
    )
    return PollerTickResult(
        status="ok",
        summary=summary,
        items_scanned=scanned,
        items_matched=items_matched,
        actions_taken=created + notifications,
        new_cursor=new_cursor,
        findings=findings,
        details=details,
    )


def _draft_for_event(
    event: dict[str, Any],
    fingerprint: str,
    *,
    state: str = "detected",
    bug_record_id: str = "",
    bug_status: str = "",
) -> PollerFindingDraft:
    error_code = str(event.get("error_code") or "")
    anchor = event.get("anchor") if isinstance(event.get("anchor"), dict) else {}
    short_msg = _short_message(str(event.get("message") or ""), error_code, 80)
    return PollerFindingDraft(
        fingerprint=fingerprint,
        source_key=str(
            event.get("event_id")
            or f"{event.get('trigger') or 'scan'}:{anchor.get('replica_id') or '-'}:{anchor.get('line_index') or '-'}"
        ),
        error_code=error_code,
        game_id=str(anchor.get("game_id") or ""),
        replica_id=str(anchor.get("replica_id") or ""),
        title=f"[{error_code}] {short_msg}",
        summary=short_msg,
        anchor=anchor,
        bug_record_id=bug_record_id,
        bug_status=bug_status,
        state=state,
    )


SYNC_MONITOR_KIND = "game_server_sync_monitor"

_SYNC_DETAIL_ANCHOR_KEYS = (
    "game_id",
    "replica_id",
    "container_id",
    "storage_revision",
    "dsl_hash",
    "active_content_id",
    "server_image",
    "replica_state",
    "uptime_secs",
    "connected_players",
    "exit_code",
    "line_index",
)

_SYNC_FATAL_ERROR_CODES = ("FATAL-", "NET-SYNC-004")


def _sync_level(state: str, error_code: str) -> str:
    if state == "fixed":
        return "success"
    if any(str(error_code or "").upper().startswith(prefix) for prefix in _SYNC_FATAL_ERROR_CODES):
        return "fatal"
    return "error"


def _sync_finding_title(finding: dict[str, Any]) -> str:
    code = str(finding.get("error_code") or "").strip()
    title = str(finding.get("title") or "").strip() or code or "sync finding"
    if code and not title.upper().startswith(f"[{code.upper()}]"):
        return f"[{code}] {title}"
    return title


def _sync_finding_tags(finding: dict[str, Any]) -> list[str]:
    anchor = finding.get("anchor") if isinstance(finding.get("anchor"), dict) else {}
    candidates = [
        str(finding.get("error_code") or "").strip(),
        str(finding.get("game_id") or anchor.get("game_id") or "").strip()[:12],
        str(finding.get("replica_id") or anchor.get("replica_id") or "").strip()[:12],
        str(finding.get("bug_status") or "").strip(),
    ]
    tags: list[str] = []
    for candidate in candidates:
        cleaned = redact_sensitive_text(candidate)
        if cleaned and cleaned not in tags:
            tags.append(cleaned)
    return tags


def _sync_finding_detail(finding: dict[str, Any]) -> dict[str, Any]:
    anchor = finding.get("anchor") if isinstance(finding.get("anchor"), dict) else {}
    detail: dict[str, Any] = {}
    for key in _SYNC_DETAIL_ANCHOR_KEYS:
        detail[key] = anchor.get(key)
    before = anchor.get("context_before")
    after = anchor.get("context_after")
    detail["occurrence_count"] = _coerce_int(finding.get("occurrence_count"), 1) or 1
    detail["bug_record_id"] = str(finding.get("bug_record_id") or "")
    detail["state"] = str(finding.get("state") or "detected")
    detail["context_before"] = [
        redact_sensitive_text(str(line)) for line in (before if isinstance(before, list) else [])
    ]
    detail["error_line"] = redact_sensitive_text(
        str(finding.get("summary") or finding.get("title") or "")
    )
    detail["context_after"] = [
        redact_sensitive_text(str(line)) for line in (after if isinstance(after, list) else [])
    ]
    return detail


def build_sync_monitor_display(
    poller: dict[str, Any],
    counts: dict[str, Any],
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    """Project a game-server sync monitor poller into the generic mounted display contract."""
    status = str(poller.get("status") or "idle").strip().lower()
    config = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    cursor = poller.get("cursor") if isinstance(poller.get("cursor"), dict) else {}
    counts = counts if isinstance(counts, dict) else {}

    env = str(config.get("hmh_env") or "unknown").strip() or "unknown"
    source = str(config.get("source") or "unknown").strip() or "unknown"
    total_findings = _coerce_int(counts.get("total_findings"), 0)
    bugs_created = _coerce_int(counts.get("bugs_created"), 0)
    fixed = _coerce_int(counts.get("fixed"), 0)
    last_seq = _coerce_int(cursor.get("last_seq"), 0)

    last_summary = str(poller.get("last_summary") or "").strip()
    last_error = str(poller.get("last_error") or "").strip()
    if status == "error":
        summary_text = redact_sensitive_text(last_error) or "巡检异常：暂无错误详情"
    elif status == "auth_required":
        summary_text = redact_sensitive_text(last_error) or "登录凭证已过期，请重新登录后重试"
    else:
        summary_text = last_summary or "尚无巡检记录"

    action_hint = ""
    if status == "auth_required":
        configured_bin = str(config.get("hmh_bin") or "").strip()
        hint_bin = redact_sensitive_text(configured_bin) if configured_bin else "hmh"
        action_hint = (
            f"登录凭证已过期，请在终端执行 {hint_bin} --env {env} auth login "
            "后点击立即巡检恢复"
        )

    metrics = [
        {"key": "cursor_seq", "label": "游标 seq", "value": last_seq, "tone": "info"},
        {
            "key": "findings",
            "label": "发现异常",
            "value": total_findings,
            "tone": "warn" if total_findings > 0 else "neutral",
        },
        {
            "key": "bugs_created",
            "label": "已建 Bug",
            "value": bugs_created,
            "tone": "error" if bugs_created > 0 else "neutral",
        },
        {
            "key": "fixed",
            "label": "已修复",
            "value": fixed,
            "tone": "good" if fixed > 0 else "neutral",
        },
    ]
    badges = [
        {"label": f"env:{redact_sensitive_text(env)}", "tone": "info"},
        {"label": f"source:{redact_sensitive_text(source)}", "tone": "neutral"},
    ]

    ordered = sorted(
        (f for f in findings if isinstance(f, dict)),
        key=lambda f: (str(f.get("last_seen_at") or ""), _coerce_int(f.get("id"), 0)),
        reverse=True,
    )
    recent_items: list[dict[str, Any]] = []
    for finding in ordered[:MAX_ITEMS_PER_REPORT]:
        state = str(finding.get("state") or "detected").strip().lower()
        item_id = finding.get("id")
        recent_items.append(
            {
                "id": f"finding-{item_id}" if item_id is not None else str(finding.get("fingerprint") or ""),
                "title": _sync_finding_title(finding),
                "level": _sync_level(state, str(finding.get("error_code") or "")),
                "status": str(finding.get("bug_status") or state),
                "timestamp": finding.get("last_seen_at") or finding.get("updated_at") or utc_now(),
                "summary": str(finding.get("summary") or ""),
                "tags": _sync_finding_tags(finding),
                "linked_task_id": str(finding.get("fleet_task_id") or ""),
                "detail": _sync_finding_detail(finding),
            }
        )

    return {
        "summary_text": summary_text,
        "metrics": metrics,
        "badges": badges,
        "tags": ["builtin", SYNC_MONITOR_KIND],
        "action_hint": action_hint,
        "recent_items": recent_items,
    }


register_poller_handler(SYNC_MONITOR_KIND, handle_game_server_sync_monitor)
register_mounted_display_adapter(SYNC_MONITOR_KIND, build_sync_monitor_display)
