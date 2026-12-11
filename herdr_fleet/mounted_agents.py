"""Generic Mounted / Standing Agent data contract, sanitization, TTL lifecycle, and display adapter registry."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json
import re
import threading
from typing import Any, Callable

from .db import (
    FleetDB,
    MOUNTED_AGENT_ITEMS_RETENTION_LIMIT,
    MOUNTED_AGENT_TTL_DEFAULT_SEC,
    MOUNTED_AGENT_TTL_MAX_SEC,
    MOUNTED_AGENT_TTL_MIN_SEC,
    VALID_MOUNTED_AGENT_STATUSES,
    VALID_MOUNTED_ITEM_LEVELS,
    _parse_utc,
    utc_now,
)
from .pollers import redact_sensitive_text

# --- Frozen contract constants ---

VALID_MOUNTED_STATUSES: tuple[str, ...] = VALID_MOUNTED_AGENT_STATUSES
ACTIVE_MOUNTED_STATUSES: tuple[str, ...] = (
    "online",
    "active",
    "idle",
    "polling",
    "degraded",
    "auth_required",
    "error",
)

MOUNTED_TTL_MIN_SEC: int = MOUNTED_AGENT_TTL_MIN_SEC
MOUNTED_TTL_MAX_SEC: int = MOUNTED_AGENT_TTL_MAX_SEC
MOUNTED_TTL_DEFAULT_SEC: int = MOUNTED_AGENT_TTL_DEFAULT_SEC

MAX_MOUNTED_PAYLOAD_BYTES: int = 256 * 1024
MAX_METRICS_COUNT: int = 16
MAX_BADGES_COUNT: int = 16
MAX_ITEMS_PER_REPORT: int = 50
MAX_ITEMS_RETENTION: int = MOUNTED_AGENT_ITEMS_RETENTION_LIMIT
MAX_ITEM_DETAIL_BYTES: int = 16 * 1024
MAX_SUMMARY_LEN: int = 500
MAX_TEXT_LEN: int = 2000
MAX_NESTING_DEPTH: int = 6

MAX_CAPABILITIES_COUNT: int = 32
MAX_TAGS_COUNT: int = 16
MAX_TAG_LEN: int = 64
MAX_NAME_LEN: int = 120
MAX_CATEGORY_LEN: int = 64
MAX_ITEM_ID_LEN: int = 120
MAX_STATUS_TEXT_LEN: int = 64

VALID_METRIC_TONES: tuple[str, ...] = ("neutral", "good", "info", "warn", "error")
VALID_BADGE_TONES: tuple[str, ...] = ("neutral", "good", "info", "warn", "error")
VALID_ITEM_LEVELS: tuple[str, ...] = VALID_MOUNTED_ITEM_LEVELS

_MOUNTED_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,79}$")
_MOUNTED_KIND_RE = re.compile(r"^[a-z0-9][a-z0-9._:-]{0,63}$")
_LINKED_TASK_RE = re.compile(r"^[Tt](\d+)(?:-(?:s|f|mp|tr)\d+)?$")
_NUMERIC_METRIC_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?%?$")

_REDACTED = "[REDACTED]"

# --- Enhanced sensitive data redaction ---

_SENSITIVE_KEY_FRAGMENTS: tuple[str, ...] = (
    "token",
    "secret",
    "password",
    "passwd",
    "pwd",
    "api_key",
    "apikey",
    "private_key",
    "access_key",
    "authorization",
    "cookie",
    "signature",
    "credential",
    "ossaccesskeyid",
    "security-token",
    "security_token",
)

_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.IGNORECASE,
)
_AUTH_SCHEME_RE = re.compile(
    r"\b(Bearer|Basic)\s+(?!\[REDACTED\])([A-Za-z0-9._~+/=-]{4,})",
    re.IGNORECASE,
)
_COOKIE_HEADER_RE = re.compile(
    r"(?<![A-Za-z0-9_-])((?:set-)?cookie\s*:\s*)(?!\[REDACTED\])([^\r\n\"'}\]<>]+)",
    re.IGNORECASE,
)
_EXTRA_URL_PARAM_RE = re.compile(
    r"([?&](?:OSSAccessKeyId|Signature|security-token|security_token|x-oss-signature|"
    r"x-oss-security-token|x-oss-credential|x-amz-signature|x-amz-security-token|"
    r"x-amz-credential|access_token|refresh_token|id_token|api_key|apikey|token|"
    r"secret|password|passwd|auth|cookie)=)"
    r"(?!\[REDACTED\])([^&\s'\"<>]+)",
    re.IGNORECASE,
)
_EXTRA_PLAIN_KV_RE = re.compile(
    r"(?<![A-Za-z0-9_-])"
    r"((?:authorization|x-api-key|api_key|apikey|access_token|refresh_token|id_token|"
    r"client_secret|app_secret|secret_key|access_key_secret|access_key_id|private_key|"
    r"auth_token|bearer_token|password|passwd|pwd|secret|token|signature|cookie|set-cookie|"
    r"ossaccesskeyid|security-token|security_token|x-oss-security-token|x-oss-signature)\s*[:=]\s*)"
    r"(?!\[REDACTED\])"
    r"(['\"]?)([^\s,;'\")}\]]+)(\2)",
    re.IGNORECASE,
)
_EXTRA_KNOWN_KEY_PREFIX_RE = re.compile(
    r"\b(?:sk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9_]{8,}|AKIA[0-9A-Z]{12,}|LTAI[A-Za-z0-9]{10,})\b"
)


class PayloadTooLargeError(ValueError):
    """Raised when a mounted agent payload or nested detail exceeds frozen byte/count quotas."""


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _coerce_utc(ts: datetime | str | float | int | None = None) -> datetime:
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


def _is_sensitive_key(key: str) -> bool:
    low = str(key or "").strip().lower().replace("-", "_")
    if not low:
        return False
    return any(frag in low for frag in _SENSITIVE_KEY_FRAGMENTS)


def redact_mounted_text(text: Any) -> str:
    """Redact all credential/token/cookie/OSS-signature/PEM secrets to [REDACTED]."""
    if text is None:
        return ""
    out = str(text)
    if not out:
        return ""
    # Replace PEM private key blocks directly with [REDACTED] before base redactor.
    out = _PEM_PRIVATE_KEY_RE.sub(_REDACTED, out)
    out = _COOKIE_HEADER_RE.sub(lambda m: f"{m.group(1)}{_REDACTED}", out)
    out = _AUTH_SCHEME_RE.sub(lambda m: f"{m.group(1)} {_REDACTED}", out)
    out = _EXTRA_URL_PARAM_RE.sub(lambda m: f"{m.group(1)}{_REDACTED}", out)
    out = redact_sensitive_text(out)
    out = out.replace("[REDACTED_PRIVATE_KEY]", _REDACTED)

    def _plain_repl(m: re.Match[str]) -> str:
        val = m.group(3)
        if val.lower() in ("bearer", "basic", "true", "false", "null", "none", ""):
            return m.group(0)
        return f"{m.group(1)}{m.group(2)}{_REDACTED}{m.group(4)}"

    out = _EXTRA_PLAIN_KV_RE.sub(_plain_repl, out)
    out = _EXTRA_KNOWN_KEY_PREFIX_RE.sub(_REDACTED, out)
    return out


def _redact_under_sensitive_key(value: Any, *, max_str_len: int | None = None) -> Any:
    if isinstance(value, str):
        return _REDACTED if value.strip() else ""
    if isinstance(value, dict):
        return {
            str(k): _redact_under_sensitive_key(v, max_str_len=max_str_len)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_redact_under_sensitive_key(item, max_str_len=max_str_len) for item in value]
    return value


def redact_mounted_data(value: Any, *, max_str_len: int | None = None) -> Any:
    """Recursively redact sensitive keys and credential patterns across JSON-like trees."""
    if isinstance(value, str):
        cleaned = redact_mounted_text(value)
        if max_str_len is not None and len(cleaned) > max_str_len:
            cleaned = cleaned[:max_str_len]
        return cleaned
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if _is_sensitive_key(key_str):
                if isinstance(v, str):
                    out[key_str] = _REDACTED if v.strip() else ""
                elif isinstance(v, (dict, list, tuple)):
                    out[key_str] = _redact_under_sensitive_key(v, max_str_len=max_str_len)
                else:
                    out[key_str] = v
            else:
                out[key_str] = redact_mounted_data(v, max_str_len=max_str_len)
        return out
    if isinstance(value, (list, tuple)):
        return [redact_mounted_data(item, max_str_len=max_str_len) for item in value]
    return value


def _truncate_text(text: str, max_len: int) -> str:
    if len(text) <= max_len:
        return text
    return text[:max_len]


def _check_nesting_depth(value: Any, *, max_depth: int = MAX_NESTING_DEPTH, _depth: int = 0) -> None:
    if isinstance(value, dict):
        next_depth = _depth + 1
        if next_depth > max_depth:
            raise ValueError(f"Nesting depth exceeds maximum allowed depth of {max_depth}")
        for v in value.values():
            _check_nesting_depth(v, max_depth=max_depth, _depth=next_depth)
    elif isinstance(value, (list, tuple)):
        next_depth = _depth + 1
        if next_depth > max_depth:
            raise ValueError(f"Nesting depth exceeds maximum allowed depth of {max_depth}")
        for item in value:
            _check_nesting_depth(item, max_depth=max_depth, _depth=next_depth)


# --- Input validators & normalizers ---


def normalize_mounted_agent_id(raw: Any) -> str:
    """Validate and normalize a mounted agent ID (`^[a-z0-9][a-z0-9._-]{0,79}$`)."""
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(f"Invalid agent_id {raw!r}: expected non-empty string")
    aid = raw.strip().lower()
    if not aid or not _MOUNTED_ID_RE.match(aid):
        raise ValueError(
            f"Invalid agent_id {raw!r}: must match ^[a-z0-9][a-z0-9._-]{{0,79}}$"
        )
    return aid


def normalize_mounted_kind(raw: Any) -> str:
    """Validate and normalize an open-ended lowercase kind slug (`^[a-z0-9][a-z0-9._:-]{0,63}$`)."""
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(f"Invalid kind {raw!r}: expected non-empty string")
    kind = raw.strip().lower()
    if not kind or not _MOUNTED_KIND_RE.match(kind):
        raise ValueError(
            f"Invalid kind {raw!r}: must match ^[a-z0-9][a-z0-9._:-]{{0,63}}$"
        )
    return kind


def normalize_mounted_status(raw: Any, *, default: str = "online") -> str:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return default
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(f"Invalid mounted status {raw!r}")
    clean = raw.strip().lower()
    if clean not in VALID_MOUNTED_STATUSES:
        raise ValueError(
            f"Invalid mounted status {raw!r}. Expected one of {VALID_MOUNTED_STATUSES}"
        )
    return clean


def normalize_mounted_ttl(raw: Any, *, default: int = MOUNTED_TTL_DEFAULT_SEC) -> int:
    if raw is None or raw == "":
        return int(default)
    if isinstance(raw, bool):
        raise ValueError(f"Invalid heartbeat_ttl_sec: {raw!r}")
    try:
        val = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid heartbeat_ttl_sec: {raw!r}") from exc
    if val < MOUNTED_TTL_MIN_SEC or val > MOUNTED_TTL_MAX_SEC:
        raise ValueError(
            f"heartbeat_ttl_sec must be between {MOUNTED_TTL_MIN_SEC} and "
            f"{MOUNTED_TTL_MAX_SEC} seconds, got {val}"
        )
    return val


def normalize_linked_task_id(raw: Any) -> str:
    """Validate/normalize a Fleet task reference to canonical `T<digits>` form (or empty string)."""
    if raw is None or isinstance(raw, bool):
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    m = _LINKED_TASK_RE.match(s)
    if not m:
        return ""
    return f"T{m.group(1)}"


def validate_mounted_payload_size(
    raw_bytes_or_obj: Any,
    *,
    max_bytes: int = MAX_MOUNTED_PAYLOAD_BYTES,
) -> int:
    """Measure UTF-8 JSON/byte size and fail-closed with PayloadTooLargeError when exceeding max_bytes."""
    if isinstance(raw_bytes_or_obj, (bytes, bytearray, memoryview)):
        size = len(raw_bytes_or_obj)
    elif isinstance(raw_bytes_or_obj, str):
        size = len(raw_bytes_or_obj.encode("utf-8"))
    else:
        try:
            encoded = json.dumps(
                raw_bytes_or_obj, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Payload is not JSON-serializable: {exc}") from exc
        size = len(encoded)
    if size > max_bytes:
        raise PayloadTooLargeError(
            f"Mounted agent payload size {size} bytes exceeds limit of {max_bytes} bytes"
        )
    return size


def _normalize_tone(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if s in VALID_METRIC_TONES:
        return s
    aliases = {
        "ok": "good",
        "success": "good",
        "green": "good",
        "warning": "warn",
        "yellow": "warn",
        "danger": "error",
        "critical": "error",
        "fatal": "error",
        "red": "error",
        "blue": "info",
        "default": "neutral",
    }
    return aliases.get(s, "neutral")


def _normalize_item_level(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if s in VALID_ITEM_LEVELS:
        return s
    aliases = {
        "warning": "warn",
        "critical": "fatal",
        "ok": "success",
        "done": "success",
        "err": "error",
    }
    return aliases.get(s, "info")


def _sanitize_str_list(
    raw: Any,
    *,
    field_name: str,
    max_count: int,
    max_item_len: int,
) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raise ValueError(f"{field_name} must be a list of strings")
    if len(raw) > max_count:
        raise PayloadTooLargeError(
            f"{field_name} count {len(raw)} exceeds limit of {max_count}"
        )
    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if isinstance(item, (dict, list)):
            raise ValueError(f"{field_name} entries must be scalar strings")
        cleaned = _truncate_text(redact_mounted_text(str(item or "")).strip(), max_item_len)
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return out


def sanitize_recent_items(
    raw_items: Any,
    *,
    now_iso: str | None = None,
) -> list[dict[str, Any]]:
    """Validate, redact, and normalize mounted agent recent_items with hard count/detail/depth caps."""
    if raw_items is None:
        return []
    if not isinstance(raw_items, list):
        raise ValueError("recent_items must be a list")
    if len(raw_items) > MAX_ITEMS_PER_REPORT:
        raise PayloadTooLargeError(
            f"recent_items count {len(raw_items)} exceeds limit of {MAX_ITEMS_PER_REPORT}"
        )

    fallback_ts = now_iso or utc_now()
    sanitized: list[dict[str, Any]] = []
    for idx, raw_item in enumerate(raw_items):
        if not isinstance(raw_item, dict):
            raise ValueError(f"recent_items[{idx}] must be a JSON object")

        raw_detail = raw_item.get("detail")
        if raw_detail is None:
            raw_detail = {}
        if not isinstance(raw_detail, dict):
            raise ValueError(f"recent_items[{idx}].detail must be a JSON object")
        _check_nesting_depth(raw_detail, max_depth=MAX_NESTING_DEPTH)
        # Check raw size before and after redaction so oversized input fails closed.
        validate_mounted_payload_size(raw_detail, max_bytes=MAX_ITEM_DETAIL_BYTES)
        safe_detail = redact_mounted_data(raw_detail, max_str_len=MAX_TEXT_LEN)
        validate_mounted_payload_size(safe_detail, max_bytes=MAX_ITEM_DETAIL_BYTES)

        title = _truncate_text(
            redact_mounted_text(str(raw_item.get("title") or "")).strip(),
            MAX_SUMMARY_LEN,
        )
        summary = _truncate_text(
            redact_mounted_text(str(raw_item.get("summary") or "")).strip(),
            MAX_SUMMARY_LEN,
        )
        status_text = _truncate_text(
            redact_mounted_text(str(raw_item.get("status") or "")).strip(),
            MAX_STATUS_TEXT_LEN,
        )
        level = _normalize_item_level(raw_item.get("level"))

        raw_ts = raw_item.get("timestamp")
        if raw_ts is None or (isinstance(raw_ts, str) and not raw_ts.strip()):
            ts_iso = fallback_ts
        else:
            ts_iso = _format_utc(_coerce_utc(raw_ts))

        raw_id = raw_item.get("id") if raw_item.get("id") is not None else raw_item.get("item_id")
        item_id = _truncate_text(redact_mounted_text(str(raw_id or "")).strip(), MAX_ITEM_ID_LEN)
        if not item_id:
            digest = hashlib.sha256(
                f"{idx}|{ts_iso}|{title}|{summary}".encode("utf-8")
            ).hexdigest()[:16]
            item_id = f"item-{digest}"

        tags = _sanitize_str_list(
            raw_item.get("tags"),
            field_name=f"recent_items[{idx}].tags",
            max_count=MAX_TAGS_COUNT,
            max_item_len=MAX_TAG_LEN,
        )
        linked_task_id = normalize_linked_task_id(raw_item.get("linked_task_id"))

        sanitized.append(
            {
                "id": item_id,
                "title": title,
                "level": level,
                "status": status_text,
                "timestamp": ts_iso,
                "summary": summary,
                "tags": tags,
                "detail": safe_detail,
                "linked_task_id": linked_task_id,
            }
        )
    return sanitized


def sanitize_display_payload(
    raw_display: Any,
    *,
    now_iso: str | None = None,
) -> dict[str, Any]:
    """Validate, redact, and normalize a MountedAgent `display` object."""
    if raw_display is None:
        raw_display = {}
    if not isinstance(raw_display, dict):
        raise ValueError("display must be a JSON object")

    # Enforce nesting depth on all non-recent_items fields (recent_items enforces its own detail depth).
    for k, v in raw_display.items():
        if k == "recent_items":
            continue
        _check_nesting_depth(v, max_depth=MAX_NESTING_DEPTH)

    summary_text = _truncate_text(
        redact_mounted_text(str(raw_display.get("summary_text") or "")).strip(),
        MAX_SUMMARY_LEN,
    )
    action_hint = _truncate_text(
        redact_mounted_text(str(raw_display.get("action_hint") or "")).strip(),
        MAX_TEXT_LEN,
    )

    raw_metrics = raw_display.get("metrics")
    if raw_metrics is None:
        raw_metrics = []
    if not isinstance(raw_metrics, list):
        raise ValueError("display.metrics must be a list")
    if len(raw_metrics) > MAX_METRICS_COUNT:
        raise PayloadTooLargeError(
            f"display.metrics count {len(raw_metrics)} exceeds limit of {MAX_METRICS_COUNT}"
        )
    metrics: list[dict[str, Any]] = []
    for idx, m in enumerate(raw_metrics):
        if not isinstance(m, dict):
            raise ValueError(f"display.metrics[{idx}] must be a JSON object")
        raw_key = str(m.get("key") or "").strip()
        raw_label = str(m.get("label") or "").strip()
        key = _truncate_text(redact_mounted_text(raw_key or raw_label or f"metric_{idx + 1}"), 64)
        label = _truncate_text(redact_mounted_text(raw_label or raw_key or key), 120)
        raw_val = m.get("value", "")
        if isinstance(raw_val, (dict, list)):
            raise ValueError(f"display.metrics[{idx}].value must be a scalar")
        if isinstance(raw_val, bool):
            val: Any = raw_val
        elif isinstance(raw_val, (int, float)):
            val = raw_val
        elif raw_val is None:
            val = ""
        else:
            val_str = str(raw_val)
            if (_is_sensitive_key(raw_key) or _is_sensitive_key(raw_label)) and val_str.strip() and not _NUMERIC_METRIC_RE.match(val_str.strip()):
                val = _REDACTED
            else:
                val = _truncate_text(redact_mounted_text(val_str), 240)
        unit = _truncate_text(redact_mounted_text(str(m.get("unit") or "")).strip(), 32)
        tone = _normalize_tone(m.get("tone"))
        entry: dict[str, Any] = {
            "key": key,
            "label": label,
            "value": val,
            "tone": tone,
        }
        if unit:
            entry["unit"] = unit
        metrics.append(entry)

    raw_badges = raw_display.get("badges")
    if raw_badges is None:
        raw_badges = []
    if not isinstance(raw_badges, list):
        raise ValueError("display.badges must be a list")
    if len(raw_badges) > MAX_BADGES_COUNT:
        raise PayloadTooLargeError(
            f"display.badges count {len(raw_badges)} exceeds limit of {MAX_BADGES_COUNT}"
        )
    badges: list[dict[str, str]] = []
    for idx, b in enumerate(raw_badges):
        if isinstance(b, str):
            lbl = _truncate_text(redact_mounted_text(b).strip(), 120)
            if lbl:
                badges.append({"label": lbl, "tone": "neutral"})
        elif isinstance(b, dict):
            raw_lbl = b.get("label") if b.get("label") is not None else b.get("text")
            lbl = _truncate_text(redact_mounted_text(str(raw_lbl or "")).strip(), 120)
            if not lbl:
                continue
            badges.append({"label": lbl, "tone": _normalize_tone(b.get("tone"))})
        else:
            raise ValueError(f"display.badges[{idx}] must be a string or JSON object")

    tags = _sanitize_str_list(
        raw_display.get("tags"),
        field_name="display.tags",
        max_count=MAX_TAGS_COUNT,
        max_item_len=MAX_TAG_LEN,
    )

    recent_items = sanitize_recent_items(raw_display.get("recent_items"), now_iso=now_iso)

    return {
        "summary_text": summary_text,
        "metrics": metrics,
        "badges": badges,
        "tags": tags,
        "action_hint": action_hint,
        "recent_items": recent_items,
    }


def _strip_recent_items_for_storage(display: dict[str, Any]) -> dict[str, Any]:
    return {
        "summary_text": str(display.get("summary_text") or ""),
        "metrics": list(display.get("metrics") or []),
        "badges": list(display.get("badges") or []),
        "tags": list(display.get("tags") or []),
        "action_hint": str(display.get("action_hint") or ""),
    }


# --- Dynamic TTL lifecycle evaluation & Fleet bucket mapping ---


def evaluate_mounted_agent_lifecycle(
    agent: dict[str, Any],
    now_dt: datetime | str | None = None,
) -> dict[str, Any]:
    """Compute effective status, active flag, and TTL expiry without mutating SQLite."""
    now = _coerce_utc(now_dt)
    source = str(agent.get("source") or "external").strip().lower()
    enabled = bool(agent.get("enabled", True))
    raw_status = str(
        agent.get("status") or ("idle" if source == "builtin" else "online")
    ).strip().lower()

    if source == "builtin":
        kind = str(agent.get("kind") or "").strip().lower()
        interval_sec = max(10, int(agent.get("interval_sec") or 60))
        config = agent.get("config") if isinstance(agent.get("config"), dict) else {}
        cursor = agent.get("cursor") if isinstance(agent.get("cursor"), dict) else {}
        raw_timeout = config.get("heartbeat_timeout_sec")
        try:
            ttl_sec = (
                max(MOUNTED_TTL_MIN_SEC, int(raw_timeout))
                if raw_timeout is not None
                else max(interval_sec * 3, MOUNTED_TTL_DEFAULT_SEC)
            )
        except (TypeError, ValueError):
            ttl_sec = max(interval_sec * 3, MOUNTED_TTL_DEFAULT_SEC)

        last_hb_raw = agent.get("last_heartbeat_at") or cursor.get("last_heartbeat_at")
        last_hb_dt = _parse_utc(last_hb_raw) if last_hb_raw else None

        if not enabled or raw_status == "paused":
            return {
                "effective_status": "paused",
                "raw_status": raw_status,
                "is_active": False,
                "ttl_expired": False,
                "heartbeat_ttl_sec": ttl_sec,
                "ttl_remaining_sec": 0,
                "last_heartbeat_at": last_hb_raw or None,
            }

        if kind == "external_observer":
            if last_hb_dt is not None:
                age_sec = (now - last_hb_dt).total_seconds()
                if age_sec > ttl_sec:
                    return {
                        "effective_status": "offline",
                        "raw_status": raw_status,
                        "is_active": False,
                        "ttl_expired": True,
                        "heartbeat_ttl_sec": ttl_sec,
                        "ttl_remaining_sec": 0,
                        "last_heartbeat_at": _format_utc(last_hb_dt),
                    }
                remaining = max(0, int(ttl_sec - max(0.0, age_sec)))
            elif bool(config.get("require_heartbeat", False)):
                created_dt = _parse_utc(agent.get("created_at"))
                age_sec = (now - created_dt).total_seconds() if created_dt else float(ttl_sec + 1)
                if age_sec > ttl_sec:
                    return {
                        "effective_status": "offline",
                        "raw_status": raw_status,
                        "is_active": False,
                        "ttl_expired": True,
                        "heartbeat_ttl_sec": ttl_sec,
                        "ttl_remaining_sec": 0,
                        "last_heartbeat_at": None,
                    }
                remaining = max(0, int(ttl_sec - max(0.0, age_sec)))
            else:
                remaining = ttl_sec
        else:
            remaining = ttl_sec

        if raw_status == "ok":
            effective_status = "online"
        elif raw_status in ACTIVE_MOUNTED_STATUSES:
            effective_status = raw_status
        else:
            effective_status = "idle"

        return {
            "effective_status": effective_status,
            "raw_status": raw_status,
            "is_active": True,
            "ttl_expired": False,
            "heartbeat_ttl_sec": ttl_sec,
            "ttl_remaining_sec": remaining,
            "last_heartbeat_at": (
                _format_utc(last_hb_dt) if last_hb_dt is not None else (last_hb_raw or None)
            ),
        }

    # External mounted agent
    try:
        ttl_sec = max(
            MOUNTED_TTL_MIN_SEC,
            min(MOUNTED_TTL_MAX_SEC, int(agent.get("heartbeat_ttl_sec") or MOUNTED_TTL_DEFAULT_SEC)),
        )
    except (TypeError, ValueError):
        ttl_sec = MOUNTED_TTL_DEFAULT_SEC

    last_hb_raw = agent.get("last_heartbeat_at")
    last_hb_dt = _parse_utc(last_hb_raw) if last_hb_raw else None

    if not enabled:
        return {
            "effective_status": "paused",
            "raw_status": raw_status,
            "is_active": False,
            "ttl_expired": False,
            "heartbeat_ttl_sec": ttl_sec,
            "ttl_remaining_sec": 0,
            "last_heartbeat_at": _format_utc(last_hb_dt) if last_hb_dt else None,
        }

    if raw_status in ("offline", "paused"):
        return {
            "effective_status": raw_status,
            "raw_status": raw_status,
            "is_active": False,
            "ttl_expired": False,
            "heartbeat_ttl_sec": ttl_sec,
            "ttl_remaining_sec": 0,
            "last_heartbeat_at": _format_utc(last_hb_dt) if last_hb_dt else None,
        }

    if last_hb_dt is None:
        return {
            "effective_status": "offline",
            "raw_status": raw_status,
            "is_active": False,
            "ttl_expired": True,
            "heartbeat_ttl_sec": ttl_sec,
            "ttl_remaining_sec": 0,
            "last_heartbeat_at": None,
        }

    age_sec = (now - last_hb_dt).total_seconds()
    if age_sec > ttl_sec:
        return {
            "effective_status": "offline",
            "raw_status": raw_status,
            "is_active": False,
            "ttl_expired": True,
            "heartbeat_ttl_sec": ttl_sec,
            "ttl_remaining_sec": 0,
            "last_heartbeat_at": _format_utc(last_hb_dt),
        }

    effective_status = raw_status if raw_status in ACTIVE_MOUNTED_STATUSES else "online"
    remaining = max(0, int(ttl_sec - max(0.0, age_sec)))
    return {
        "effective_status": effective_status,
        "raw_status": raw_status,
        "is_active": True,
        "ttl_expired": False,
        "heartbeat_ttl_sec": ttl_sec,
        "ttl_remaining_sec": remaining,
        "last_heartbeat_at": _format_utc(last_hb_dt),
    }


def mounted_status_to_fleet_bucket(effective_status: str) -> str | None:
    """Map an effective mounted status to Fleet's unified top-level agent bucket."""
    st = str(effective_status or "").strip().lower()
    if st in ("active", "polling"):
        return "working"
    if st in ("online", "idle"):
        return "idle"
    if st in ("degraded", "auth_required", "error"):
        return "blocked"
    return None


# --- Display adapter registry (decouples builtin pollers from core schema) ---

MountedDisplayAdapter = Callable[
    [dict[str, Any], dict[str, Any], list[dict[str, Any]]],
    dict[str, Any],
]

_ADAPTER_REGISTRY_LOCK = threading.RLock()
_ADAPTER_REGISTRY: dict[str, MountedDisplayAdapter] = {}


def register_mounted_display_adapter(kind: str, adapter_fn: MountedDisplayAdapter) -> None:
    """Register a display projection adapter for a mounted/builtin agent kind."""
    clean_kind = normalize_mounted_kind(kind)
    if not callable(adapter_fn):
        raise TypeError("adapter_fn must be callable")
    with _ADAPTER_REGISTRY_LOCK:
        _ADAPTER_REGISTRY[clean_kind] = adapter_fn


def get_mounted_display_adapter(kind: str) -> MountedDisplayAdapter | None:
    clean_kind = str(kind or "").strip().lower()
    if not clean_kind:
        return None
    with _ADAPTER_REGISTRY_LOCK:
        return _ADAPTER_REGISTRY.get(clean_kind)


def unregister_mounted_display_adapter(kind: str) -> None:
    clean_kind = str(kind or "").strip().lower()
    if not clean_kind:
        return
    with _ADAPTER_REGISTRY_LOCK:
        _ADAPTER_REGISTRY.pop(clean_kind, None)


def list_registered_mounted_display_adapters() -> list[str]:
    with _ADAPTER_REGISTRY_LOCK:
        return sorted(_ADAPTER_REGISTRY.keys())


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return default


def _default_builtin_poller_adapter(
    poller: dict[str, Any],
    counts: dict[str, Any],
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    """Generic fallback display adapter for any builtin poller kind without a custom adapter."""
    kind = str(poller.get("kind") or "poller").strip().lower()
    status = str(poller.get("status") or "idle").strip().lower()
    run_count = _safe_int(poller.get("run_count"))
    hit_count = _safe_int(poller.get("hit_count"))
    error_count = _safe_int(poller.get("error_count"))
    interval_sec = _safe_int(poller.get("interval_sec"), 60) or 60
    total_findings = _safe_int((counts or {}).get("total_findings"))

    metrics: list[dict[str, Any]] = [
        {"key": "run_count", "label": "巡检次数", "value": run_count, "tone": "neutral"},
        {
            "key": "hit_count",
            "label": "命中数",
            "value": max(hit_count, total_findings),
            "tone": "info" if max(hit_count, total_findings) > 0 else "neutral",
        },
        {
            "key": "error_count",
            "label": "异常数",
            "value": error_count,
            "tone": "error" if error_count > 0 else "good",
        },
        {
            "key": "interval_sec",
            "label": "周期",
            "value": interval_sec,
            "unit": "s",
            "tone": "neutral",
        },
    ]

    badges: list[dict[str, str]] = [{"label": "builtin", "tone": "info"}]
    if kind:
        badges.append({"label": kind, "tone": "neutral"})

    action_hint = ""
    if status == "auth_required":
        action_hint = str(poller.get("last_error") or "认证失效，请重新登录后重试")
    elif status == "error" and poller.get("last_error"):
        action_hint = str(poller.get("last_error") or "")

    recent_items: list[dict[str, Any]] = []
    for f in findings or []:
        f_state = str(f.get("state") or "detected").strip().lower()
        if f_state == "error":
            lvl = "error"
        elif f_state == "fixed":
            lvl = "success"
        elif f_state in ("detected", "bug_created", "assigned"):
            lvl = "warn"
        else:
            lvl = "info"
        item_tags = [
            str(x).strip()
            for x in (f.get("error_code"), f.get("game_id"), f.get("bug_status"))
            if str(x or "").strip()
        ]
        detail: dict[str, Any] = {}
        if isinstance(f.get("anchor"), dict) and f["anchor"]:
            detail["anchor"] = copy.deepcopy(f["anchor"])
        for meta_k in ("fingerprint", "source_key", "error_code", "game_id", "replica_id", "bug_record_id", "bug_status", "occurrence_count"):
            if f.get(meta_k):
                detail[meta_k] = f[meta_k]
        recent_items.append(
            {
                "id": f"finding-{f['id']}" if f.get("id") is not None else str(f.get("fingerprint") or ""),
                "title": str(f.get("title") or f.get("error_code") or f.get("fingerprint") or "Finding"),
                "level": lvl,
                "status": f_state,
                "timestamp": f.get("last_seen_at") or f.get("updated_at") or utc_now(),
                "summary": str(f.get("summary") or ""),
                "tags": item_tags,
                "detail": detail,
                "linked_task_id": str(f.get("fleet_task_id") or ""),
            }
        )

    return sanitize_display_payload(
        {
            "summary_text": str(poller.get("last_summary") or ""),
            "metrics": metrics,
            "badges": badges,
            "tags": ["builtin", kind] if kind else ["builtin"],
            "action_hint": action_hint,
            "recent_items": recent_items,
        }
    )


def _safe_ensure_builtin_pollers_registered() -> None:
    try:
        from .poller_registry import ensure_builtin_pollers_registered

        ensure_builtin_pollers_registered()
    except Exception:
        pass


# --- Projection helpers ---


def _db_item_to_contract(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row.get("item_id") or row.get("id") or ""),
        "title": redact_mounted_text(str(row.get("title") or "")),
        "level": _normalize_item_level(row.get("level")),
        "status": redact_mounted_text(str(row.get("status") or "")),
        "timestamp": str(row.get("timestamp") or ""),
        "summary": redact_mounted_text(str(row.get("summary") or "")),
        "tags": [redact_mounted_text(str(t)) for t in (row.get("tags") or [])],
        "detail": redact_mounted_data(row.get("detail") if isinstance(row.get("detail"), dict) else {}),
        "linked_task_id": normalize_linked_task_id(row.get("linked_task_id")),
    }


def _project_external_agent(
    row: dict[str, Any],
    items: list[dict[str, Any]],
    *,
    now_dt: datetime,
    preview_items_limit: int,
) -> dict[str, Any]:
    lifecycle = evaluate_mounted_agent_lifecycle(row, now_dt=now_dt)
    stored_display = row.get("display") if isinstance(row.get("display"), dict) else {}
    safe_display = sanitize_display_payload(stored_display)
    projected_items = [_db_item_to_contract(it) for it in items[: max(0, int(preview_items_limit))]]
    safe_display["recent_items"] = projected_items

    aid = str(row.get("agent_id") or "")
    return {
        "agent_id": aid,
        "id": aid,
        "name": _truncate_text(redact_mounted_text(str(row.get("name") or aid)), MAX_NAME_LEN),
        "kind": str(row.get("kind") or "external"),
        "category": _truncate_text(redact_mounted_text(str(row.get("category") or "")), MAX_CATEGORY_LEN),
        "source": str(row.get("source") or "external"),
        "description": _truncate_text(redact_mounted_text(str(row.get("description") or "")), MAX_TEXT_LEN),
        "status": lifecycle["effective_status"],
        "raw_status": lifecycle["raw_status"],
        "enabled": bool(row.get("enabled", True)),
        "is_active": bool(lifecycle["is_active"]),
        "ttl_expired": bool(lifecycle["ttl_expired"]),
        "heartbeat_ttl_sec": int(lifecycle["heartbeat_ttl_sec"]),
        "ttl_remaining_sec": int(lifecycle["ttl_remaining_sec"]),
        "last_heartbeat_at": lifecycle["last_heartbeat_at"],
        "interval_sec": None,
        "last_run_at": None,
        "next_run_at": None,
        "capabilities": [redact_mounted_text(str(c)) for c in (row.get("capabilities") or [])],
        "display": safe_display,
        "last_error": _truncate_text(redact_mounted_text(str(row.get("last_error") or "")), MAX_TEXT_LEN),
        "created_at": str(row.get("created_at") or ""),
        "updated_at": str(row.get("updated_at") or ""),
    }


def _project_builtin_poller(
    poller: dict[str, Any],
    counts: dict[str, Any],
    findings: list[dict[str, Any]],
    *,
    now_dt: datetime,
    preview_items_limit: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    pid = str(poller.get("id") or "")
    kind = str(poller.get("kind") or "poller").strip().lower()
    poller_with_source = {**poller, "source": "builtin"}
    lifecycle = evaluate_mounted_agent_lifecycle(poller_with_source, now_dt=now_dt)

    adapter = get_mounted_display_adapter(kind) or _default_builtin_poller_adapter
    try:
        raw_display = adapter(poller, counts or {}, findings or [])
        safe_display = sanitize_display_payload(raw_display)
    except Exception:
        safe_display = _default_builtin_poller_adapter(poller, counts or {}, findings or [])

    all_items = list(safe_display.get("recent_items") or [])
    safe_display["recent_items"] = all_items[: max(0, int(preview_items_limit))]

    agent_dict = {
        "agent_id": pid,
        "id": pid,
        "name": _truncate_text(redact_mounted_text(str(poller.get("name") or pid)), MAX_NAME_LEN),
        "kind": kind,
        "category": "poller",
        "source": "builtin",
        "description": _truncate_text(redact_mounted_text(str(poller.get("description") or "")), MAX_TEXT_LEN),
        "status": lifecycle["effective_status"],
        "raw_status": lifecycle["raw_status"],
        "enabled": bool(poller.get("enabled", True)),
        "is_active": bool(lifecycle["is_active"]),
        "ttl_expired": bool(lifecycle["ttl_expired"]),
        "heartbeat_ttl_sec": int(lifecycle["heartbeat_ttl_sec"]),
        "ttl_remaining_sec": int(lifecycle["ttl_remaining_sec"]),
        "last_heartbeat_at": lifecycle["last_heartbeat_at"],
        "interval_sec": _safe_int(poller.get("interval_sec"), 60) or 60,
        "last_run_at": poller.get("last_run_at"),
        "next_run_at": poller.get("next_run_at"),
        "capabilities": ["poll", "run_once", "toggle"],
        "display": safe_display,
        "last_error": _truncate_text(redact_mounted_text(str(poller.get("last_error") or "")), MAX_TEXT_LEN),
        "created_at": str(poller.get("created_at") or ""),
        "updated_at": str(poller.get("updated_at") or ""),
    }
    return agent_dict, all_items


def _extract_display_and_items(
    payload: dict[str, Any],
    *,
    existing_display: dict[str, Any] | None = None,
    replace_display: bool = False,
    now_iso: str,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]] | None]:
    """Merge top-level display shorthand fields with payload['display'] and sanitize both display & items."""
    raw_display_obj = payload.get("display")
    if raw_display_obj is not None and not isinstance(raw_display_obj, dict):
        raise ValueError("display must be a JSON object")

    display_keys = ("summary_text", "metrics", "badges", "tags", "action_hint")
    has_summary_alias = "summary" in payload and payload.get("summary") is not None
    has_display_update = (
        raw_display_obj is not None
        or any(k in payload for k in display_keys)
        or has_summary_alias
    )

    raw_items_present = False
    raw_items_val: Any = None
    if "recent_items" in payload:
        raw_items_present = True
        raw_items_val = payload.get("recent_items")
    elif "items" in payload:
        raw_items_present = True
        raw_items_val = payload.get("items")
    elif isinstance(raw_display_obj, dict) and "recent_items" in raw_display_obj:
        raw_items_present = True
        raw_items_val = raw_display_obj.get("recent_items")

    sanitized_items: list[dict[str, Any]] | None = None
    if raw_items_present:
        sanitized_items = sanitize_recent_items(raw_items_val, now_iso=now_iso)

    sanitized_display_for_storage: dict[str, Any] | None = None
    if has_display_update:
        if replace_display or existing_display is None:
            merged_raw: dict[str, Any] = {}
        else:
            merged_raw = _strip_recent_items_for_storage(existing_display)

        if isinstance(raw_display_obj, dict):
            for k, v in raw_display_obj.items():
                if k == "recent_items":
                    continue
                if k == "summary":
                    if raw_display_obj.get("summary_text") is None and v is not None:
                        merged_raw["summary_text"] = v
                    continue
                merged_raw[k] = v

        if has_summary_alias and payload.get("summary_text") is None:
            merged_raw["summary_text"] = payload["summary"]

        for k in display_keys:
            if k in payload and payload[k] is not None:
                merged_raw[k] = payload[k]

        full_sanitized = sanitize_display_payload(merged_raw, now_iso=now_iso)
        sanitized_display_for_storage = _strip_recent_items_for_storage(full_sanitized)

    return sanitized_display_for_storage, sanitized_items


def _sanitize_meta(raw_meta: Any) -> dict[str, Any]:
    if raw_meta is None:
        return {}
    if not isinstance(raw_meta, dict):
        raise ValueError("meta must be a JSON object")
    _check_nesting_depth(raw_meta, max_depth=MAX_NESTING_DEPTH)
    validate_mounted_payload_size(raw_meta, max_bytes=MAX_ITEM_DETAIL_BYTES)
    safe = redact_mounted_data(raw_meta, max_str_len=MAX_TEXT_LEN)
    validate_mounted_payload_size(safe, max_bytes=MAX_ITEM_DETAIL_BYTES)
    return safe


# --- Unified business operations ---


def register_mounted_agent(
    db: FleetDB,
    payload: dict[str, Any],
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Register (or idempotently update) an external mounted agent; forbids colliding with builtin pollers."""
    if not isinstance(payload, dict):
        raise ValueError("payload must be a JSON object")
    validate_mounted_payload_size(payload)

    raw_id = payload.get("agent_id") if payload.get("agent_id") is not None else payload.get("id")
    aid = normalize_mounted_agent_id(raw_id)

    if db.get_poller(aid) is not None:
        raise ValueError(f"Mounted agent ID {aid!r} conflicts with existing builtin poller")

    kind = normalize_mounted_kind(payload.get("kind"))
    status = normalize_mounted_status(payload.get("status"), default="online")
    raw_ttl = (
        payload.get("heartbeat_ttl_sec")
        if payload.get("heartbeat_ttl_sec") is not None
        else payload.get("ttl_sec")
    )
    ttl_sec = normalize_mounted_ttl(raw_ttl, default=MOUNTED_TTL_DEFAULT_SEC)

    enabled_raw = payload.get("enabled", True)
    if not isinstance(enabled_raw, bool):
        raise ValueError(f"enabled must be a boolean, got {enabled_raw!r}")

    now = _coerce_utc(now_dt)
    now_iso = _format_utc(now)

    name = _truncate_text(
        redact_mounted_text(str(payload.get("name") or "").strip()) or aid,
        MAX_NAME_LEN,
    )
    category = _truncate_text(
        redact_mounted_text(str(payload.get("category") or "").strip()),
        MAX_CATEGORY_LEN,
    )
    description = _truncate_text(
        redact_mounted_text(str(payload.get("description") or "")),
        MAX_TEXT_LEN,
    )
    capabilities = _sanitize_str_list(
        payload.get("capabilities"),
        field_name="capabilities",
        max_count=MAX_CAPABILITIES_COUNT,
        max_item_len=64,
    )
    meta = _sanitize_meta(payload.get("meta"))
    last_error = _truncate_text(
        redact_mounted_text(str(payload.get("last_error") or "")),
        MAX_TEXT_LEN,
    )

    existing = db.get_mounted_agent(aid)
    display_for_storage, sanitized_items = _extract_display_and_items(
        payload,
        existing_display=existing["display"] if existing else None,
        replace_display=bool(payload.get("replace_display", False)),
        now_iso=now_iso,
    )
    if display_for_storage is None:
        display_for_storage = (
            _strip_recent_items_for_storage(existing["display"])
            if existing
            else _strip_recent_items_for_storage(sanitize_display_payload({}))
        )

    saved = db.upsert_mounted_agent(
        aid,
        name=name,
        kind=kind,
        category=category,
        source="external",
        description=description,
        status=status if enabled_raw else "paused",
        enabled=enabled_raw,
        heartbeat_ttl_sec=ttl_sec,
        last_heartbeat_at=now_iso,
        capabilities=capabilities,
        display=display_for_storage,
        meta=meta,
        last_error=last_error,
    )

    items: list[dict[str, Any]]
    if sanitized_items is not None:
        commit_res = db.commit_mounted_agent_report(
            aid,
            runtime_fields={"last_heartbeat_at": now_iso},
            display=display_for_storage,
            items=sanitized_items,
            replace_items=bool(payload.get("replace_items", False)),
            retention_limit=MAX_ITEMS_RETENTION,
        )
        saved = commit_res["agent"]
        items = commit_res["items"]
    else:
        items = db.list_mounted_agent_items(aid, limit=MAX_ITEMS_RETENTION)

    return _project_external_agent(saved, items, now_dt=now, preview_items_limit=5)


def heartbeat_mounted_agent(
    db: FleetDB,
    payload: dict[str, Any],
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Refresh an external mounted agent's heartbeat and optional runtime/display/item updates."""
    if not isinstance(payload, dict):
        raise ValueError("payload must be a JSON object")
    validate_mounted_payload_size(payload)

    raw_id = payload.get("agent_id") if payload.get("agent_id") is not None else payload.get("id")
    aid = normalize_mounted_agent_id(raw_id)
    now = _coerce_utc(now_dt)
    now_iso = _format_utc(now)

    existing = db.get_mounted_agent(aid)
    if existing is None:
        if not bool(payload.get("auto_register", False)):
            raise LookupError(f"Mounted agent not found: {aid}")
        reg_payload = dict(payload)
        reg_payload["agent_id"] = aid
        if not reg_payload.get("kind"):
            reg_payload["kind"] = "external"
        return register_mounted_agent(db, reg_payload, now_dt=now)

    runtime_fields: dict[str, Any] = {"last_heartbeat_at": now_iso}
    if "status" in payload and payload["status"] is not None:
        runtime_fields["status"] = normalize_mounted_status(payload["status"])
    elif str(existing.get("status") or "").strip().lower() == "offline":
        runtime_fields["status"] = "online"

    if "heartbeat_ttl_sec" in payload or "ttl_sec" in payload:
        raw_ttl = (
            payload.get("heartbeat_ttl_sec")
            if "heartbeat_ttl_sec" in payload
            else payload.get("ttl_sec")
        )
        if raw_ttl is not None:
            runtime_fields["heartbeat_ttl_sec"] = normalize_mounted_ttl(raw_ttl)

    if "enabled" in payload and payload["enabled"] is not None:
        if not isinstance(payload["enabled"], bool):
            raise ValueError(f"enabled must be a boolean, got {payload['enabled']!r}")
        runtime_fields["enabled"] = payload["enabled"]
        if not payload["enabled"] and "status" not in runtime_fields:
            runtime_fields["status"] = "paused"
        elif (
            payload["enabled"]
            and "status" not in runtime_fields
            and str(existing.get("status") or "").strip().lower() == "paused"
        ):
            runtime_fields["status"] = "online"

    if "name" in payload and payload["name"] is not None and str(payload["name"]).strip():
        runtime_fields["name"] = _truncate_text(
            redact_mounted_text(str(payload["name"]).strip()), MAX_NAME_LEN
        )
    if "category" in payload and payload["category"] is not None:
        runtime_fields["category"] = _truncate_text(
            redact_mounted_text(str(payload["category"]).strip()), MAX_CATEGORY_LEN
        )
    if "description" in payload and payload["description"] is not None:
        runtime_fields["description"] = _truncate_text(
            redact_mounted_text(str(payload["description"])), MAX_TEXT_LEN
        )
    if "capabilities" in payload and payload["capabilities"] is not None:
        runtime_fields["capabilities"] = _sanitize_str_list(
            payload["capabilities"],
            field_name="capabilities",
            max_count=MAX_CAPABILITIES_COUNT,
            max_item_len=64,
        )
    if "meta" in payload and payload["meta"] is not None:
        runtime_fields["meta"] = _sanitize_meta(payload["meta"])
    if "last_error" in payload and payload["last_error"] is not None:
        runtime_fields["last_error"] = _truncate_text(
            redact_mounted_text(str(payload["last_error"])), MAX_TEXT_LEN
        )

    display_for_storage, sanitized_items = _extract_display_and_items(
        payload,
        existing_display=existing.get("display"),
        replace_display=bool(payload.get("replace_display", False)),
        now_iso=now_iso,
    )

    commit_res = db.commit_mounted_agent_report(
        aid,
        runtime_fields=runtime_fields,
        display=display_for_storage,
        items=sanitized_items,
        replace_items=bool(payload.get("replace_items", False)),
        retention_limit=MAX_ITEMS_RETENTION,
    )
    return _project_external_agent(
        commit_res["agent"],
        commit_res["items"],
        now_dt=now,
        preview_items_limit=5,
    )


def report_mounted_agent(
    db: FleetDB,
    payload: dict[str, Any],
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Report/merge or replace display metrics & recent_items for a mounted agent and refresh heartbeat."""
    return heartbeat_mounted_agent(db, payload, now_dt=now_dt)


def remove_mounted_agent(db: FleetDB, agent_id: str) -> bool:
    """Remove a mounted agent from mounted_agents (cascading items), or fallback to builtin poller."""
    aid = normalize_mounted_agent_id(agent_id)
    if db.delete_mounted_agent(aid):
        return True
    if db.get_poller(aid) is not None:
        return db.delete_poller(aid)
    return False


def clear_mounted_agent_error(
    db: FleetDB,
    agent_id: str,
    *,
    summary: str = "",
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Reset error/auth_required/degraded state for either an external mounted agent or builtin poller."""
    _safe_ensure_builtin_pollers_registered()
    aid = normalize_mounted_agent_id(agent_id)
    now = _coerce_utc(now_dt)
    now_iso = _format_utc(now)
    clean_summary = _truncate_text(redact_mounted_text(str(summary or "")).strip(), MAX_SUMMARY_LEN)

    ext = db.get_mounted_agent(aid)
    if ext is not None:
        enabled = bool(ext.get("enabled", True))
        target_status = "online" if enabled else "paused"
        prev_display = copy.deepcopy(ext.get("display") if isinstance(ext.get("display"), dict) else {})
        prev_display["action_hint"] = ""
        if clean_summary:
            prev_display["summary_text"] = clean_summary
        elif str(prev_display.get("summary_text") or "").strip() == str(ext.get("last_error") or "").strip():
            prev_display["summary_text"] = "异常已清除，等待下次状态上报"
        runtime_fields: dict[str, Any] = {
            "status": target_status,
            "last_error": "",
        }
        if enabled:
            runtime_fields["last_heartbeat_at"] = now_iso
        commit_res = db.commit_mounted_agent_report(
            aid,
            runtime_fields=runtime_fields,
            display=prev_display,
        )
        db.add_event(
            "mounted_error_cleared",
            f"已清除外部挂载 Agent {aid} 的异常状态（状态恢复为 {target_status}）",
        )
        return _project_external_agent(
            commit_res["agent"],
            commit_res["items"],
            now_dt=now,
            preview_items_limit=5,
        )

    poller = db.get_poller(aid)
    if poller is not None:
        enabled = bool(poller.get("enabled", True))
        target_status = "idle" if enabled else "paused"
        updated = db.update_poller_runtime(aid, status=target_status, last_error="")
        if updated is None:
            raise LookupError(f"Mounted agent not found: {agent_id}")
        db.add_event(
            "mounted_error_cleared",
            f"已清除内置挂载 Agent {aid} 的异常状态（状态恢复为 {target_status}）",
        )
        counts = db.get_poller_finding_counts().get(aid) or {}
        findings = db.list_poller_findings(aid, limit=5)
        agent_dict, _ = _project_builtin_poller(
            updated,
            counts,
            findings,
            now_dt=now,
            preview_items_limit=5,
        )
        return agent_dict

    raise LookupError(f"Mounted agent not found: {agent_id}")


def set_mounted_agent_enabled(
    db: FleetDB,
    agent_id: str,
    enabled: bool,
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Pause or resume either an external mounted agent or a builtin poller."""
    _safe_ensure_builtin_pollers_registered()
    aid = normalize_mounted_agent_id(agent_id)
    now = _coerce_utc(now_dt)
    now_iso = _format_utc(now)
    want_enabled = bool(enabled)

    ext = db.get_mounted_agent(aid)
    if ext is not None:
        runtime_fields: dict[str, Any] = {
            "enabled": want_enabled,
            "status": "online" if want_enabled else "paused",
        }
        if want_enabled:
            runtime_fields["last_heartbeat_at"] = now_iso
        commit_res = db.commit_mounted_agent_report(aid, runtime_fields=runtime_fields)
        db.add_event(
            "mounted_toggled",
            f"外部挂载 Agent {aid} 已{'恢复启用' if want_enabled else '暂停'}",
        )
        return _project_external_agent(
            commit_res["agent"],
            commit_res["items"],
            now_dt=now,
            preview_items_limit=5,
        )

    poller = db.get_poller(aid)
    if poller is not None:
        updated = db.set_poller_enabled(aid, want_enabled)
        if updated is None:
            raise LookupError(f"Mounted agent not found: {agent_id}")
        db.add_event(
            "mounted_toggled",
            f"内置挂载 Agent {aid} 已{'启动' if want_enabled else '暂停'}",
        )
        counts = db.get_poller_finding_counts().get(aid) or {}
        findings = db.list_poller_findings(aid, limit=5)
        agent_dict, _ = _project_builtin_poller(
            updated,
            counts,
            findings,
            now_dt=now,
            preview_items_limit=5,
        )
        return agent_dict

    raise LookupError(f"Mounted agent not found: {agent_id}")


def build_mounted_repair_task_spec(
    db: FleetDB,
    agent_id: str,
    *,
    note: str = "",
    repo: str = "",
    priority: int | str = 1,
    available_repos: list[str] | None = None,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Build a redacted diagnostic Fleet repair task specification for a mounted agent anomaly."""
    _safe_ensure_builtin_pollers_registered()
    aid = normalize_mounted_agent_id(agent_id)
    detail = build_mounted_agent_detail_payload(
        db,
        aid,
        now_dt=now_dt,
        items_limit=20,
        runs_limit=10,
    )
    if detail is None:
        raise LookupError(f"Mounted agent not found: {agent_id}")

    agent = detail["agent"]
    display = agent.get("display") if isinstance(agent.get("display"), dict) else {}
    source = str(agent.get("source") or "external")
    kind = str(agent.get("kind") or "agent")
    name = str(agent.get("name") or aid)
    status = str(agent.get("status") or "unknown")
    last_error = redact_mounted_text(str(agent.get("last_error") or "")).strip()
    summary_text = redact_mounted_text(str(display.get("summary_text") or "")).strip()
    action_hint = redact_mounted_text(str(display.get("action_hint") or "")).strip()
    user_note = redact_mounted_text(str(note or "")).strip()

    config_block = ""
    if source == "builtin":
        raw_poller = db.get_poller(aid) or {}
        raw_cfg = raw_poller.get("config") if isinstance(raw_poller.get("config"), dict) else {}
        safe_cfg = redact_mounted_data(raw_cfg)
        config_block = json.dumps(safe_cfg, ensure_ascii=False, indent=2)

    runs = list(detail.get("runs") or [])
    failed_runs = [r for r in runs if str(r.get("status") or "").lower() in ("error", "auth_required", "failed", "degraded") or r.get("error")]
    selected_runs = (failed_runs or runs)[:5]
    run_lines: list[str] = []
    for r in selected_runs:
        ts = str(r.get("started_at") or r.get("finished_at") or "")
        st = str(r.get("status") or "")
        err = redact_mounted_text(str(r.get("error") or "")).strip()
        summ = redact_mounted_text(str(r.get("summary") or "")).strip()
        line = f"- [{ts}] status={st}"
        if summ:
            line += f" | summary: {summ[:240]}"
        if err:
            line += f" | error: {err[:360]}"
        run_lines.append(line)

    recent_items = list(detail.get("recent_items") or [])
    err_items = [it for it in recent_items if str(it.get("level") or "").lower() in ("error", "fatal", "warn")]
    selected_items = (err_items or recent_items)[:8]
    item_lines: list[str] = []
    for it in selected_items:
        ts = str(it.get("timestamp") or "")
        lvl = str(it.get("level") or "info")
        ttl = redact_mounted_text(str(it.get("title") or it.get("id") or "item")).strip()
        summ = redact_mounted_text(str(it.get("summary") or "")).strip()
        line = f"- [{lvl.upper()} {ts}] {ttl}"
        if summ:
            line += f": {summ[:240]}"
        item_lines.append(line)

    repos_set = set(available_repos or [])
    chosen_repo = str(repo or "").strip()
    if not chosen_repo:
        if source == "builtin":
            if "D-fleet" in repos_set:
                chosen_repo = "D-fleet"
            elif "herdr-fleet" in repos_set:
                chosen_repo = "herdr-fleet"
            else:
                chosen_repo = "CROSS"
        else:
            chosen_repo = "CROSS"

    raw_prio = str(priority if priority is not None else 1).strip().upper()
    if raw_prio.startswith("P") and raw_prio[1:].isdigit():
        raw_prio = raw_prio[1:]
    try:
        eff_priority = max(0, min(3, int(raw_prio)))
    except ValueError:
        eff_priority = 1
    title = f"修复挂载 Agent 异常：{name} ({aid})"
    sections: list[str] = [
        f"针对当前异常的挂载 Agent `{aid}`（{name}）执行根因排查与闭环修复：",
        "",
        "## 1. 挂载 Agent 基础信息",
        f"- Agent ID: `{aid}`",
        f"- 名称: {name}",
        f"- 类型 (kind): `{kind}` | 来源 (source): `{source}` | 启用: `{bool(agent.get('enabled', True))}`",
        f"- 当前状态: `{status}`（raw_status=`{agent.get('raw_status')}`，ttl_expired=`{bool(agent.get('ttl_expired'))}`）",
    ]
    if agent.get("interval_sec"):
        sections.append(f"- 轮询周期: {agent.get('interval_sec')}s | 最近执行: {agent.get('last_run_at') or '无'}")
    if agent.get("last_heartbeat_at"):
        sections.append(f"- 最近心跳: {agent.get('last_heartbeat_at')} | TTL: {agent.get('heartbeat_ttl_sec')}s")

    sections.extend([
        "",
        "## 2. 当前报错与提示",
        f"- 最新报错 (`last_error`): {last_error or '（无显式 last_error）'}",
        f"- 状态摘要 (`summary_text`): {summary_text or '（无）'}",
    ])
    if action_hint:
        sections.append(f"- 操作提示 (`action_hint`): {action_hint}")

    if config_block:
        sections.extend([
            "",
            "## 3. 当前脱敏配置（内置调度器）",
            "```json",
            config_block,
            "```",
        ])

    if run_lines:
        sections.extend([
            "",
            "## 4. 最近执行记录（失败优先）",
            *run_lines,
        ])

    if item_lines:
        sections.extend([
            "",
            "## 5. 最近活动流 / 告警事件",
            *item_lines,
        ])

    if user_note:
        sections.extend([
            "",
            "## 6. 用户补充说明",
            user_note,
        ])

    if source == "builtin":
        verify_steps = (
            f"1. 定位报错根因（缺失必填配置、外部 CLI/API 认证过期、或内置轮询代码逻辑/解析缺陷）；\n"
            f"2. 若为配置缺失或配置错误，先检查现有环境/上下文与 `herdr-fleet poller detail {aid}` 补齐或修复配置；若需用户提供无法自动推断的外部 ID/凭据或交互授权，一次性明确列出后报 `blocked` 等待用户输入；\n"
            f"3. 若为代码缺陷，完成最小精准修复并补充单元测试回归验证；\n"
            f"4. 修复后运行 `herdr-fleet poller run {aid}`（必要时先 `--dry-run`），确认该挂载 Agent 状态恢复正常（不再为 `error`/`auth_required`/`degraded`）并汇报验证结果。"
        )
    else:
        verify_steps = (
            f"1. 排查外部挂载 Agent `{aid}`（kind=`{kind}`）对应的本地进程、配置、日志、认证状态或心跳上报逻辑；\n"
            f"2. 修复代码/配置/守护进程异常，恢复正常心跳与 `POST /api/mounted-agent/heartbeat` 或 `report` 上报；若确实需要用户提供外部凭据或交互授权，一次性明确列出后报 `blocked`；\n"
            f"3. 验证 `herdr-fleet mounted detail {aid}` 显示状态已恢复健康（非 `error`/`auth_required`/`degraded`/`offline`），并汇报根因与修复证据。"
        )

    sections.extend([
        "",
        "## 验收与修复要求",
        verify_steps,
    ])

    return {
        "agent_id": aid,
        "agent": agent,
        "title": title,
        "description": "\n".join(sections),
        "repo": chosen_repo,
        "priority": eff_priority,
    }


_REPAIR_TITLE_AGENT_RE = re.compile(
    r"^修复挂载\s*Agent\s*异常[:：].*\(([a-z0-9][a-z0-9._-]{0,79})\)\s*$",
    re.IGNORECASE,
)
_REPAIR_DESC_AGENT_RE = re.compile(
    r"针对当前异常的挂载\s*Agent\s*`([a-z0-9][a-z0-9._-]{0,79})`",
    re.IGNORECASE,
)
_REPAIR_EVENT_AGENT_RE = re.compile(
    r"已为异常挂载\s*Agent\s+([a-z0-9][a-z0-9._-]{0,79})\s+派发\s*AI\s*修复任务",
    re.IGNORECASE,
)
_ACTIVE_REPAIR_STATUSES = frozenset({"pending", "queued", "ready", "planning", "running", "verifying"})
_BAD_REPAIR_DISPLAY_STATUSES = frozenset(
    {
        "blocked",
        "failed",
        "paused",
        "cancelled",
        "done",
        "archived",
        "archiving",
        "deleting",
        "planning_need_input",
        "followup_blocked",
        "merge_push_blocked",
    }
)


def _task_numeric_sort_key(task: dict[str, Any]) -> tuple[int, str]:
    tid = str(task.get("id") or "")
    m = re.match(r"^[Tt](\d+)$", tid)
    num = int(m.group(1)) if m else 0
    return (num, str(task.get("created_at") or ""))


def _classify_repair_task(task: dict[str, Any]) -> tuple[bool, str]:
    """Return (is_repairing, state_slug) for a Fleet task repairing a mounted agent."""
    status = str(task.get("status") or "").strip().lower()
    display_status = str(task.get("display_status") or status).strip().lower()
    counts = task.get("counts") if isinstance(task.get("counts"), dict) else {}
    blocked_cnt = int(counts.get("blocked") or 0) + int(task.get("blocked_agents") or 0)
    failed_cnt = int(counts.get("failed") or 0)
    has_planner_alert = bool(task.get("planner_alert"))

    if (
        status in _ACTIVE_REPAIR_STATUSES
        and display_status not in _BAD_REPAIR_DISPLAY_STATUSES
        and blocked_cnt == 0
        and failed_cnt == 0
        and not has_planner_alert
    ):
        return True, "repairing"
    if status in ("blocked", "failed") or blocked_cnt > 0 or failed_cnt > 0 or has_planner_alert or display_status in (
        "blocked",
        "failed",
        "planning_need_input",
        "followup_blocked",
        "merge_push_blocked",
    ):
        return False, "failed_or_blocked"
    if status in ("done", "archived", "archiving"):
        return False, "finished"
    return False, status or "inactive"


def find_mounted_repair_tasks(
    tasks: list[dict[str, Any]],
    *,
    events: list[dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Map mounted agent_id -> latest AI repair task info (with `is_repairing` suppression flag)."""
    task_by_id: dict[str, dict[str, Any]] = {}
    candidates: dict[str, list[dict[str, Any]]] = {}

    for t in tasks or []:
        if not isinstance(t, dict):
            continue
        tid = str(t.get("id") or "").strip()
        if not tid:
            continue
        task_by_id[tid] = t
        title = str(t.get("title") or "").strip()
        desc = str(t.get("description") or "")
        m = _REPAIR_TITLE_AGENT_RE.match(title) or _REPAIR_DESC_AGENT_RE.search(desc)
        if m:
            aid = m.group(1).strip().lower()
            candidates.setdefault(aid, []).append(t)

    for ev in events or []:
        if not isinstance(ev, dict) or ev.get("kind") != "mounted_repair_dispatched":
            continue
        tid = str(ev.get("task_id") or "").strip()
        if not tid or tid not in task_by_id:
            continue
        m = _REPAIR_EVENT_AGENT_RE.search(str(ev.get("message") or ""))
        if not m:
            continue
        aid = m.group(1).strip().lower()
        t = task_by_id[tid]
        bucket = candidates.setdefault(aid, [])
        if all(str(existing.get("id") or "") != tid for existing in bucket):
            bucket.append(t)

    result: dict[str, dict[str, Any]] = {}
    for aid, t_list in candidates.items():
        # Sort newest first; prefer an actively repairing task if one exists.
        ranked = sorted(
            t_list,
            key=lambda x: (1 if _classify_repair_task(x)[0] else 0, *_task_numeric_sort_key(x)),
            reverse=True,
        )
        chosen = ranked[0]
        is_repairing, repair_state = _classify_repair_task(chosen)
        result[aid] = {
            "agent_id": aid,
            "task_id": str(chosen.get("id") or ""),
            "title": str(chosen.get("title") or ""),
            "status": str(chosen.get("status") or ""),
            "display_status": str(chosen.get("display_status") or chosen.get("status") or ""),
            "is_repairing": is_repairing,
            "repair_state": repair_state,
            "created_at": str(chosen.get("created_at") or ""),
            "updated_at": str(chosen.get("updated_at") or ""),
        }
    return result


def _agent_sort_key(agent: dict[str, Any]) -> tuple[int, int, str, str]:
    is_active = bool(agent.get("is_active"))
    status = str(agent.get("status") or "").strip().lower()
    if status in ("auth_required", "error", "degraded"):
        priority = 0
    elif status in ("active", "polling"):
        priority = 1
    else:
        priority = 2
    return (
        0 if is_active else 1,
        priority,
        str(agent.get("name") or "").lower(),
        str(agent.get("agent_id") or ""),
    )


def build_mounted_agents_payload(
    db: FleetDB,
    *,
    now_dt: datetime | None = None,
    preview_items_limit: int = 5,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Merge external mounted_agents and adapter-projected builtin pollers into the frozen contract."""
    _safe_ensure_builtin_pollers_registered()
    now = _coerce_utc(now_dt)
    eff_limit = max(0, int(preview_items_limit))

    agents: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    # 1. Builtin pollers projected through display adapters
    raw_pollers = db.list_pollers()
    counts_by_poller = db.get_poller_finding_counts()
    for p in raw_pollers:
        pid = str(p.get("id") or "")
        if not pid or pid in seen_ids:
            continue
        findings = db.list_poller_findings(pid, limit=max(eff_limit, 10))
        agent_dict, _ = _project_builtin_poller(
            p,
            counts_by_poller.get(pid) or {},
            findings,
            now_dt=now,
            preview_items_limit=eff_limit,
        )
        agents.append(agent_dict)
        seen_ids.add(pid)

    # 2. External mounted agents
    raw_external = db.list_mounted_agents()
    for ext in raw_external:
        aid = str(ext.get("agent_id") or "")
        if not aid or aid in seen_ids:
            continue
        items = db.list_mounted_agent_items(aid, limit=max(eff_limit, 1)) if eff_limit > 0 else []
        agents.append(
            _project_external_agent(
                ext,
                items,
                now_dt=now,
                preview_items_limit=eff_limit,
            )
        )
        seen_ids.add(aid)

    agents.sort(key=_agent_sort_key)

    by_kind: dict[str, int] = {}
    by_status: dict[str, int] = {}
    summary: dict[str, Any] = {
        "total": len(agents),
        "active": 0,
        "working": 0,
        "idle": 0,
        "blocked": 0,
        "offline": 0,
        "paused": 0,
        "alerts": 0,
        "auth_required": 0,
        "error": 0,
        "degraded": 0,
        "external": 0,
        "builtin": 0,
        "by_kind": by_kind,
        "by_status": by_status,
    }

    for a in agents:
        st = str(a["status"])
        kind = str(a["kind"])
        src = str(a["source"])
        by_kind[kind] = by_kind.get(kind, 0) + 1
        by_status[st] = by_status.get(st, 0) + 1
        if src == "builtin":
            summary["builtin"] += 1
        else:
            summary["external"] += 1

        if a["is_active"]:
            summary["active"] += 1
            bucket = mounted_status_to_fleet_bucket(st)
            if bucket == "working":
                summary["working"] += 1
            elif bucket == "idle":
                summary["idle"] += 1
            elif bucket == "blocked":
                summary["blocked"] += 1
            if st in ("auth_required", "error", "degraded"):
                summary["alerts"] += 1
        if st in ("offline", "paused", "auth_required", "error", "degraded"):
            summary[st] += 1

    return agents, summary


def build_mounted_agent_detail_payload(
    db: FleetDB,
    agent_id: str,
    *,
    now_dt: datetime | None = None,
    items_limit: int = MAX_ITEMS_RETENTION,
    runs_limit: int = 30,
) -> dict[str, Any] | None:
    """Return detailed MountedAgent view (agent + full recent_items + optional builtin poller runs)."""
    _safe_ensure_builtin_pollers_registered()
    aid = normalize_mounted_agent_id(agent_id)
    now = _coerce_utc(now_dt)
    eff_items_limit = max(1, int(items_limit or MAX_ITEMS_RETENTION))
    eff_runs_limit = max(1, int(runs_limit or 30))

    ext = db.get_mounted_agent(aid)
    if ext is not None:
        raw_items = db.list_mounted_agent_items(aid, limit=eff_items_limit)
        agent_dict = _project_external_agent(
            ext,
            raw_items,
            now_dt=now,
            preview_items_limit=eff_items_limit,
        )
        return {
            "ok": True,
            "agent": agent_dict,
            "recent_items": list(agent_dict["display"]["recent_items"]),
            "runs": [],
        }

    poller = db.get_poller(aid)
    if poller is not None:
        counts = db.get_poller_finding_counts().get(aid) or {}
        findings = db.list_poller_findings(aid, limit=eff_items_limit)
        agent_dict, all_items = _project_builtin_poller(
            poller,
            counts,
            findings,
            now_dt=now,
            preview_items_limit=eff_items_limit,
        )
        runs_raw = db.list_poller_runs(aid, limit=eff_runs_limit)
        runs_projected = [
            {
                **run,
                "summary": redact_mounted_text(str(run.get("summary") or "")),
                "error": redact_mounted_text(str(run.get("error") or "")),
                "details": redact_mounted_data(
                    run.get("details") if isinstance(run.get("details"), dict) else {}
                ),
            }
            for run in runs_raw
        ]
        return {
            "ok": True,
            "agent": agent_dict,
            "recent_items": all_items[:eff_items_limit],
            "runs": runs_projected,
        }

    return None


def project_active_mounted_for_fleet(
    db: FleetDB,
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """Project active mounted agents for orchestrator.py cluster counts (strictly auth_pool == '')."""
    agents, summary = build_mounted_agents_payload(
        db,
        now_dt=now_dt,
        preview_items_limit=3,
    )

    entries: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []
    working = 0
    idle = 0
    blocked = 0

    for a in agents:
        if not a.get("is_active"):
            continue
        status = str(a.get("status") or "online")
        bucket = mounted_status_to_fleet_bucket(status)
        if bucket is None:
            continue

        if bucket == "working":
            working += 1
        elif bucket == "idle":
            idle += 1
        elif bucket == "blocked":
            blocked += 1

        display = a.get("display") if isinstance(a.get("display"), dict) else {}
        last_error = str(a.get("last_error") or "")
        action_hint = str(display.get("action_hint") or "")
        alert_reason = ""
        if bucket == "blocked":
            alert_reason = last_error or action_hint or (
                "Authentication required" if status == "auth_required" else f"Mounted agent {status}"
            )

        entry = {
            "agent_id": a["agent_id"],
            "id": a["agent_id"],
            "name": a["name"],
            "kind": a["kind"],
            "category": a["category"],
            "source": a["source"],
            "role": "mounted",
            "agent_kind": "mounted",
            "mounted_kind": a["kind"],
            "mounted_source": a["source"],
            "model": a["kind"][:16],
            "profile": a["kind"],
            "auth_pool": "",  # Explicit invariant: mounted agents NEVER enter LLM credential pools.
            "pane_id": "",
            "workspace_id": "",
            "workspace_label": a["category"] or a["source"] or "mounted",
            "herdr_status": bucket,
            "display_status": bucket,
            "mounted_status": status,
            "raw_status": a["raw_status"],
            "fleet_bucket": bucket,
            "stalled": bucket == "blocked",
            "alert_reason": alert_reason,
            "summary": str(display.get("summary_text") or ""),
            "action_hint": action_hint,
            "task_id": "",
            "subtask_id": a["agent_id"],
            "subtask_status": status,
            "branch": "",
            "started_at": a["last_heartbeat_at"] or a["last_run_at"] or a["created_at"],
            "last_heartbeat_at": a["last_heartbeat_at"],
            "ttl_remaining_sec": a["ttl_remaining_sec"],
            "cwd": "",
            "enabled": bool(a["enabled"]),
            "is_active": True,
            "metrics": list(display.get("metrics") or [])[:4],
            "badges": list(display.get("badges") or [])[:4],
        }
        entries.append(entry)

        if bucket == "blocked":
            alerts.append(
                {
                    "agent_id": a["agent_id"],
                    "name": a["name"],
                    "kind": a["kind"],
                    "source": a["source"],
                    "status": status,
                    "reason": alert_reason,
                    "action_hint": action_hint,
                }
            )

    return {
        "summary": summary,
        "active_count": len(entries),
        "working": working,
        "idle": idle,
        "blocked": blocked,
        "alerts": alerts,
        "agents": entries,
    }
