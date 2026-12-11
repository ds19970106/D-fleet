"""Built-in polling Agent registry, presets, and shared API/CLI state projections."""

from __future__ import annotations

import copy
import importlib
import threading
from typing import Any

from .db import (
    FleetDB,
    POLLER_INTERVAL_MAX_SEC,
    POLLER_INTERVAL_MIN_SEC,
    VALID_POLLER_KINDS,
    normalize_poller_id,
)
from .mounted_agents import get_mounted_display_adapter, register_mounted_display_adapter
from .pollers import build_pollers_state_payload, redact_sensitive_data, redact_sensitive_text

CUSTOM_CMD_HEALTHCHECK_ID = "service-health-poller"
EXTERNAL_OBSERVER_ID = "external-webhook-observer"

CUSTOM_CMD_KIND = "custom_cmd"
EXTERNAL_OBSERVER_KIND = "external_observer"

GAME_SERVER_SYNC_MONITOR_ID = "game-server-sync-monitor"
FEISHU_BUGLIST_WATCHER_ID = "feishu-buglist-watcher"

GAME_SERVER_SYNC_MONITOR_KIND = "game_server_sync_monitor"
FEISHU_BUGLIST_WATCHER_KIND = "feishu_buglist_watcher"

_BUILTIN_HANDLERS = (
    (".poller_sync_monitor", GAME_SERVER_SYNC_MONITOR_KIND, "build_sync_monitor_display"),
    (".poller_buglist", FEISHU_BUGLIST_WATCHER_KIND, "build_buglist_watcher_display"),
)

_REGISTRY_LOCK = threading.Lock()
_BUILTIN_REGISTERED = False

_SENSITIVE_KEY_FRAGMENTS = (
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "private_key",
    "access_key",
    "authorization",
    "cookie",
)


def ensure_builtin_pollers_registered(*, force: bool = False) -> bool:
    """Import any configured built-in poller handlers and idempotently restore their display adapters."""
    global _BUILTIN_REGISTERED
    with _REGISTRY_LOCK:
        if _BUILTIN_REGISTERED and not force:
            return False
        for module_name, kind, adapter_fn_name in _BUILTIN_HANDLERS:
            module = importlib.import_module(module_name, package=__package__)
            if force or get_mounted_display_adapter(kind) is None:
                adapter_fn = getattr(module, adapter_fn_name)
                register_mounted_display_adapter(kind, adapter_fn)
        _BUILTIN_REGISTERED = True
        return True


def get_poller_presets() -> list[dict[str, Any]]:
    """Return generic, ready-to-save poller presets shared by the web UI and CLI."""
    presets = [
        {
            "id": CUSTOM_CMD_HEALTHCHECK_ID,
            "name": "自定义命令巡检",
            "kind": CUSTOM_CMD_KIND,
            "description": "定时执行本地脚本（返回 JSON），按指纹聚合告警并上报看板",
            "interval_sec": 60,
            "enabled": True,
            "config": {
                "argv": ["python3", "-c", "import json; print(json.dumps({'status': 'ok', 'summary': 'healthy'}))"],
                "timeout_sec": 30,
            },
        },
        {
            "id": EXTERNAL_OBSERVER_ID,
            "name": "外部心跳观察器",
            "kind": EXTERNAL_OBSERVER_KIND,
            "description": "接收外部守护进程或 Webhook 推送的定时心跳与事件摘要",
            "interval_sec": 60,
            "enabled": True,
            "config": {
                "stale_after_sec": 180,
            },
        },
    ]
    return copy.deepcopy(presets)


def build_sync_bug_monitor_pair(
    *,
    env: str = "test",
    base_token: str = "",
    table_id: str = "",
    view_id: str = "",
    owner: str = "",
    mode: str = "native",
    interval: int = 60,
) -> list[dict[str, Any]]:
    """Build the paired game-server sync monitor + Feishu Bug List watcher presets."""
    clean_env = str(env or "test").strip() or "test"
    clean_mode = str(mode or "native").strip().lower()
    if clean_mode not in ("native", "cooperate"):
        raise ValueError(f"mode must be 'native' or 'cooperate', got {mode!r}")
    eff_interval = validate_poller_interval(interval)

    shared_lark: dict[str, Any] = {}
    if str(base_token or "").strip():
        shared_lark["buglist_base_token"] = str(base_token).strip()
    if str(table_id or "").strip():
        shared_lark["buglist_table_id"] = str(table_id).strip()
    if str(view_id or "").strip():
        shared_lark["buglist_view_id"] = str(view_id).strip()

    game_config = {
        "hmh_env": clean_env,
        "source": "realm_errors",
        "only_sync_bugs": True,
        **shared_lark,
    }
    buglist_config = {
        "mode": clean_mode,
        "only_sync_bugs": True,
        "fleet_repo": "CROSS",
        "fleet_priority": "P1",
        **shared_lark,
    }
    if str(owner or "").strip():
        buglist_config["owner_open_id"] = str(owner).strip()

    return [
        {
            "id": GAME_SERVER_SYNC_MONITOR_ID,
            "name": "游戏服同步 Bug 监控",
            "kind": GAME_SERVER_SYNC_MONITOR_KIND,
            "description": f"轮询 hmh({clean_env}) 游戏服同步报错并在飞书 Bug List 建单",
            "interval_sec": eff_interval,
            "enabled": True,
            "config": game_config,
        },
        {
            "id": FEISHU_BUGLIST_WATCHER_ID,
            "name": "飞书 Bug List 轮询",
            "kind": FEISHU_BUGLIST_WATCHER_KIND,
            "description": (
                "认领同步类 Bug 并自动派发 Fleet 修复（native）"
                if clean_mode == "native"
                else "只读镜像外部 Feishu Agent 的 Bug List 处理状态（cooperate）"
            ),
            "interval_sec": eff_interval,
            "enabled": True,
            "config": buglist_config,
        },
    ]


def init_sync_bug_monitor_pair(
    db: FleetDB,
    *,
    env: str = "test",
    base_token: str = "",
    table_id: str = "",
    view_id: str = "",
    owner: str = "",
    mode: str = "native",
    interval: int = 60,
) -> list[dict[str, Any]]:
    """Idempotently create or update the paired sync-bug monitoring pollers."""
    saved: list[dict[str, Any]] = []
    for preset in build_sync_bug_monitor_pair(
        env=env,
        base_token=base_token,
        table_id=table_id,
        view_id=view_id,
        owner=owner,
        mode=mode,
        interval=interval,
    ):
        saved.append(
            db.upsert_poller(
                preset["id"],
                name=preset["name"],
                kind=preset["kind"],
                description=preset["description"],
                enabled=preset["enabled"],
                interval_sec=preset["interval_sec"],
                config=preset["config"],
            )
        )
    return saved


def validate_poller_interval(raw: Any, *, default: int = 60) -> int:
    """Strictly validate interval_sec; never silently clamp out-of-range user input."""
    if raw is None or raw == "":
        raw = default
    if isinstance(raw, bool):
        raise ValueError(f"interval_sec must be an integer, got {raw!r}")
    try:
        val = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"interval_sec must be an integer, got {raw!r}") from exc
    if val < POLLER_INTERVAL_MIN_SEC or val > POLLER_INTERVAL_MAX_SEC:
        raise ValueError(
            f"interval_sec must be between {POLLER_INTERVAL_MIN_SEC} and "
            f"{POLLER_INTERVAL_MAX_SEC} seconds, got {val}"
        )
    return val


def parse_poller_save_payload(body: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a /api/poller/save (or CLI add) payload."""
    if not isinstance(body, dict):
        raise ValueError("request body must be a JSON object")
    pid = normalize_poller_id(str(body.get("id") or ""))
    kind = str(body.get("kind") or "").strip()
    if not kind:
        raise ValueError("kind is required")
    if kind not in VALID_POLLER_KINDS:
        raise ValueError(f"Invalid poller kind {kind!r}. Expected one of {VALID_POLLER_KINDS}")
    raw_config = body.get("config", {})
    if raw_config is None:
        raw_config = {}
    if not isinstance(raw_config, dict):
        raise ValueError("config must be a JSON object")
    enabled_raw = body.get("enabled", True)
    if not isinstance(enabled_raw, bool):
        raise ValueError("enabled must be a boolean")
    return {
        "id": pid,
        "name": str(body.get("name") or "").strip() or pid,
        "kind": kind,
        "description": str(body.get("description") or ""),
        "interval_sec": validate_poller_interval(body.get("interval_sec"), default=60),
        "enabled": enabled_raw,
        "config": dict(raw_config),
    }


def _restore_redacted_config(incoming: Any, existing: Any) -> Any:
    """Preserve previously persisted secret/redacted values when UI edit submits '[REDACTED]'."""
    if incoming == "[REDACTED]" and isinstance(existing, str) and existing:
        return existing
    if isinstance(incoming, dict) and isinstance(existing, dict):
        merged: dict[str, Any] = {}
        for key, value in incoming.items():
            if key in existing:
                merged[key] = _restore_redacted_config(value, existing[key])
            else:
                merged[key] = value
        return merged
    return incoming


def upsert_poller_from_payload(db: FleetDB, body: dict[str, Any]) -> dict[str, Any]:
    """Save (create/update) a poller from an API/CLI payload and return its contract projection."""
    fields = parse_poller_save_payload(body)
    existing = db.get_poller(fields["id"])
    config = fields["config"]
    if existing is not None and isinstance(existing.get("config"), dict):
        config = _restore_redacted_config(config, existing["config"])
    db.upsert_poller(
        fields["id"],
        name=fields["name"],
        kind=fields["kind"],
        description=fields["description"],
        enabled=fields["enabled"],
        interval_sec=fields["interval_sec"],
        config=config,
    )
    return get_poller_contract(db, fields["id"])  # type: ignore[return-value]


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return default


def _redact_nested(value: Any) -> Any:
    """Recursively redact secret-looking keys and embedded credential strings in API payloads."""
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            key_lower = str(key).strip().lower()
            if (
                isinstance(item, str)
                and item.strip()
                and any(fragment in key_lower for fragment in _SENSITIVE_KEY_FRAGMENTS)
            ):
                out[str(key)] = "[REDACTED]"
            else:
                out[str(key)] = _redact_nested(item)
        return out
    if isinstance(value, list):
        return [_redact_nested(item) for item in value]
    if isinstance(value, str):
        return redact_sensitive_text(value)
    return value


def _redact_mapping(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return redact_sensitive_data(_redact_nested(dict(value)))


def _finding_contract(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": item.get("id"),
        "fingerprint": str(item.get("fingerprint") or ""),
        "error_code": redact_sensitive_text(str(item.get("error_code") or "")),
        "game_id": redact_sensitive_text(str(item.get("game_id") or "")),
        "replica_id": redact_sensitive_text(str(item.get("replica_id") or "")),
        "title": redact_sensitive_text(str(item.get("title") or "")),
        "bug_record_id": str(item.get("bug_record_id") or ""),
        "bug_status": str(item.get("bug_status") or ""),
        "fleet_task_id": str(item.get("fleet_task_id") or ""),
        "state": str(item.get("state") or "detected"),
        "occurrence_count": _safe_int(item.get("occurrence_count"), 1) or 1,
        "last_seen_at": item.get("last_seen_at") or "",
    }


def _counts_contract(raw_counts: dict[str, Any] | None) -> dict[str, int]:
    counts = raw_counts if isinstance(raw_counts, dict) else {}
    return {
        "total_findings": _safe_int(counts.get("total_findings")),
        "bug_created": _safe_int(counts.get("bugs_created", counts.get("bug_created"))),
        "fixing": _safe_int(counts.get("fixing")),
        "fixed": _safe_int(counts.get("fixed")),
    }


def project_poller(
    poller: dict[str, Any],
    *,
    raw_counts: dict[str, Any] | None = None,
    recent_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Project one stored poller (plus counts/findings) into the s9-shared contract shape."""
    if recent_rows is None:
        recent_rows = poller.get("recent_findings_preview") or poller.get("recent_findings") or []
    return {
        "id": str(poller.get("id") or ""),
        "name": str(poller.get("name") or ""),
        "kind": str(poller.get("kind") or ""),
        "description": str(poller.get("description") or ""),
        "enabled": bool(poller.get("enabled", True)),
        "status": str(poller.get("status") or "idle"),
        "interval_sec": _safe_int(poller.get("interval_sec"), 60) or 60,
        "config": _redact_mapping(poller.get("config")),
        "cursor": _redact_mapping(poller.get("cursor")),
        "last_run_at": poller.get("last_run_at"),
        "next_run_at": poller.get("next_run_at"),
        "last_duration_ms": _safe_int(poller.get("last_duration_ms")),
        "run_count": _safe_int(poller.get("run_count")),
        "hit_count": _safe_int(poller.get("hit_count")),
        "error_count": _safe_int(poller.get("error_count")),
        "last_summary": redact_sensitive_text(str(poller.get("last_summary") or "")),
        "last_error": redact_sensitive_text(str(poller.get("last_error") or "")),
        "created_at": poller.get("created_at") or "",
        "updated_at": poller.get("updated_at") or "",
        "counts": _counts_contract(raw_counts),
        "recent_findings": [_finding_contract(f) for f in recent_rows[:5]],
    }


def project_poller_summary(raw_summary: dict[str, Any]) -> dict[str, int]:
    summary = raw_summary if isinstance(raw_summary, dict) else {}
    return {
        "total": _safe_int(summary.get("total")),
        "enabled": _safe_int(summary.get("enabled")),
        "polling": _safe_int(summary.get("polling")),
        "ok": _safe_int(summary.get("ok")),
        "error": _safe_int(summary.get("error")),
        "auth_required": _safe_int(summary.get("auth_required")),
        "paused": _safe_int(summary.get("paused")),
        "total_findings": _safe_int(summary.get("total_findings")),
        "bugs_created": _safe_int(summary.get("bugs_created")),
        "fleet_dispatched": _safe_int(summary.get("fleet_dispatched")),
        "fixed": _safe_int(summary.get("fixed")),
    }


def build_pollers_api_payload(
    db: FleetDB,
    *,
    preview_limit: int = 5,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Build the contract-shaped (pollers, poller_summary) pair from persisted state."""
    raw_pollers, raw_summary = build_pollers_state_payload(db, preview_limit=preview_limit)
    pollers = [
        project_poller(item, raw_counts=item.get("counts"), recent_rows=item.get("recent_findings_preview"))
        for item in raw_pollers
    ]
    return pollers, project_poller_summary(raw_summary)


def get_poller_contract(db: FleetDB, poller_id: str) -> dict[str, Any] | None:
    """Return one poller in contract shape (with counts + recent findings) or None."""
    pid = normalize_poller_id(poller_id)
    poller = db.get_poller(pid)
    if poller is None:
        return None
    counts = db.get_poller_finding_counts().get(pid) or {}
    recent = db.list_poller_findings(pid, limit=5)
    return project_poller(poller, raw_counts=counts, recent_rows=recent)


def build_poller_detail_payload(
    db: FleetDB,
    poller_id: str,
    *,
    runs_limit: int = 30,
    findings_limit: int = 50,
) -> dict[str, Any] | None:
    """Build the full /api/poller/detail payload, including complete finding anchors."""
    pid = normalize_poller_id(poller_id)
    poller = db.get_poller(pid)
    if poller is None:
        return None
    counts = db.get_poller_finding_counts().get(pid) or {}
    recent = db.list_poller_findings(pid, limit=5)
    runs = db.list_poller_runs(pid, limit=max(1, int(runs_limit)))
    findings_raw = db.list_poller_findings(pid, limit=max(1, int(findings_limit)))
    findings = [
        {
            **f,
            "id": int(f.get("id") or 0),
            "occurrence_count": _safe_int(f.get("occurrence_count"), 1) or 1,
            "anchor": _redact_mapping(f.get("anchor")),
            "title": redact_sensitive_text(str(f.get("title") or "")),
            "summary": redact_sensitive_text(str(f.get("summary") or "")),
        }
        for f in findings_raw
    ]
    runs_projected = [
        {
            **run,
            "summary": redact_sensitive_text(str(run.get("summary") or "")),
            "error": redact_sensitive_text(str(run.get("error") or "")),
            "details": _redact_mapping(run.get("details")),
        }
        for run in runs
    ]
    return {
        "ok": True,
        "poller": project_poller(poller, raw_counts=counts, recent_rows=recent),
        "runs": runs_projected,
        "findings": findings,
    }
