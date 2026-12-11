"""Feishu Bug List watcher poller: claim sync bugs, dispatch Fleet fixes, and close the loop.

Two operating modes are supported:

* ``native`` — Fleet owns the full loop: scan unassigned sync bugs from the Feishu
  Bug List, verify ownership, claim the owner, submit an idempotent Fleet task,
  flip the bug to ``修复中`` and later append the fix summary and flip it to ``已修复``.
* ``cooperate`` — a local ``feishu-local-agent`` already owns the Bug List writes.
  Fleet must stay read-only and merely mirror that agent's SQLite state into
  poller findings so both processes never race on the same records.
"""

from __future__ import annotations

from datetime import datetime, timezone
import glob
import json
import re
import sqlite3
import subprocess
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from .config import FleetConfig
from .db import FleetDB
from .mounted_agents import MAX_ITEMS_PER_REPORT, register_mounted_display_adapter
from .pollers import (
    PollerFindingDraft,
    PollerTickResult,
    redact_sensitive_text,
    register_poller_handler,
)

POLLER_KIND = "feishu_buglist_watcher"

MODE_NATIVE = "native"
MODE_COOPERATE = "cooperate"

DEFAULT_SYNC_KEYWORDS = (
    "NET-",
    "[sync-bug-fp:",
    "联机",
    "同步",
    "realm",
    "daytona",
    "ange_dedicated",
    "MOUNT-",
    "FATAL-",
)
DEFAULT_FEISHU_AGENT_DB_GLOB = str(Path.home() / "feishu-local-agent" / "bugs-*.sqlite3")

BUG_FIELD_DESCRIPTION = "描述"
BUG_FIELD_COMMENT = "注释"
BUG_FIELD_OWNER = "负责人"
BUG_FIELD_STATUS = "状态"
BUG_LIST_FIELDS = (BUG_FIELD_DESCRIPTION, BUG_FIELD_COMMENT, BUG_FIELD_OWNER, BUG_FIELD_STATUS)

STATUS_OPEN = "待修复"
STATUS_FIXING = "修复中"
STATUS_FIXED = "已修复"

TERMINAL_FAILURE_TASK_STATUSES = ("failed", "blocked", "cancelled")
TERMINAL_FAILURE_SUBTASK_STATUSES = ("failed", "blocked", "cancelled")

SYNC_BUG_FP_RE = re.compile(r"\[sync-bug-fp:([^\]]+)\]", re.IGNORECASE)
FLEET_MARKER_TEMPLATE = "[Fleet {task_id}]"

RECORD_PAGE_LIMIT = 200
RECORD_MAX_PAGES = 20

_AUTH_ERROR_CODES = frozenset({99991661, 99991663, 99991668, 99991672, 10003, 10014, 91403})
_AUTH_ERROR_HINTS = (
    "unauthorized",
    "authentication",
    "invalid access token",
    "access token expired",
    "token expired",
    "token invalid",
    "permission denied",
    "forbidden",
    "no permission",
    "鉴权",
    "授权",
    "无权限",
    "权限不足",
    "token 失效",
)
_NO_CHANGES_MERGE_HINT = "has no repository branches with changes"


class LarkCliError(RuntimeError):
    def __init__(self, message: str, *, auth: bool = False) -> None:
        super().__init__(message)
        self.auth = auth


class _SubmitResultError(RuntimeError):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if not text:
        return default
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    return default


def _as_str_list(value: Any, default: list[str] | None = None) -> list[str]:
    if value is None:
        return list(default or [])
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return []
        if raw.startswith("["):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    return [str(x).strip() for x in parsed if str(x).strip()]
            except json.JSONDecodeError:
                pass
        return [raw]
    if isinstance(value, (list, tuple)):
        return [str(x).strip() for x in value if str(x).strip()]
    return [str(value).strip()] if str(value).strip() else []


def _effective_config(poller: dict[str, Any]) -> dict[str, Any]:
    raw = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    cfg = dict(raw)
    cfg["mode"] = str(cfg.get("mode") or MODE_NATIVE).strip().lower()
    cfg["lark_cli_bin"] = str(cfg.get("lark_cli_bin") or "lark-cli").strip() or "lark-cli"
    cfg["lark_as"] = str(cfg.get("lark_as") or "user").strip() or "user"
    for key in (
        "buglist_base_token",
        "buglist_url",
        "buglist_table_id",
        "buglist_view_id",
        "owner_open_id",
        "owner_git_email",
        "owner_github_handle",
        "fleet_repo",
        "fleet_priority",
        "fleet_target_branch",
        "feishu_agent_db_glob",
    ):
        cfg[key] = str(cfg.get(key) or "").strip()
    _apply_buglist_url(cfg)
    cfg["fleet_repo"] = cfg["fleet_repo"] or "CROSS"
    cfg["fleet_priority"] = cfg["fleet_priority"] or "P1"
    cfg["fleet_target_branch"] = cfg["fleet_target_branch"] or "main"
    cfg["feishu_agent_db_glob"] = cfg["feishu_agent_db_glob"] or DEFAULT_FEISHU_AGENT_DB_GLOB
    cfg["sync_keywords"] = _as_str_list(cfg.get("sync_keywords"), list(DEFAULT_SYNC_KEYWORDS))
    cfg["owner_repos"] = _as_str_list(cfg.get("owner_repos"), [])
    cfg["only_sync_bugs"] = _as_bool(cfg.get("only_sync_bugs"), True)
    cfg["auto_claim_unassigned"] = _as_bool(cfg.get("auto_claim_unassigned"), True)
    cfg["auto_claim_sync_bugs"] = _as_bool(cfg.get("auto_claim_sync_bugs"), True)
    cfg["auto_merge_push"] = _as_bool(cfg.get("auto_merge_push"), False)
    return cfg


def _looks_like_buglist_url(text: str) -> bool:
    lowered = str(text or "").strip().lower()
    if not lowered:
        return False
    if lowered.startswith(("http://", "https://")):
        return True
    return "/base/" in lowered or "/wiki/" in lowered


def _parse_buglist_url(url: str) -> dict[str, str]:
    """Extract base/wiki token plus table/view query params from a Feishu Bitable URL."""
    parsed = {"base_token": "", "wiki_node_token": "", "table_id": "", "view_id": ""}
    text = str(url or "").strip()
    if not text:
        return parsed
    if "://" not in text:
        text = "https://" + text
    try:
        split = urlsplit(text)
    except ValueError:
        return parsed
    if split.scheme.lower() not in ("http", "https") or not split.netloc:
        return parsed
    segments = [seg for seg in split.path.split("/") if seg]
    for idx, segment in enumerate(segments[:-1]):
        kind = segment.lower()
        token = segments[idx + 1]
        if kind == "base" and not parsed["base_token"]:
            parsed["base_token"] = token
        elif kind == "wiki" and not parsed["wiki_node_token"]:
            parsed["wiki_node_token"] = token
    query = parse_qs(split.query)
    parsed["table_id"] = str((query.get("table") or [""])[0]).strip()
    parsed["view_id"] = str((query.get("view") or [""])[0]).strip()
    return parsed


def _apply_buglist_url(cfg: dict[str, Any]) -> None:
    """Fill missing Bitable config from ``buglist_url`` (or a URL mis-filed as base token)."""
    raw_base = str(cfg.get("buglist_base_token") or "").strip()
    raw_url = str(cfg.get("buglist_url") or "").strip()
    url_text = raw_url or (raw_base if _looks_like_buglist_url(raw_base) else "")
    parsed = _parse_buglist_url(url_text)
    if raw_base and _looks_like_buglist_url(raw_base):
        cfg["buglist_base_token"] = parsed["base_token"]
    if parsed["base_token"] and not cfg.get("buglist_base_token"):
        cfg["buglist_base_token"] = parsed["base_token"]
    cfg["_wiki_node_token"] = parsed["wiki_node_token"]
    if parsed["table_id"] and not cfg.get("buglist_table_id"):
        cfg["buglist_table_id"] = parsed["table_id"]
    if parsed["view_id"] and not cfg.get("buglist_view_id"):
        cfg["buglist_view_id"] = parsed["view_id"]


def _cell_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (list, tuple)):
        parts: list[str] = []
        for item in value:
            if isinstance(item, dict):
                parts.append(
                    str(item.get("text") or item.get("name") or item.get("id") or "")
                )
            elif item is not None:
                parts.append(str(item))
        return "".join(parts)
    if isinstance(value, dict):
        return str(value.get("text") or value.get("name") or value.get("id") or "")
    return str(value)


def _cell_owner_ids(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        cleaned = value.strip()
        return [cleaned] if cleaned else []
    if isinstance(value, dict):
        oid = str(value.get("id") or value.get("open_id") or "").strip()
        return [oid] if oid else []
    if isinstance(value, (list, tuple)):
        ids: list[str] = []
        for item in value:
            if isinstance(item, dict):
                oid = str(item.get("id") or item.get("open_id") or "").strip()
                if oid:
                    ids.append(oid)
            elif item is not None and str(item).strip():
                ids.append(str(item).strip())
        return ids
    return []


def _record_id(item: dict[str, Any]) -> str:
    return str(
        item.get("record_id") or item.get("recordId") or item.get("id") or ""
    ).strip()


def _record_fields(item: dict[str, Any]) -> dict[str, Any]:
    fields = item.get("fields")
    if isinstance(fields, dict):
        return fields
    cells = item.get("cell_values")
    if isinstance(cells, dict):
        return cells
    return item


def _extract_data(payload: Any) -> Any:
    if not isinstance(payload, dict):
        return payload
    data = payload.get("data")
    if isinstance(data, (dict, list)):
        return data
    return payload


def _matrix_items(data: dict[str, Any]) -> list[dict[str, Any]] | None:
    rows = data.get("data")
    rids = (
        data.get("record_id_list")
        or data.get("record_ids")
        or data.get("recordIdList")
    )
    fields = data.get("fields") or data.get("field_names") or data.get("fieldNames")
    if not isinstance(rows, list) or not isinstance(rids, list):
        return None
    if len(rows) != len(rids):
        return None
    names: list[str] = []
    if isinstance(fields, list):
        for field in fields:
            if isinstance(field, dict):
                names.append(
                    str(field.get("field_name") or field.get("name") or field.get("id") or "")
                )
            else:
                names.append(str(field))
    items: list[dict[str, Any]] = []
    for rid, row in zip(rids, rows):
        clean_rid = str(rid or "").strip()
        if not clean_rid:
            continue
        if isinstance(row, dict):
            items.append({"record_id": clean_rid, "fields": row})
            continue
        if isinstance(row, (list, tuple)):
            mapped = {
                (names[idx] if idx < len(names) and names[idx] else f"col_{idx}"): row[idx]
                for idx in range(len(row))
            }
            items.append({"record_id": clean_rid, "fields": mapped})
    return items


def _extract_items(payload: Any) -> list[dict[str, Any]]:
    data = _extract_data(payload)
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        matrix = _matrix_items(data)
        if matrix is not None:
            return matrix
        for key in ("items", "records", "record_list"):
            items = data.get(key)
            if isinstance(items, list):
                return [x for x in items if isinstance(x, dict)]
        nested = data.get("data")
        if isinstance(nested, (dict, list)):
            return _extract_items(nested)
    return []


def _has_more(payload: Any) -> bool:
    data = _extract_data(payload)
    if isinstance(data, dict):
        if bool(data.get("has_more") or data.get("hasMore")):
            return True
        page_token = str(data.get("page_token") or data.get("pageToken") or "")
        return bool(page_token)
    return False


def _single_record(payload: Any, rid: str) -> dict[str, Any] | None:
    data = _extract_data(payload)
    if isinstance(data, dict):
        record = data.get("record")
        if isinstance(record, dict):
            return record
    items = _extract_items(payload)
    for item in items:
        if not rid or _record_id(item) == rid:
            return item
    if isinstance(data, dict) and _record_id(data) == rid and _record_id(data):
        return data
    return None


def _lark_failure_message(payload: Any, fallback: str) -> str:
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict):
            code = err.get("code")
            message = str(err.get("message") or "").strip()
            subtype = str(err.get("subtype") or "").strip()
            detail = " / ".join(x for x in (str(code) if code is not None else "", subtype, message) if x)
            if detail:
                return detail
        message = str(payload.get("message") or "").strip()
        if message:
            return message
    return fallback


def _is_auth_failure(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    err = payload.get("error") if isinstance(payload.get("error"), dict) else {}
    raw_code = err.get("code", payload.get("code"))
    try:
        if int(raw_code) in _AUTH_ERROR_CODES:
            return True
    except (TypeError, ValueError):
        pass
    err_type = str(err.get("type") or payload.get("type") or "").strip().lower()
    if err_type in ("auth", "authentication", "permission", "unauthorized"):
        return True
    haystack = " ".join(
        str(x).lower()
        for x in (err.get("message"), err.get("subtype"), payload.get("message"), payload.get("error"))
        if x
    )
    return any(hint in haystack for hint in _AUTH_ERROR_HINTS)


def _default_cmd_runner(argv: list[str], *, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        argv,
        shell=False,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _run_lark_cli(
    cmd_runner: Callable[..., Any],
    argv: list[str],
    *,
    timeout: float = 60.0,
) -> dict[str, Any]:
    try:
        proc = cmd_runner(argv, timeout=timeout)
    except FileNotFoundError as exc:
        raise LarkCliError(f"lark-cli 不可用: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise LarkCliError(f"lark-cli 调用超时 ({timeout}s): {exc}") from exc
    except OSError as exc:
        raise LarkCliError(f"lark-cli 启动失败: {exc}") from exc

    stdout = str(getattr(proc, "stdout", "") or "").strip()
    stderr = str(getattr(proc, "stderr", "") or "").strip()
    returncode = int(getattr(proc, "returncode", 0) or 0)
    if not stdout:
        raise LarkCliError(
            redact_sensitive_text(f"lark-cli 无输出 (code={returncode}): {stderr[:240] or 'empty output'}")
        )
    try:
        parsed = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise LarkCliError(
            redact_sensitive_text(f"lark-cli 返回非 JSON: {stdout[:240]}")
        ) from exc
    if not isinstance(parsed, dict):
        raise LarkCliError("lark-cli 返回的 JSON 不是对象")
    if parsed.get("ok") is False or parsed.get("success") is False:
        message = redact_sensitive_text(_lark_failure_message(parsed, stdout[:240]))
        raise LarkCliError(message, auth=_is_auth_failure(parsed))
    if returncode != 0:
        message = redact_sensitive_text(_lark_failure_message(parsed, stderr or stdout[:240]))
        raise LarkCliError(f"lark-cli 退出码 {returncode}: {message}", auth=_is_auth_failure(parsed))
    return parsed


def _base_flags(config: dict[str, Any]) -> list[str]:
    return [
        "--base-token",
        config["buglist_base_token"],
        "--table-id",
        config["buglist_table_id"],
        "--as",
        config["lark_as"],
        "--format",
        "json",
    ]


def _resolve_wiki_base_token(
    config: dict[str, Any],
    poller: dict[str, Any],
    cmd_runner: Callable[..., Any],
) -> tuple[str, dict[str, Any] | None, PollerTickResult | None]:
    """Resolve a Feishu Wiki node token into an underlying Bitable app token.

    Returns ``(base_token, new_cursor, failure_result)``. A cached node never
    triggers a CLI call; failures carry a ready-to-return PollerTickResult and
    never advance the cursor.
    """
    node_token = str(config.get("_wiki_node_token") or "").strip()
    if not node_token:
        return "", None, None

    current_cursor = poller.get("cursor") if isinstance(poller.get("cursor"), dict) else {}
    cache = current_cursor.get("wiki_base_tokens")
    cache = dict(cache) if isinstance(cache, dict) else {}
    cached = str(cache.get(node_token) or "").strip()
    if cached:
        return cached, None, None

    argv = [
        config["lark_cli_bin"],
        "wiki",
        "spaces",
        "get_node",
        "--params",
        json.dumps({"token": node_token}, ensure_ascii=False),
        "--as",
        config["lark_as"],
    ]
    try:
        payload = _run_lark_cli(cmd_runner, argv, timeout=60)
    except LarkCliError as exc:
        status = "auth_required" if exc.auth else "error"
        prefix = "Wiki 节点解析鉴权失败" if exc.auth else "Wiki 节点解析失败"
        return "", None, PollerTickResult(
            status=status,
            summary=redact_sensitive_text(f"{prefix}: {str(exc)[:160]}"),
            error=redact_sensitive_text(str(exc)),
            details={"phase": "wiki-get-node", "auth": exc.auth, "node_token": node_token},
        )

    data = _extract_data(payload)
    node = data.get("node") if isinstance(data, dict) else None
    if not isinstance(node, dict):
        return "", None, PollerTickResult(
            status="error",
            summary=f"Wiki 节点 {node_token} 返回缺少 node",
            error=f"wiki spaces get_node 返回缺少 node 字段: {node_token}",
            details={"phase": "wiki-get-node", "node_token": node_token},
        )
    obj_type = str(node.get("obj_type") or "").strip()
    obj_token = str(node.get("obj_token") or "").strip()
    if obj_type != "bitable":
        return "", None, PollerTickResult(
            status="error",
            summary=f"Wiki 节点 {node_token} 不是 Bitable（obj_type={obj_type or 'unknown'}）",
            error=f"wiki 节点 {node_token} 的 obj_type 为 {obj_type or 'unknown'}，必须是 bitable",
            details={"phase": "wiki-get-node", "node_token": node_token, "obj_type": obj_type},
        )
    if not obj_token:
        return "", None, PollerTickResult(
            status="error",
            summary=f"Wiki 节点 {node_token} 缺少 obj_token",
            error=f"wiki 节点 {node_token} 为 bitable 但缺少 obj_token",
            details={"phase": "wiki-get-node", "node_token": node_token, "obj_type": obj_type},
        )

    cache[node_token] = obj_token
    new_cursor = dict(current_cursor)
    new_cursor["wiki_base_tokens"] = cache
    return obj_token, new_cursor, None


def _record_list_argv(config: dict[str, Any], *, offset: int) -> list[str]:
    argv = [
        config["lark_cli_bin"],
        "base",
        "+record-list",
        *_base_flags(config),
        "--limit",
        str(RECORD_PAGE_LIMIT),
        "--offset",
        str(max(0, offset)),
    ]
    if config.get("buglist_view_id"):
        argv.extend(["--view-id", config["buglist_view_id"]])
    for field in BUG_LIST_FIELDS:
        argv.extend(["--field-id", field])
    return argv


def _record_get_argv(config: dict[str, Any], rid: str) -> list[str]:
    return [
        config["lark_cli_bin"],
        "base",
        "+record-get",
        *_base_flags(config),
        "--record-id",
        rid,
        "--field-id",
        BUG_FIELD_COMMENT,
        "--field-id",
        BUG_FIELD_STATUS,
    ]


def _record_upsert_argv(config: dict[str, Any], rid: str, fields: dict[str, Any]) -> list[str]:
    return [
        config["lark_cli_bin"],
        "base",
        "+record-upsert",
        *_base_flags(config),
        "--record-id",
        rid,
        "--json",
        json.dumps(fields, ensure_ascii=False),
    ]


def _list_bug_records(
    config: dict[str, Any], cmd_runner: Callable[..., Any]
) -> tuple[list[dict[str, Any]], int]:
    collected: list[dict[str, Any]] = []
    seen: set[str] = set()
    offset = 0
    pages = 0
    while pages < RECORD_MAX_PAGES:
        payload = _run_lark_cli(cmd_runner, _record_list_argv(config, offset=offset), timeout=60)
        items = _extract_items(payload)
        for item in items:
            rid = _record_id(item)
            key = rid or json.dumps(item, sort_keys=True, ensure_ascii=False)
            if key in seen:
                continue
            seen.add(key)
            collected.append(item)
        pages += 1
        if not items or not _has_more(payload) or len(items) < RECORD_PAGE_LIMIT:
            break
        offset += len(items)
    return collected, pages


def _match_sync_keywords(text: str, keywords: list[str]) -> list[str]:
    haystack = (text or "").lower()
    return [kw for kw in keywords if kw and kw.lower() in haystack]


def _short_bug_title(description: str, rid: str) -> str:
    first_line = next((line.strip() for line in (description or "").splitlines() if line.strip()), "")
    base = first_line or f"Bug {rid}"
    return base[:80]


def _read_codeowners_evidence(cfg: FleetConfig, owner_markers: list[str], repo_names: list[str]) -> bool:
    for repo_name in repo_names:
        repo_cfg = cfg.repos.get(repo_name)
        if repo_cfg is None:
            continue
        for rel in (".github/CODEOWNERS", "CODEOWNERS", "docs/CODEOWNERS"):
            path = Path(repo_cfg.path) / rel
            try:
                text = path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError):
                continue
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                lowered = stripped.lower()
                if any(marker and marker.lower() in lowered for marker in owner_markers):
                    if any(token in lowered for token in ("src/server", "network", "realm", "daytona", "ange", "*")):
                        return True
    return False


def _read_git_maintenance_evidence(
    cfg: FleetConfig, owner_email: str, repo_names: list[str]
) -> bool:
    if not owner_email:
        return False
    sync_paths = (
        "src/engine/network",
        "src/server",
        "realm/src",
        "src/sandbox",
        "src/runtime",
        "src/manager",
    )
    for repo_name in repo_names:
        repo_cfg = cfg.repos.get(repo_name)
        if repo_cfg is None or not Path(repo_cfg.path).exists():
            continue
        try:
            proc = subprocess.run(
                [
                    "git",
                    "-C",
                    str(repo_cfg.path),
                    "log",
                    "-n",
                    "200",
                    f"--author={owner_email}",
                    "--pretty=format:",
                    "--name-only",
                    "--",
                    *sync_paths,
                ],
                shell=False,
                capture_output=True,
                text=True,
                timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if proc.returncode == 0 and any(line.strip() for line in (proc.stdout or "").splitlines()):
            return True
    return False


def _verify_ownership(
    cfg: FleetConfig,
    config: dict[str, Any],
    record_text: str,
    matched_keywords: list[str],
) -> tuple[bool, str]:
    lowered = (record_text or "").lower()
    owner_markers: list[str] = []
    for raw in (config.get("owner_github_handle"), config.get("owner_git_email")):
        marker = str(raw or "").strip().lstrip("@")
        if marker:
            owner_markers.append(marker)
    for marker in owner_markers:
        if marker.lower() in lowered:
            return True, f"owner-identity:{marker}"
    for repo_name in config.get("owner_repos") or []:
        if repo_name and repo_name.lower() in lowered:
            return True, f"owner-repo:{repo_name}"

    if SYNC_BUG_FP_RE.search(record_text or "") and config["auto_claim_sync_bugs"]:
        return True, "sync-bug-fp"

    if matched_keywords and config["auto_claim_sync_bugs"]:
        return True, f"sync-keyword:{matched_keywords[0]}"

    repo_names = list(config.get("owner_repos") or [])
    if not repo_names:
        repo_names = list(cfg.repos.keys())
    if owner_markers and _read_codeowners_evidence(cfg, owner_markers, repo_names):
        return True, "codeowners"
    if _read_git_maintenance_evidence(cfg, config.get("owner_git_email", ""), repo_names):
        return True, "git-maintenance"
    return False, "ownership-unverified"


def _is_owned_by_self(owner_ids: list[str], owner_open_id: str) -> bool:
    return bool(owner_open_id) and owner_ids == [owner_open_id]


def _task_status(task: dict[str, Any]) -> str:
    return str(task.get("status") or "").strip().lower()


def _merge_push_subtasks(db: FleetDB, task_id: str) -> list[dict[str, Any]]:
    return [
        sub
        for sub in db.list_subtasks(task_id)
        if str(sub.get("subtask_kind") or "task") == "merge_push"
    ]


def _subtask_status(sub: dict[str, Any]) -> str:
    return str(sub.get("status") or "").strip().lower()


def _core_subtask_summary(db: FleetDB, task_id: str) -> str:
    parts: list[str] = []
    for sub in db.list_subtasks(task_id):
        if str(sub.get("subtask_kind") or "task") == "merge_push":
            continue
        title = str(sub.get("title") or sub.get("id") or "").strip()
        status = _subtask_status(sub) or "unknown"
        if title:
            parts.append(f"{sub.get('id')}({status}): {title}")
    return "；".join(parts[:6])


def _build_comment_block(
    task: dict[str, Any],
    db: FleetDB,
    *,
    merge_note: str,
) -> str:
    task_id = str(task.get("id") or "").strip()
    lines = [FLEET_MARKER_TEMPLATE.format(task_id=task_id) + f" 修复完成（{_now_iso()}）"]
    title = str(task.get("title") or "").strip()
    if title:
        lines.append(f"- 任务：{title}")
    subs = _core_subtask_summary(db, task_id)
    if subs:
        lines.append(f"- 子任务：{subs}")
    if merge_note:
        lines.append(f"- 合并推送：{merge_note}")
    lines.append("- 已按根因修复并补齐回归测试")
    return "\n".join(lines)


def _comment_has_marker(comment: str, task_id: str) -> bool:
    if not comment or not task_id:
        return False
    return re.search(rf"\[Fleet\s+{re.escape(task_id)}\]", comment) is not None


def _append_comment(original: str, block: str) -> str:
    original = original or ""
    block = (block or "")[:4000]
    if not original.strip():
        return block
    return f"{original.rstrip()}\n\n{block}"


def _default_submit_fn(
    cfg: FleetConfig,
    db: FleetDB,
    client: Any,
    *,
    title: str,
    description: str,
    repo: str,
    priority: str,
    dedup_key: str,
    async_planner: bool = True,
) -> dict[str, Any]:
    from .orchestrator import submit_task

    return submit_task(
        cfg,
        db,
        client,
        title=title,
        repo=repo,
        description=description,
        priority=priority,
        dedup_key=dedup_key,
        async_planner=async_planner,
    )


def _default_merge_push_fn(
    cfg: FleetConfig,
    db: FleetDB,
    client: Any,
    task_id: str,
    *,
    repo_name: str,
    target_branch: str,
    note: str,
    focus: bool = False,
) -> dict[str, Any]:
    from .orchestrator import spawn_merge_push_agent

    return spawn_merge_push_agent(
        cfg,
        db,
        client,
        task_id,
        repo_name="" if repo_name == "CROSS" else repo_name,
        target_branch=target_branch,
        note=note,
        focus=focus,
    )


def _resolve_client(cfg: FleetConfig, herdr_client: Any) -> Any:
    if herdr_client is not None:
        return herdr_client
    from .herdr_client import HerdrClient

    return HerdrClient()


def _dispatch_task(
    cfg: FleetConfig,
    db: FleetDB,
    config: dict[str, Any],
    *,
    rid: str,
    description: str,
    comment: str,
    client: Any,
    submit_fn: Callable[..., dict[str, Any]],
) -> dict[str, Any]:
    title = f"修复联机 Bug {rid}: {_short_bug_title(description, rid)}"
    anchors = ", ".join(SYNC_BUG_FP_RE.findall(f"{description}\n{comment}")) or "无"
    body = [
        "来源：飞书 Bug List 自动接单（herdr-fleet poller feishu_buglist_watcher）。",
        f"Bug 记录：{rid}",
        "",
        "## Bug 描述",
        description.strip() or "(空)",
    ]
    if comment.strip():
        body.extend(["", "## 看板注释 / 锚点日志", comment.strip()])
    body.extend(
        [
            "",
            f"## 关联锚点",
            anchors,
            "",
            "## 交付约束",
            "必须定位并彻底修复根因，禁止只做表面绕过；同时补齐覆盖该缺陷的回归测试并验证通过。",
        ]
    )
    return submit_fn(
        cfg,
        db,
        client,
        title=title,
        description="\n".join(body),
        repo=config["fleet_repo"],
        priority=config["fleet_priority"],
        dedup_key=f"bug:{rid}",
        async_planner=True,
    )


def _find_linked_sibling_finding(
    db: FleetDB, *, own_poller_id: str, bug_record_id: str
) -> dict[str, Any] | None:
    if not bug_record_id or not hasattr(db, "list_findings_by_bug_record"):
        return None
    for row in db.list_findings_by_bug_record(bug_record_id):
        if str(row.get("poller_id") or "").strip().lower() != own_poller_id:
            return row
    return None


def _sync_sibling_findings(
    db: FleetDB,
    *,
    own_poller_id: str,
    bug_record_id: str,
    bug_status: str,
    fleet_task_id: str,
    state: str,
) -> None:
    """Propagate Bug List / Fleet lifecycle transitions back to sibling monitor findings."""
    if not bug_record_id or not hasattr(db, "list_findings_by_bug_record"):
        return
    for row in db.list_findings_by_bug_record(bug_record_id):
        other_pid = str(row.get("poller_id") or "").strip().lower()
        other_fp = str(row.get("fingerprint") or "").strip()
        if not other_pid or other_pid == own_poller_id or not other_fp:
            continue
        db.upsert_poller_finding(
            other_pid,
            other_fp,
            bug_record_id=bug_record_id,
            bug_status=bug_status,
            fleet_task_id=fleet_task_id,
            state=state,
            increment_occurrence=False,
            force_state=(state == "fixed"),
        )


def _handle_native(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    config: dict[str, Any],
    *,
    dry_run: bool,
    cmd_runner: Callable[..., Any],
    herdr_client: Any,
    submit_fn: Callable[..., dict[str, Any]],
    merge_push_fn: Callable[..., dict[str, Any]],
) -> PollerTickResult:
    missing: list[str] = []
    if not config.get("buglist_base_token") and not config.get("_wiki_node_token"):
        missing.append("buglist_base_token")
    if not config.get("buglist_table_id"):
        missing.append("buglist_table_id")
    if not config.get("owner_open_id"):
        missing.append("owner_open_id")
    if missing:
        return PollerTickResult(
            status="error",
            summary=f"缺少必填配置: {', '.join(missing)}",
            error=f"feishu_buglist_watcher 缺少必填配置: {', '.join(missing)}",
            details={"missing_config": missing},
        )

    new_cursor: dict[str, Any] | None = None
    if not config.get("buglist_base_token"):
        base_token, cursor_update, failure = _resolve_wiki_base_token(config, poller, cmd_runner)
        if failure is not None:
            return failure
        config["buglist_base_token"] = base_token
        new_cursor = cursor_update

    poller_id = str(poller.get("id") or "").strip().lower()
    owner_open_id = config["owner_open_id"]

    try:
        records, pages = _list_bug_records(config, cmd_runner)
    except LarkCliError as exc:
        status = "auth_required" if exc.auth else "error"
        return PollerTickResult(
            status=status,
            summary=f"读取 Bug List 失败: {str(exc)[:180]}",
            error=redact_sensitive_text(str(exc)),
            details={"phase": "record-list", "auth": exc.auth},
        )

    findings: list[PollerFindingDraft] = []
    dispatched_fingerprints: set[str] = set()
    actions = 0
    items_matched = 0
    ignored_count = 0
    skipped_count = 0
    errors: list[str] = []
    auth_failed = False
    client = None

    for record in records:
        rid = _record_id(record)
        if not rid:
            skipped_count += 1
            continue
        fields = _record_fields(record)
        status_text = _cell_text(fields.get(BUG_FIELD_STATUS)).strip()
        if status_text != STATUS_OPEN:
            skipped_count += 1
            continue
        owner_ids = _cell_owner_ids(fields.get(BUG_FIELD_OWNER))
        assigned_to_other = bool(owner_ids) and not _is_owned_by_self(owner_ids, owner_open_id)
        if assigned_to_other:
            skipped_count += 1
            continue
        description = _cell_text(fields.get(BUG_FIELD_DESCRIPTION)).strip()
        comment = _cell_text(fields.get(BUG_FIELD_COMMENT)).strip()
        record_text = f"{description}\n{comment}"
        matched = _match_sync_keywords(record_text, config["sync_keywords"])
        if config["only_sync_bugs"] and not matched:
            skipped_count += 1
            continue
        items_matched += 1
        fingerprint = f"bug:{rid}"
        title = _short_bug_title(description, rid)
        source_key = f"{config['buglist_base_token']}/{config['buglist_table_id']}"

        if not owner_ids and not config["auto_claim_unassigned"]:
            ignored_count += 1
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=source_key,
                    title=title,
                    summary="未分配且未开启自动认领，已跳过",
                    bug_record_id=rid,
                    bug_status=status_text,
                    state="ignored",
                    anchor={"sync_keywords": matched},
                )
            )
            continue

        if _is_owned_by_self(owner_ids, owner_open_id):
            owned, reason = True, "assigned-to-self"
        else:
            owned, reason = _verify_ownership(cfg, config, record_text, matched)
        if not owned:
            ignored_count += 1
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=source_key,
                    title=title,
                    summary=f"归属无法核实，已跳过（{reason}）",
                    bug_record_id=rid,
                    bug_status=status_text,
                    state="ignored",
                    anchor={"sync_keywords": matched, "ownership": reason},
                )
            )
            continue

        if dry_run:
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=source_key,
                    title=title,
                    summary="[dry-run] 将认领负责人、派发 Fleet 任务并置为修复中",
                    bug_record_id=rid,
                    bug_status=status_text,
                    state="detected",
                    anchor={"sync_keywords": matched, "ownership": reason},
                )
            )
            continue

        try:
            if not owner_ids:
                payload = _run_lark_cli(
                    cmd_runner,
                    _record_upsert_argv(config, rid, {BUG_FIELD_OWNER: [{"id": owner_open_id}]}),
                    timeout=30,
                )
                actions += 1
                if not isinstance(payload, dict):
                    raise LarkCliError("record-upsert 返回异常")
            if client is None:
                client = _resolve_client(cfg, herdr_client)
            task = _dispatch_task(
                cfg,
                db,
                config,
                rid=rid,
                description=description,
                comment=comment,
                client=client,
                submit_fn=submit_fn,
            )
            task_id = str(task.get("id") or "").strip()
            if not task_id:
                raise _SubmitResultError("submit_task 未返回任务号")
            _run_lark_cli(
                cmd_runner,
                _record_upsert_argv(
                    config,
                    rid,
                    {BUG_FIELD_OWNER: [{"id": owner_open_id}], BUG_FIELD_STATUS: STATUS_FIXING},
                ),
                timeout=30,
            )
            actions += 1
        except LarkCliError as exc:
            errors.append(f"{rid}: {exc}")
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=source_key,
                    title=title,
                    summary=f"认领/派发失败: {redact_sensitive_text(str(exc))[:180]}",
                    bug_record_id=rid,
                    bug_status=status_text,
                    state="error",
                    anchor={"sync_keywords": matched, "ownership": reason},
                )
            )
            if exc.auth:
                auth_failed = True
                break
            continue
        except Exception as exc:
            errors.append(f"{rid}: {type(exc).__name__}: {exc}")
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=source_key,
                    title=title,
                    summary=f"认领/派发失败: {redact_sensitive_text(str(exc))[:180]}",
                    bug_record_id=rid,
                    bug_status=status_text,
                    state="error",
                    anchor={"sync_keywords": matched, "ownership": reason},
                )
            )
            continue

        linked = _find_linked_sibling_finding(db, own_poller_id=poller_id, bug_record_id=rid)
        _sync_sibling_findings(
            db,
            own_poller_id=poller_id,
            bug_record_id=rid,
            bug_status=STATUS_FIXING,
            fleet_task_id=task_id,
            state="fixing",
        )
        draft = PollerFindingDraft(
            fingerprint=fingerprint,
            source_key=source_key,
            error_code=str((linked or {}).get("error_code") or ""),
            game_id=str((linked or {}).get("game_id") or ""),
            replica_id=str((linked or {}).get("replica_id") or ""),
            title=title,
            summary=f"已认领并派发 Fleet 任务 {task_id}，等待修复",
            bug_record_id=rid,
            bug_status=STATUS_FIXING,
            fleet_task_id=task_id,
            state="fixing",
            anchor={
                "sync_keywords": matched,
                "ownership": reason,
                "bug_description": description[:1000],
                "bug_comment": comment[:2000],
            },
        )
        dispatched_fingerprints.add(fingerprint)
        findings.append(draft)

    follow_up_findings, follow_actions, follow_auth_failed, follow_errors = _track_dispatched_bugs(
        cfg,
        db,
        poller_id,
        config,
        cmd_runner=cmd_runner,
        herdr_client=herdr_client,
        merge_push_fn=merge_push_fn,
        dry_run=dry_run,
        exclude_fingerprints=dispatched_fingerprints,
    )
    findings.extend(follow_up_findings)
    actions += follow_actions
    auth_failed = auth_failed or follow_auth_failed
    errors.extend(follow_errors)

    if auth_failed and actions == 0:
        return PollerTickResult(
            status="auth_required",
            summary=f"Bug List 鉴权失败: {errors[0] if errors else 'unknown'}",
            error=redact_sensitive_text(errors[0] if errors else "lark-cli auth required"),
            items_scanned=len(records),
            items_matched=items_matched,
            actions_taken=actions,
            findings=findings,
            details={"auth": True, "pages": pages, "ignored": ignored_count, "skipped": skipped_count},
        )

    if errors:
        status = "error"
        summary = f"处理 {len(errors)} 条记录失败（首个: {errors[0][:160]}）"
    else:
        status = "ok"
        summary = (
            f"扫描 {len(records)} 条 Bug，命中 {items_matched} 条联机 Bug，"
            f"执行 {actions} 个写操作，忽略 {ignored_count} 条"
        )
    return PollerTickResult(
        status=status,
        summary=summary,
        error=redact_sensitive_text("; ".join(errors[:3])) if errors else "",
        items_scanned=len(records),
        items_matched=items_matched,
        actions_taken=actions,
        findings=findings,
        new_cursor=new_cursor,
        details={
            "mode": MODE_NATIVE,
            "pages": pages,
            "ignored": ignored_count,
            "skipped": skipped_count,
            "dry_run": dry_run,
        },
    )


def _finalize_fixed_bug(
    config: dict[str, Any],
    cmd_runner: Callable[..., Any],
    *,
    finding: dict[str, Any],
    task: dict[str, Any],
    db: FleetDB,
    merge_note: str,
) -> tuple[bool, str]:
    rid = str(finding.get("bug_record_id") or "").strip()
    task_id = str(task.get("id") or "").strip()
    if not rid:
        return False, "finding 缺少 bug_record_id"
    payload = _run_lark_cli(cmd_runner, _record_get_argv(config, rid), timeout=30)
    record = _single_record(payload, rid)
    if record is None:
        return False, f"Bug 记录 {rid} 不存在或不可读"
    comment = _cell_text(
        _record_fields(record).get(BUG_FIELD_COMMENT)
    )
    block = _build_comment_block(task, db, merge_note=merge_note)
    new_comment = comment if _comment_has_marker(comment, task_id) else _append_comment(comment, block)
    _run_lark_cli(
        cmd_runner,
        _record_upsert_argv(
            config,
            rid,
            {BUG_FIELD_COMMENT: new_comment, BUG_FIELD_STATUS: STATUS_FIXED},
        ),
        timeout=30,
    )
    return True, ""


def _track_dispatched_bugs(
    cfg: FleetConfig,
    db: FleetDB,
    poller_id: str,
    config: dict[str, Any],
    *,
    cmd_runner: Callable[..., Any],
    herdr_client: Any,
    merge_push_fn: Callable[..., dict[str, Any]],
    dry_run: bool,
    exclude_fingerprints: set[str] | None = None,
) -> tuple[list[PollerFindingDraft], int, bool, list[str]]:
    findings: list[PollerFindingDraft] = []
    actions = 0
    auth_failed = False
    errors: list[str] = []
    active: list[dict[str, Any]] = []
    for state in ("dispatched", "fixing"):
        active.extend(db.list_poller_findings(poller_id, limit=200, state=state))
    if not active:
        return findings, actions, auth_failed, errors

    client = None
    excluded = exclude_fingerprints or set()
    for finding in active:
        fingerprint = str(finding.get("fingerprint") or "").strip()
        if fingerprint and fingerprint in excluded:
            continue
        task_id = str(finding.get("fleet_task_id") or "").strip()
        rid = str(finding.get("bug_record_id") or "").strip()
        prev_state = str(finding.get("state") or "fixing").strip().lower()
        base_anchor = finding.get("anchor") if isinstance(finding.get("anchor"), dict) else {}
        if not fingerprint or not task_id:
            continue
        task = db.get_task(task_id)
        draft = PollerFindingDraft(
            fingerprint=fingerprint,
            source_key=str(finding.get("source_key") or ""),
            title=str(finding.get("title") or ""),
            bug_record_id=rid,
            bug_status=str(finding.get("bug_status") or ""),
            fleet_task_id=task_id,
            state=prev_state,
            anchor=dict(base_anchor),
        )
        if task is None:
            draft.summary = f"关联 Fleet 任务 {task_id} 已不存在，看板状态未改动"
            findings.append(draft)
            continue

        task_status = _task_status(task)
        if task_status in TERMINAL_FAILURE_TASK_STATUSES:
            draft.summary = f"Fleet 任务 {task_id} 状态为 {task_status}，禁止标记已修复，请人工处理"
            findings.append(draft)
            continue
        if task_status != "done":
            draft.summary = f"Fleet 任务 {task_id} 进行中（{task_status or 'unknown'}）"
            findings.append(draft)
            continue

        merge_subs = _merge_push_subtasks(db, task_id)
        bad_merge = [s for s in merge_subs if _subtask_status(s) in TERMINAL_FAILURE_SUBTASK_STATUSES]
        pending_merge = [s for s in merge_subs if _subtask_status(s) not in ("done",)]
        if bad_merge:
            draft.summary = (
                f"任务 {task_id} 已 done，但合并推送子任务 "
                f"{bad_merge[0].get('id')} 状态为 {_subtask_status(bad_merge[0])}，未标记已修复"
            )
            findings.append(draft)
            continue
        if pending_merge:
            draft.summary = f"任务 {task_id} 已 done，等待合并推送完成（{len(pending_merge)} 个）"
            findings.append(draft)
            continue

        need_merge_trigger = config["auto_merge_push"] and not merge_subs
        if need_merge_trigger:
            if base_anchor.get("merge_push_triggered"):
                draft.summary = f"任务 {task_id} 已 done，合并推送已触发，等待子任务"
                findings.append(draft)
                continue
            if dry_run:
                draft.summary = f"[dry-run] 任务 {task_id} 已 done，将触发合并推送"
                findings.append(draft)
                continue
            if client is None:
                client = _resolve_client(cfg, herdr_client)
            try:
                merge_push_fn(
                    cfg,
                    db,
                    client,
                    task_id,
                    repo_name=config["fleet_repo"],
                    target_branch=config["fleet_target_branch"],
                    note=f"Bug {rid} 修复任务自动合并推送",
                    focus=False,
                )
                actions += 1
            except Exception as exc:
                message = redact_sensitive_text(f"{type(exc).__name__}: {exc}")
                if _NO_CHANGES_MERGE_HINT in message:
                    pass
                else:
                    draft.summary = f"自动合并推送触发失败: {message[:180]}"
                    draft.anchor = {**base_anchor, "merge_push_error": message[:400]}
                    findings.append(draft)
                    errors.append(f"{task_id}: 自动合并推送失败: {message}")
                    continue
            else:
                new_subs = _merge_push_subtasks(db, task_id)
                if new_subs:
                    draft.summary = f"任务 {task_id} 已 done，已触发合并推送并等待子任务"
                    draft.anchor = {**base_anchor, "merge_push_triggered": True}
                    findings.append(draft)
                    continue

        merge_note = ""
        if merge_subs:
            merge_note = f"{config['fleet_target_branch']}（merge_push 全部完成）"
        elif config["auto_merge_push"]:
            merge_note = "无需合并推送"
        if dry_run:
            draft.summary = f"[dry-run] 任务 {task_id} 已 done，将回写已修复"
            findings.append(draft)
            continue
        try:
            ok, reason = _finalize_fixed_bug(
                config,
                cmd_runner,
                finding=finding,
                task=task,
                db=db,
                merge_note=merge_note,
            )
        except LarkCliError as exc:
            draft.summary = f"回写已修复失败: {str(exc)[:180]}"
            draft.anchor = {**base_anchor, "finalize_error": str(exc)[:400]}
            findings.append(draft)
            errors.append(f"{task_id}: 回写失败: {exc}")
            if exc.auth:
                auth_failed = True
                break
            continue
        except Exception as exc:
            message = redact_sensitive_text(f"{type(exc).__name__}: {exc}")
            draft.summary = f"回写已修复失败: {message[:180]}"
            draft.anchor = {**base_anchor, "finalize_error": message[:400]}
            findings.append(draft)
            errors.append(f"{task_id}: 回写失败: {message}")
            continue
        if not ok:
            draft.summary = f"回写已修复失败: {reason}"
            findings.append(draft)
            errors.append(f"{task_id}: {reason}")
            continue

        actions += 1
        draft.state = "fixed"
        draft.bug_status = STATUS_FIXED
        draft.summary = f"Fleet 任务 {task_id} 已完成，看板已回写已修复"
        draft.anchor = {**base_anchor, "fixed_at": _now_iso()}
        _sync_sibling_findings(
            db,
            own_poller_id=poller_id,
            bug_record_id=rid,
            bug_status=STATUS_FIXED,
            fleet_task_id=task_id,
            state="fixed",
        )
        findings.append(draft)

    return findings, actions, auth_failed, errors


def _cooperate_record_state(
    db: FleetDB,
    phase: str,
    fleet_task_id: str,
    report: str,
) -> tuple[str, str, str]:
    phase = (phase or "").strip().lower()
    task_id = (fleet_task_id or "").strip()
    if phase in ("repairing", "fleet_running", "fleet_merging"):
        return "fixing", STATUS_FIXING, ""
    if phase == "report":
        return "error", "告警", report or "feishu-local-agent 报告需要人工处理"
    if phase == "done":
        if not task_id:
            return "ignored", "未接管", "无关联 Fleet 任务，通知已结束（可能为跳过或非联机 Bug）"
        task = db.get_task(task_id)
        if task is None:
            return "error", "任务缺失", f"关联 Fleet 任务 {task_id} 不存在，未标记已修复"
        task_status = _task_status(task)
        if task_status in TERMINAL_FAILURE_TASK_STATUSES:
            return "error", f"任务{task_status}", f"关联 Fleet 任务 {task_id} 状态为 {task_status}，未标记已修复"
        if task_status == "done":
            return "fixed", STATUS_FIXED, ""
        return "fixing", STATUS_FIXING, f"关联 Fleet 任务 {task_id} 仍在进行中（{task_status or 'unknown'}）"
    if phase in ("new", "waiting"):
        return "detected", phase, ""
    return "detected", phase or "unknown", ""


def _read_notice_table(db_path: str) -> tuple[list[dict[str, Any]], str]:
    uri = f"file:{Path(db_path).as_posix()}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=5)
    except sqlite3.Error as exc:
        return [], f"{Path(db_path).name}: {exc}"
    try:
        conn.row_factory = sqlite3.Row
        cols = {row[1] for row in conn.execute("PRAGMA table_info(notices)").fetchall()}
        if not cols:
            return [], f"{Path(db_path).name}: 缺少 notices 表"
        available = [c for c in ("mid", "author", "description", "rid", "phase", "report", "fleet_task_id", "alert_tag") if c in cols]
        if not available:
            return [], f"{Path(db_path).name}: notices 表缺少可用字段"
        rows = conn.execute(
            f"SELECT {', '.join(available)} FROM notices ORDER BY rowid DESC LIMIT 500"
        ).fetchall()
        return [dict(row) for row in rows], ""
    except sqlite3.Error as exc:
        return [], f"{Path(db_path).name}: {exc}"
    finally:
        conn.close()


def _handle_cooperate(
    db: FleetDB,
    config: dict[str, Any],
    poller: dict[str, Any],
) -> PollerTickResult:
    paths = sorted(glob.glob(str(Path(config["feishu_agent_db_glob"]).expanduser())))
    if not paths:
        return PollerTickResult(
            status="ok",
            summary="cooperate 模式：未找到 feishu-local-agent SQLite，跳过",
            details={"mode": MODE_COOPERATE, "db_files": 0},
        )
    findings: list[PollerFindingDraft] = []
    errors: list[str] = []
    scanned = 0
    for db_path in paths:
        rows, error = _read_notice_table(db_path)
        if error:
            errors.append(error)
            continue
        for row in rows:
            scanned += 1
            rid = str(row.get("rid") or "").strip()
            mid = str(row.get("mid") or "").strip()
            phase = str(row.get("phase") or "").strip().lower()
            description = str(row.get("description") or "").strip()
            report = str(row.get("report") or "").strip()
            fleet_task_id = str(row.get("fleet_task_id") or "").strip()
            state, bug_status, reason = _cooperate_record_state(
                db, phase, fleet_task_id, report
            )
            fingerprint = f"bug:{rid}" if rid else f"notice:{mid or json.dumps(row, ensure_ascii=False)}"
            summary_parts = [description[:400]]
            if report:
                summary_parts.append(f"进度：{report[:400]}")
            if reason:
                summary_parts.append(reason[:300])
            summary = " | ".join(part for part in summary_parts if part) or f"phase={phase or 'unknown'}"
            findings.append(
                PollerFindingDraft(
                    fingerprint=fingerprint,
                    source_key=f"cooperate:{Path(db_path).name}",
                    title=(description.splitlines()[0][:80] if description else f"Bug {rid or mid}"),
                    summary=summary,
                    bug_record_id=rid,
                    bug_status=bug_status,
                    fleet_task_id=fleet_task_id,
                    state=state,
                    anchor={
                        "phase": phase,
                        "alert_tag": str(row.get("alert_tag") or ""),
                        "cooperate_reason": reason,
                    },
                )
            )
    if errors and not findings:
        return PollerTickResult(
            status="error",
            summary=f"cooperate 模式读取 SQLite 失败: {errors[0][:180]}",
            error=redact_sensitive_text("; ".join(errors[:3])),
            items_scanned=scanned,
            details={"mode": MODE_COOPERATE, "db_files": len(paths)},
        )
    return PollerTickResult(
        status="ok" if not errors else "error",
        summary=f"cooperate 模式只读同步 {len(findings)} 条通知（{len(paths)} 个 SQLite）",
        error=redact_sensitive_text("; ".join(errors[:3])) if errors else "",
        items_scanned=scanned,
        items_matched=len(findings),
        findings=findings,
        details={"mode": MODE_COOPERATE, "db_files": len(paths), "poller": poller.get("id")},
    )


def handle_feishu_buglist_watcher(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    dry_run: bool = False,
    *,
    cmd_runner: Callable[..., Any] | None = None,
    herdr_client: Any = None,
    submit_fn: Callable[..., dict[str, Any]] | None = None,
    merge_push_fn: Callable[..., dict[str, Any]] | None = None,
) -> PollerTickResult:
    """One poller tick for the Feishu Bug List watcher (native close-loop or read-only cooperate)."""
    config = _effective_config(poller)
    if config["mode"] == MODE_COOPERATE:
        return _handle_cooperate(db, config, poller)
    if config["mode"] != MODE_NATIVE:
        return PollerTickResult(
            status="error",
            summary=f"未知 mode: {config['mode']}",
            error=f"feishu_buglist_watcher mode 必须是 native 或 cooperate，收到 {config['mode']!r}",
        )
    return _handle_native(
        cfg,
        db,
        poller,
        config,
        dry_run=dry_run,
        cmd_runner=cmd_runner or _default_cmd_runner,
        herdr_client=herdr_client,
        submit_fn=submit_fn or _default_submit_fn,
        merge_push_fn=merge_push_fn or _default_merge_push_fn,
    )


def poller_buglist_handler(
    cfg: FleetConfig,
    db: FleetDB,
    poller: dict[str, Any],
    dry_run: bool,
    *,
    herdr_client: Any = None,
) -> PollerTickResult:
    return handle_feishu_buglist_watcher(cfg, db, poller, dry_run, herdr_client=herdr_client)


_BUGLIST_FATAL_ERROR_CODES = ("FATAL-", "NET-SYNC-004")


def _buglist_level(state: str, error_code: str) -> str:
    if state == "fixed":
        return "success"
    if any(str(error_code or "").upper().startswith(prefix) for prefix in _BUGLIST_FATAL_ERROR_CODES):
        return "fatal"
    if state == "error":
        return "error"
    if state in ("fixing", "dispatched", "bug_created", "assigned", "detected"):
        return "warn"
    return "info"


def _buglist_finding_title(finding: dict[str, Any]) -> str:
    code = str(finding.get("error_code") or "").strip()
    title = str(finding.get("title") or "").strip() or code or "Bug List 记录"
    if code and not title.upper().startswith(f"[{code.upper()}]"):
        return f"[{code}] {title}"
    return title


def _buglist_finding_tags(finding: dict[str, Any]) -> list[str]:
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


def _buglist_finding_detail(finding: dict[str, Any]) -> dict[str, Any]:
    anchor = finding.get("anchor") if isinstance(finding.get("anchor"), dict) else {}
    detail: dict[str, Any] = {
        "bug_record_id": str(finding.get("bug_record_id") or ""),
        "state": str(finding.get("state") or "detected"),
        "occurrence_count": _safe_count(finding.get("occurrence_count"), 1),
    }
    for key in ("error_code", "game_id", "replica_id", "bug_status"):
        value = str(finding.get(key) or "").strip()
        if value:
            detail[key] = redact_sensitive_text(value)
    keywords = anchor.get("sync_keywords")
    if isinstance(keywords, list) and keywords:
        detail["sync_keywords"] = [redact_sensitive_text(str(k)) for k in keywords[:8]]
    for key in ("ownership", "phase", "alert_tag", "cooperate_reason", "fixed_at"):
        value = anchor.get(key)
        if value not in (None, ""):
            detail[key] = redact_sensitive_text(str(value))
    for key in ("bug_description", "bug_comment"):
        value = anchor.get(key)
        if value not in (None, ""):
            detail[key] = redact_sensitive_text(str(value))[:1000]
    return detail


def _safe_count(value: Any, default: int) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return default


def build_buglist_watcher_display(
    poller: dict[str, Any],
    counts: dict[str, Any],
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    """Project a Feishu Bug List watcher poller into the generic mounted display contract."""
    status = str(poller.get("status") or "idle").strip().lower()
    config = poller.get("config") if isinstance(poller.get("config"), dict) else {}
    counts = counts if isinstance(counts, dict) else {}

    mode = str(config.get("mode") or MODE_NATIVE).strip().lower() or MODE_NATIVE
    repo = str(config.get("fleet_repo") or "unknown").strip() or "unknown"
    fixing = _safe_count(counts.get("fixing"), 0)
    fleet_dispatched = _safe_count(counts.get("fleet_dispatched"), 0)
    fixed = _safe_count(counts.get("fixed"), 0)

    last_summary = str(poller.get("last_summary") or "").strip()
    last_error = str(poller.get("last_error") or "").strip()
    if status == "error":
        summary_text = redact_sensitive_text(last_error) or "巡检异常：暂无错误详情"
    elif status == "auth_required":
        summary_text = redact_sensitive_text(last_error) or "飞书 CLI 授权已过期，请重新登录后重试"
    else:
        summary_text = last_summary or "尚无巡检记录"

    action_hint = ""
    if status == "auth_required":
        action_hint = "飞书 CLI 授权已过期，请在终端执行 lark-cli auth login 后点击立即巡检恢复"
    elif status == "error" and "缺少必填配置" in last_error:
        action_hint = (
            "请在终端执行 herdr-fleet poller add feishu-buglist-watcher 或在面板补齐配置："
            "buglist_base_token 或 buglist_url（Bug List Bitable/Wiki 链接）、"
            "buglist_table_id、owner_open_id"
        )

    metrics = [
        {"key": "mode", "label": "工作模式", "value": mode, "tone": "info"},
        {
            "key": "fixing",
            "label": "处理中",
            "value": fixing,
            "tone": "warn" if fixing > 0 else "neutral",
        },
        {
            "key": "fleet_dispatched",
            "label": "已派发 Fleet",
            "value": fleet_dispatched,
            "tone": "good" if fleet_dispatched > 0 else "neutral",
        },
        {
            "key": "fixed",
            "label": "已修复",
            "value": fixed,
            "tone": "good" if fixed > 0 else "neutral",
        },
    ]
    badges = [
        {"label": f"mode:{redact_sensitive_text(mode)}", "tone": "info"},
        {"label": f"repo:{redact_sensitive_text(repo)}", "tone": "neutral"},
    ]

    ordered = sorted(
        (f for f in findings if isinstance(f, dict)),
        key=lambda f: (str(f.get("last_seen_at") or ""), _safe_count(f.get("id"), 0)),
        reverse=True,
    )
    recent_items: list[dict[str, Any]] = []
    for finding in ordered[:MAX_ITEMS_PER_REPORT]:
        state = str(finding.get("state") or "detected").strip().lower()
        item_id = finding.get("id")
        recent_items.append(
            {
                "id": f"finding-{item_id}" if item_id is not None else str(finding.get("fingerprint") or ""),
                "title": _buglist_finding_title(finding),
                "level": _buglist_level(state, str(finding.get("error_code") or "")),
                "status": str(finding.get("bug_status") or state),
                "timestamp": finding.get("last_seen_at") or finding.get("updated_at") or _now_iso(),
                "summary": str(finding.get("summary") or ""),
                "tags": _buglist_finding_tags(finding),
                "linked_task_id": str(finding.get("fleet_task_id") or ""),
                "detail": _buglist_finding_detail(finding),
            }
        )

    return {
        "summary_text": summary_text,
        "metrics": metrics,
        "badges": badges,
        "tags": ["builtin", POLLER_KIND],
        "action_hint": action_hint,
        "recent_items": recent_items,
    }


register_poller_handler(POLLER_KIND, poller_buglist_handler)
register_mounted_display_adapter(POLLER_KIND, build_buglist_watcher_display)
