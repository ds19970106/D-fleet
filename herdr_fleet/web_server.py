"""Localhost-only HTTP API & static HTML server for the Herdr Fleet web dashboard."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import base64
import gzip
import json
import mimetypes
from pathlib import Path
import re
import secrets
import subprocess
import threading
import time
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .config import FleetConfig, load_config, remove_repo_from_config, update_models_config, upsert_repo_in_config
from .contexts import (
    audit_contexts,
    build_planner_context_bundle,
    build_qa_context_bundle,
    build_reviewer_context_bundle,
    build_worker_context_bundle,
    delete_context,
    get_context,
    list_contexts,
    optimize_contexts,
    save_context,
)
from .token_monitor import collect_task_token_report, dismiss_token_alert, dismiss_token_alerts_batch
from .dashboard import collect_pools_and_profiles, format_digest
from .db import FleetDB, normalize_poller_id, utc_now
from .git_ops import inspect_task_repo_changes, sanitize_slug, summarize_task_repo_delivery
from .herdr_client import HerdrClient, activate_herdr_terminal_app
from .orchestrator import (
    archive_task_and_release_space,
    block_qa_design,
    cleanup_subtasks,
    close_followup_agent,
    correct_subtask,
    delete_task_and_resources,
    dismiss_subtask_alert,
    dispatch_ready,
    ensure_coordinator,
    extend_task,
    finish_planner,
    pause_task,
    publish_qa_design,
    read_agent_output,
    record_test_review,
    resolve_live_target,
    resume_stalled_agent,
    resume_task,
    run_auto_dispatch_tick,
    send_message_to_agent,
    set_task_priority,
    skip_qa_gate,
    spawn_followup_agent,
    spawn_merge_push_agent,
    spawn_qa_agent,
    spawn_test_reviewer,
    submit_task,
    submit_test_plan,
    sync_with_herdr,
)
from .poller_registry import (
    build_poller_detail_payload,
    build_pollers_api_payload,
    ensure_builtin_pollers_registered,
    get_poller_contract,
    get_poller_presets,
    upsert_poller_from_payload,
)
from .pollers import record_poller_heartbeat, run_due_pollers, run_poller_once
from .mounted_agents import (
    MAX_MOUNTED_PAYLOAD_BYTES,
    PayloadTooLargeError,
    build_mounted_agent_detail_payload,
    build_mounted_agents_payload,
    build_mounted_repair_task_spec,
    clear_mounted_agent_error,
    find_mounted_repair_tasks,
    heartbeat_mounted_agent,
    normalize_mounted_agent_id,
    register_mounted_agent,
    remove_mounted_agent,
    report_mounted_agent,
    set_mounted_agent_enabled,
)

MAX_UPLOAD_BYTES = 64 * 1024 * 1024  # 64 MB per file
MAX_ARTIFACT_PREVIEW_BYTES = 512 * 1024  # 512 KB preview cap
_HEX_HASH_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")


def _parse_bool_field(body: dict[str, Any], key: str, default: bool) -> bool:
    """Safely parse a JSON boolean field without coercing 'false'->True or null->False."""
    if key not in body or body[key] is None:
        return default
    val = body[key]
    if isinstance(val, bool):
        return val
    if isinstance(val, int) and val in (0, 1):
        return bool(val)
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("true", "1", "yes", "on"):
            return True
        if low in ("false", "0", "no", "off"):
            return False
    raise ValueError(f"Invalid boolean value for {key!r}: {val!r}")


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except Exception:
        return False


def _is_allowed_local_path(cfg: FleetConfig, candidate: Path) -> bool:
    allowed_roots = [cfg.state_dir, cfg.worktree_root, *(r.path for r in cfg.repos.values())]
    return any(_is_within(candidate, root) for root in allowed_roots)


def _qa_target_id(body: dict[str, Any]) -> str:
    """Resolve a QA control target from target_id with subtask_id/task_id aliases."""
    for key in ("target_id", "subtask_id", "task_id"):
        raw = body.get(key)
        if raw is None:
            continue
        value = str(raw).strip()
        if value:
            return value
    return ""


def _git_capture(repo_path: Path, args: list[str], timeout: float = 5.0) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_path), *args],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return proc.returncode, proc.stdout or ""
    except Exception:
        return 1, ""


def _git_ref_exists(repo_path: Path, ref: str) -> bool:
    if not ref:
        return False
    rc, _ = _git_capture(repo_path, ["rev-parse", "--verify", "--quiet", ref])
    return rc == 0


def _parse_query_int(qs: dict[str, list[str]], key: str, default: int, *, limit: int = 500) -> int:
    raw = (qs.get(key) or [str(default)])[0].strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{key} must be an integer") from exc
    if value < 1 or value > limit:
        raise ValueError(f"{key} must be between 1 and {limit}")
    return value


def build_task_results_payload(
    cfg: FleetConfig,
    task_id: str,
    herdr: HerdrClient | None = None,
    *,
    cached_task_view: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Collect a task's deliverables, git integration branch diffs, active follow-up, and subtask reports."""
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        task = db.get_task(task_id)
        if not task:
            raise ValueError(f"Task not found: {task_id}")
        subs = db.list_subtasks(task_id)
        vt: dict[str, Any] | None = cached_task_view
        if vt is None:
            # Never scan other tasks' git repos just to view one task's results
            view = sync_with_herdr(cfg, db, client, include_repo_changes=False)
            for item in view.tasks:
                if item["id"] == task_id:
                    vt = item
                    break

    active_followup = vt.get("active_followup") if vt else None
    active_merge_push = vt.get("active_merge_push") if vt else None
    unpushed_repos: set[str] = set()
    repo_branches: dict[str, str] = {}
    if vt and (vt.get("repo_delivery") is not None or vt.get("changed_repos")):
        unpushed_repos = set(vt.get("changed_repos") or [])
        rd = vt.get("repo_delivery") or {}
        repo_branches = dict(rd.get("repo_branches") or {})
    elif task.get("status") == "done" and any(s.get("subtask_kind", "task") == "task" for s in subs):
        try:
            rd = summarize_task_repo_delivery(
                cfg.repos,
                task_id,
                subs,
                task_created_at=str(task.get("created_at") or ""),
            )
            unpushed_repos = set(rd.get("unpushed_repos") or [])
            repo_branches = dict(rd.get("repo_branches") or {})
        except Exception:
            pass

    # Memoize git ref checks per (repo_name, ref) so 100+ artifacts don't re-spawn git rev-parse
    ref_exists_lock = threading.Lock()
    ref_exists_cache: dict[tuple[str, str], bool] = {}

    def _cached_ref_exists(repo_name: str, repo_path: Path, ref: str) -> bool:
        if not ref:
            return False
        key = (repo_name, ref)
        with ref_exists_lock:
            if key in ref_exists_cache:
                return ref_exists_cache[key]
        ok = _git_ref_exists(repo_path, ref)
        with ref_exists_lock:
            ref_exists_cache[key] = ok
        return ok

    # 1. Inspect per-repo integration branches and changed files (concurrently across repos)
    repo_jobs: list[tuple[str, str, str]] = []
    seen_repo_branches: set[tuple[str, str]] = set()
    for s in subs:
        repo_name = s["repo"]
        integ_branch = s.get("integration_branch") or f"fleet/{task_id.lower()}-integration"
        if repo_name not in cfg.repos or (repo_name, integ_branch) in seen_repo_branches:
            continue
        seen_repo_branches.add((repo_name, integ_branch))
        repo_jobs.append((repo_name, integ_branch, str(s.get("base_branch") or "")))

    def _inspect_one_repo(job: tuple[str, str, str]) -> tuple[dict[str, Any] | None, list[tuple[str, str, str]]]:
        repo_name, integ_branch, sub_base = job
        repo_cfg = cfg.repos[repo_name]
        if not repo_cfg.path.exists() or not _cached_ref_exists(repo_name, repo_cfg.path, integ_branch):
            return None, []
        base_ref = sub_base or repo_cfg.default_base
        if not _cached_ref_exists(repo_name, repo_cfg.path, base_ref):
            base_ref = (
                repo_cfg.default_base
                if _cached_ref_exists(repo_name, repo_cfg.path, repo_cfg.default_base)
                else "HEAD"
            )
        _, diff_stat = _git_capture(repo_cfg.path, ["diff", "--stat", f"{base_ref}..{integ_branch}"])
        _, name_status = _git_capture(repo_cfg.path, ["diff", "--name-status", f"{base_ref}..{integ_branch}"])
        _, log_out = _git_capture(repo_cfg.path, ["log", "--oneline", "-n", "12", f"{base_ref}..{integ_branch}"])

        changed: list[dict[str, str]] = []
        changed_files: list[tuple[str, str, str]] = []
        for ln in name_status.splitlines():
            parts = ln.split("\t")
            if len(parts) >= 2:
                st_code = parts[0].strip()
                rel = parts[-1].strip()
                changed.append({"status": st_code, "path": rel})
                if not st_code.startswith("D"):
                    changed_files.append((repo_name, integ_branch, rel))

        integ_entry = {
            "repo": repo_name,
            "repo_path": str(repo_cfg.path),
            "integration_branch": integ_branch,
            "base_branch": base_ref,
            "diff_stat": diff_stat.strip(),
            "changed_files": changed,
            "commits": [ln.strip() for ln in log_out.splitlines() if ln.strip()],
            "merge_cmd": f"git -C {repo_cfg.path} merge {integ_branch}",
            "already_pushed": (repo_name not in unpushed_repos) if task.get("status") == "done" else False,
            "landed_branch": repo_branches.get(repo_name, "") if task.get("status") == "done" else "",
        }
        return integ_entry, changed_files

    integrations: list[dict[str, Any]] = []
    git_changed_files: list[tuple[str, str, str]] = []  # (repo_name, branch, rel_path)
    if len(repo_jobs) > 1:
        with ThreadPoolExecutor(max_workers=min(4, len(repo_jobs))) as pool:
            repo_results = list(pool.map(_inspect_one_repo, repo_jobs))
    else:
        repo_results = [_inspect_one_repo(j) for j in repo_jobs]
    for integ_entry, cf_list in repo_results:
        if integ_entry is not None:
            integrations.append(integ_entry)
            git_changed_files.extend(cf_list)

    # 2. Collect deduplicated deliverable files from subtask artifacts + git integration branch
    deliverables: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    def _add_deliverable(
        *,
        display_path: str,
        repo_name: str,
        git_ref: str,
        subtask_id: str,
        abs_path: str = "",
        source: str = "git",
    ) -> None:
        name = Path(display_path).name
        dedup_key = f"{repo_name}:{display_path}" if not abs_path else f"abs:{abs_path}"
        if dedup_key in seen_keys:
            return
        seen_keys.add(dedup_key)
        lower = name.lower()
        is_primary = any(
            kw in lower for kw in ("proposal", "summary", "final", "overview", "synthesis", "report")
        ) or (abs_path and str(cfg.reports_dir) in abs_path)
        deliverables.append(
            {
                "name": name,
                "path": abs_path or display_path,
                "rel_path": "" if abs_path else display_path,
                "repo": repo_name,
                "ref": git_ref,
                "subtask_id": subtask_id,
                "source": source,
                "is_primary": bool(is_primary),
            }
        )

    # Subtask declared artifacts (reverse order so final synthesis subtask appears first)
    for s in reversed(subs):
        repo_name = s["repo"]
        integ_branch = s.get("integration_branch") or f"fleet/{task_id.lower()}-integration"
        wt_path = Path(s["worktree_path"]) if s.get("worktree_path") else None
        for raw_art in s.get("artifacts") or []:
            art = str(raw_art).strip()
            if not art or _HEX_HASH_RE.match(art):
                continue
            p = Path(art)
            if p.is_absolute():
                if p.exists() and p.is_file() and _is_allowed_local_path(cfg, p):
                    _add_deliverable(
                        display_path=str(p),
                        repo_name=repo_name,
                        git_ref="",
                        subtask_id=s["id"],
                        abs_path=str(p),
                        source="file",
                    )
            else:
                local_candidate = (wt_path / art) if wt_path else None
                if local_candidate and local_candidate.exists() and local_candidate.is_file():
                    _add_deliverable(
                        display_path=art,
                        repo_name=repo_name,
                        git_ref=integ_branch,
                        subtask_id=s["id"],
                        abs_path="",
                        source="file",
                    )
                elif repo_name in cfg.repos and _cached_ref_exists(repo_name, cfg.repos[repo_name].path, integ_branch):
                    _add_deliverable(
                        display_path=art,
                        repo_name=repo_name,
                        git_ref=integ_branch,
                        subtask_id=s["id"],
                        abs_path="",
                        source="git",
                    )

    # Also include any files changed in the integration branch not explicitly listed in artifacts
    for repo_name, integ_branch, rel in git_changed_files:
        _add_deliverable(
            display_path=rel,
            repo_name=repo_name,
            git_ref=integ_branch,
            subtask_id="",
            abs_path="",
            source="git",
        )

    # Also include preserved documents from archives/<task_id>/ (for archived tasks)
    arch_dir = cfg.archives_dir / task_id
    if arch_dir.exists():
        for arch_file in sorted(arch_dir.rglob("*")):
            if not arch_file.is_file():
                continue
            _add_deliverable(
                display_path=str(arch_file),
                repo_name=str(task.get("repo") or ""),
                git_ref="",
                subtask_id="",
                abs_path=str(arch_file),
                source="file",
            )

    # Sort: primary docs first, then markdown docs, then code files
    def _sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
        is_md = 0 if item["name"].lower().endswith(".md") else 1
        is_prop = 0 if "proposal" in item["name"].lower() else (1 if item["is_primary"] else 2)
        return (is_prop, is_md, item["name"].lower())

    deliverables.sort(key=_sort_key)

    return {
        "task": task,
        "subtasks": subs,
        "integrations": integrations,
        "deliverables": deliverables,
        "active_followup": active_followup,
        "active_merge_push": active_merge_push,
    }


def build_merge_push_info_payload(
    cfg: FleetConfig,
    task_id: str,
    herdr: HerdrClient | None = None,
    *,
    cached_task_view: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return changed repositories, selectable target branches, remotes, and active merge-push state for a task."""
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        task = db.get_task(task_id)
        if not task:
            raise ValueError(f"Task not found: {task_id}")
        subs = db.list_subtasks(task_id)
        vt = cached_task_view
        if vt is None:
            view = sync_with_herdr(cfg, db, client, include_repo_changes=False)
            for item in view.tasks:
                if item["id"] == task_id:
                    vt = item
                    break

    active_merge_pushes: list[dict[str, Any]] = list((vt or {}).get("active_merge_pushes") or [])

    repos = inspect_task_repo_changes(cfg.repos, task_id, subs, include_branches=True)
    active_by_repo = {a["repo"]: a for a in active_merge_pushes if a.get("repo")}
    for r in repos:
        r["active_agent"] = active_by_repo.get(r["repo"])

    history = [
        {
            "subtask_id": s["id"],
            "repo": s["repo"],
            "target_branch": s.get("base_branch") or "",
            "source_branch": s.get("integration_branch") or "",
            "status": s["status"],
            "summary": s.get("summary") or "",
            "finished_at": s.get("finished_at") or "",
            "agent_name": s.get("agent_name") or "",
        }
        for s in reversed(subs)
        if s.get("subtask_kind") == "merge_push"
    ]

    return {
        "ok": True,
        "task": task,
        "repos": repos,
        "active_merge_pushes": active_merge_pushes,
        "history": history,
    }


def read_task_artifact(
    cfg: FleetConfig,
    *,
    path: str,
    task_id: str = "",
    repo_name: str = "",
    git_ref: str = "",
) -> dict[str, Any]:
    """Safely read a task deliverable from disk or git integration branch."""
    if not path:
        raise ValueError("path is required")

    p = Path(path)
    # Case 1: Absolute path within allowed fleet directories
    if p.is_absolute():
        if not _is_allowed_local_path(cfg, p):
            raise ValueError("Access denied: path outside configured fleet directories")
        if not p.exists() or not p.is_file():
            raise FileNotFoundError(f"File not found: {path}")
        raw = p.read_bytes()
        truncated = len(raw) > MAX_ARTIFACT_PREVIEW_BYTES
        text = raw[:MAX_ARTIFACT_PREVIEW_BYTES].decode("utf-8", errors="replace")
        return {
            "ok": True,
            "name": p.name,
            "path": str(p),
            "source": "file",
            "size": len(raw),
            "truncated": truncated,
            "content": text,
        }

    # Case 2: Relative repo path -> prefer live worktree file if present, else git show from integration branch
    rel = path.lstrip("/")
    if ".." in Path(rel).parts:
        raise ValueError("Invalid relative path")

    if task_id:
        with FleetDB(cfg.db_path) as db:
            for s in reversed(db.list_subtasks(task_id)):
                if repo_name and s["repo"] != repo_name:
                    continue
                if s.get("worktree_path"):
                    cand = Path(s["worktree_path"]) / rel
                    if cand.exists() and cand.is_file() and _is_allowed_local_path(cfg, cand):
                        raw = cand.read_bytes()
                        truncated = len(raw) > MAX_ARTIFACT_PREVIEW_BYTES
                        return {
                            "ok": True,
                            "name": cand.name,
                            "path": str(cand),
                            "rel_path": rel,
                            "source": "file",
                            "size": len(raw),
                            "truncated": truncated,
                            "content": raw[:MAX_ARTIFACT_PREVIEW_BYTES].decode("utf-8", errors="replace"),
                        }

    if repo_name in cfg.repos:
        repo_path = cfg.repos[repo_name].path
        ref = git_ref or (f"fleet/{task_id.lower()}-integration" if task_id else "HEAD")
        rc, content = _git_capture(repo_path, ["show", f"{ref}:{rel}"], timeout=8.0)
        if rc == 0:
            raw_bytes = content.encode("utf-8")
            truncated = len(raw_bytes) > MAX_ARTIFACT_PREVIEW_BYTES
            return {
                "ok": True,
                "name": Path(rel).name,
                "path": f"{repo_name}@{ref}:{rel}",
                "rel_path": rel,
                "source": "git",
                "size": len(raw_bytes),
                "truncated": truncated,
                "content": raw_bytes[:MAX_ARTIFACT_PREVIEW_BYTES].decode("utf-8", errors="replace"),
            }

    raise FileNotFoundError(f"Deliverable not found locally or in git branch: {path}")


def resolve_artifact_local_path(
    cfg: FleetConfig,
    *,
    path: str = "",
    task_id: str = "",
    repo_name: str = "",
    git_ref: str = "",
    source: str = "",
) -> tuple[Path, bool]:
    """Resolve a deliverable or task summary to a concrete local file/directory path for Finder reveal.

    Returns (local_path, exported_from_git).
    """
    raw_path = (path or "").strip()

    # Summary view -> prefer archived SUMMARY.md if task was archived, else task report file, else reports directory
    if source == "summary" or (not raw_path and not repo_name):
        if task_id:
            arch_sum = cfg.archives_dir / task_id / "SUMMARY.md"
            if arch_sum.is_file():
                return arch_sum, False
            arch_dir = cfg.archives_dir / task_id
            if arch_dir.is_dir():
                return arch_dir, False
        cfg.reports_dir.mkdir(parents=True, exist_ok=True)
        if task_id:
            matches = sorted(cfg.reports_dir.glob(f"{task_id}*.md"))
            if matches:
                return matches[-1], False
        return cfg.reports_dir, False

    # Repo directory shortcut when no file path is given
    if not raw_path and repo_name in cfg.repos:
        repo_path = cfg.repos[repo_name].path
        if repo_path.exists():
            return repo_path, False
        raise FileNotFoundError(f"Repository path not found: {repo_path}")

    p = Path(raw_path)
    # Case 1: Absolute path within allowed fleet directories
    if p.is_absolute():
        if not _is_allowed_local_path(cfg, p):
            raise ValueError("Access denied: path outside configured fleet directories")
        if p.exists():
            return p, False
        if p.parent.exists() and _is_allowed_local_path(cfg, p.parent):
            return p.parent, False
        raise FileNotFoundError(f"File not found: {raw_path}")

    # Case 2: Relative path (block path traversal)
    rel = raw_path.lstrip("/")
    if ".." in Path(rel).parts:
        raise ValueError("Invalid relative path")

    # 2a. Prefer live subtask worktree file if still present
    if task_id:
        with FleetDB(cfg.db_path) as db:
            for s in reversed(db.list_subtasks(task_id)):
                if repo_name and s["repo"] != repo_name:
                    continue
                if s.get("worktree_path"):
                    cand = Path(s["worktree_path"]) / rel
                    if cand.exists() and _is_allowed_local_path(cfg, cand):
                        return cand, False

    # 2b. Check integration worktree checkout if present
    if repo_name in cfg.repos:
        ref = git_ref or (f"fleet/{task_id.lower()}-integration" if task_id else "HEAD")
        integ_wt = (
            cfg.worktree_root
            / "_integration"
            / sanitize_slug(repo_name, 24)
            / sanitize_slug(ref, 32)
        )
        integ_cand = integ_wt / rel
        if integ_cand.exists() and _is_allowed_local_path(cfg, integ_cand):
            return integ_cand, False

        # 2c. Materialize git integration branch file into state_dir/exports so Finder reveals the exact deliverable
        repo_path = cfg.repos[repo_name].path
        rc, content = _git_capture(repo_path, ["show", f"{ref}:{rel}"], timeout=8.0)
        if rc == 0:
            # If the exact file already exists on main repo with identical content, reveal it directly in repo
            main_cand = repo_path / rel
            if main_cand.exists() and main_cand.is_file():
                try:
                    if main_cand.read_text(encoding="utf-8", errors="replace") == content:
                        return main_cand, False
                except Exception:
                    pass
            export_dir = cfg.state_dir / "exports" / sanitize_slug(task_id or "misc", 24) / sanitize_slug(repo_name, 24)
            export_path = export_dir / rel
            if not _is_within(export_path, cfg.state_dir):
                raise ValueError("Invalid export target path")
            export_path.parent.mkdir(parents=True, exist_ok=True)
            export_path.write_text(content, encoding="utf-8")
            return export_path, True

        # 2d. Fallback to file in main repo checkout if it exists
        main_cand = repo_path / rel
        if main_cand.exists() and _is_allowed_local_path(cfg, main_cand):
            return main_cand, False

    raise FileNotFoundError(f"Deliverable not found on disk: {raw_path}")


def reveal_in_finder(target: Path) -> None:
    """Reveal a local file or open a local folder in macOS Finder."""
    cmd = ["open", "-R", str(target)] if target.is_file() else ["open", str(target)]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5.0)
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(f"Failed to open in Finder: {err or proc.returncode}")


def _safe_filename(raw_name: str) -> str:
    base = Path(unquote(raw_name or "attachment.bin")).name
    # Strip control chars and path separators while preserving CJK & extensions
    cleaned = re.sub(r"[\x00-\x1f/\\]+", "_", base).strip().lstrip(".")
    return cleaned[:160] or "attachment.bin"


def save_uploaded_file(state_dir: Path, filename: str, data: bytes, mime: str = "") -> dict[str, Any]:
    if len(data) > MAX_UPLOAD_BYTES:
        raise ValueError(f"File too large ({len(data)} bytes > {MAX_UPLOAD_BYTES} bytes limit)")
    safe_name = _safe_filename(filename)
    bucket = f"{time.strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(3)}"
    dest_dir = state_dir / "attachments" / bucket
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / safe_name
    dest.write_bytes(data)
    guessed_mime = mime or (mimetypes.guess_type(safe_name)[0] or "application/octet-stream")
    return {
        "ok": True,
        "path": str(dest),
        "name": safe_name,
        "size": len(data),
        "mime": guessed_mime,
    }

WEB_DIR = Path(__file__).resolve().parent.parent / "web"
DASHBOARD_HTML_PATH = WEB_DIR / "dashboard.html"


def build_state_payload(
    cfg: FleetConfig,
    herdr: HerdrClient | None = None,
    *,
    include_repo_changes: bool = True,
) -> dict[str, Any]:
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        view = sync_with_herdr(cfg, db, client, include_repo_changes=include_repo_changes)
        digest_md = format_digest(db)
        events = db.recent_events(limit=40)
        auth_pools, profiles = collect_pools_and_profiles(cfg, db, view)
        pollers_payload, poller_summary = build_pollers_api_payload(db)
        mounted_agents_payload, mounted_summary = build_mounted_agents_payload(db)

    host_res = None
    if view.host_resources:
        host_res = {
            **asdict(view.host_resources),
            "load_per_core": round(view.host_resources.load_per_core, 2),
            "summary": view.host_resources.summary_line(),
            "thresholds": asdict(cfg.guard),
        }

    repos = [
        {
            "name": name,
            "path": str(r.path),
            "exists": r.path.exists(),
            "default_base": r.default_base,
            "agents_md": r.agents_md,
            "repo_check_cmd": r.repo_check_cmd,
            "build_hint": r.build_hint,
            "env": dict(r.env),
        }
        for name, r in cfg.repos.items()
    ]

    slim_tasks: list[dict[str, Any]] = []
    for t in view.tasks:
        slim_subs = [
            {k: v for k, v in s.items() if k != "prompt"}
            for s in (t.get("subtasks") or [])
        ]
        slim_tasks.append({**t, "subtasks": slim_subs})

    token_report = collect_task_token_report(cfg, tasks=slim_tasks)
    token_by_task = token_report.get("by_task") or {}
    for t in slim_tasks:
        tu = token_by_task.get(t["id"])
        if tu:
            t["token_usage"] = {k: v for k, v in tu.items() if k != "agents"}

    return {
        "herdr_connected": view.herdr_connected,
        "summary": {
            "total_agents": view.total_agents,
            "task_agents": view.task_agents,
            "mounted_agents": view.mounted_agents,
            "standing_agents": view.standing_agents,
            "working": view.working,
            "idle": view.idle,
            "blocked": view.blocked,
            "done": view.done,
            "unknown": view.unknown,
            "max_active_agents": view.max_active_agents,
            "active_tasks": sum(
                1
                for t in view.tasks
                if t["status"] not in ("done", "cancelled", "paused", "deleting", "archived", "archiving")
                or t.get("display_status")
                in ("followup_working", "followup_idle", "followup_blocked", "merging_push", "merge_push_blocked")
            ),
            "total_tasks": len(view.tasks),
        },
        "host_resources": host_res,
        "by_model": view.by_model,
        "auth_pools": auth_pools,
        "tasks": slim_tasks,
        "agents": view.agents,
        "alerts": view.alerts,
        "token_alerts": token_report.get("alerts") or [],
        "token_summary": token_report.get("summary") or {},
        "unmanaged_count": len(view.unmanaged_agents),
        "digest": digest_md,
        "events": events,
        "repos": repos,
        "profiles": profiles,
        "fleet_roles": {
            "coordinator_profile": cfg.coordinator_profile,
            "planner_profile": cfg.planner_profile,
            "simple_planner_profile": cfg.simple_planner_profile,
            "reviewer_profile": cfg.reviewer_profile,
        },
        "pollers": pollers_payload,
        "poller_summary": poller_summary,
        "poller_presets": get_poller_presets(),
        "mounted_agents": mounted_agents_payload,
        "mounted_summary": mounted_summary,
        "mounted_repair_tasks": find_mounted_repair_tasks(slim_tasks, events=events),
    }


class LaunchQueueManager:
    """Non-blocking background launch queue for interactive agent spawns (e.g. follow-up chats)."""

    def __init__(
        self,
        cfg: FleetConfig,
        client: Any,
        *,
        on_change=None,
    ) -> None:
        self.cfg = cfg
        self.client = client
        self._on_change = on_change
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._items: dict[str, dict[str, Any]] = {}
        self._seq = 0
        self._version = 0
        self._worker_started = False

    def version(self) -> int:
        with self._lock:
            return self._version

    def _notify_change(self) -> None:
        with self._lock:
            self._version += 1
        if self._on_change:
            try:
                self._on_change()
            except Exception:
                pass

    def _ensure_worker_locked(self) -> None:
        if self._worker_started:
            return
        self._worker_started = True
        th = threading.Thread(target=self._worker_loop, name="fleet-launch-queue", daemon=True)
        th.start()

    @staticmethod
    def _public_item(item: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": item["id"],
            "kind": item["kind"],
            "task_id": item["task_id"],
            "task_title": item["task_title"],
            "label": item["label"],
            "detail": item["detail"],
            "profile": item["profile"],
            "repo": item["repo"],
            "status": item["status"],
            "error": item["error"],
            "attempts": item["attempts"],
            "created_at": item["created_at"],
            "updated_at": item["updated_at"],
        }

    def list_items(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                self._public_item(it)
                for it in self._items.values()
                if not it.get("cancelled") and it["status"] in ("queued", "launching", "failed")
            ]

    def enqueue_followup(
        self,
        *,
        task_id: str,
        task_title: str,
        params: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        now = utc_now()
        doc_name = str(params.get("deliverable_name") or "").strip()
        question = str(params.get("question") or "").strip()
        detail = (
            (question[:80] + ("…" if len(question) > 80 else ""))
            if question
            else (doc_name or "整任务全量上下文")
        )
        profile = str(params.get("profile_name") or self.cfg.coordinator_profile or "").strip()
        repo = str(params.get("repo_name") or "").strip()

        with self._lock:
            # Reuse existing queued/launching entry for the same task
            for it in self._items.values():
                if (
                    it["kind"] == "followup"
                    and it["task_id"] == task_id
                    and not it.get("cancelled")
                    and it["status"] in ("queued", "launching")
                ):
                    return self._public_item(it), True

            # Replace previous failed entry for the same task with a fresh retry
            for it in self._items.values():
                if (
                    it["kind"] == "followup"
                    and it["task_id"] == task_id
                    and not it.get("cancelled")
                    and it["status"] == "failed"
                ):
                    it["params"] = dict(params)
                    it["detail"] = detail
                    it["profile"] = profile
                    it["repo"] = repo
                    it["status"] = "queued"
                    it["error"] = ""
                    it["attempts"] += 1
                    it["updated_at"] = now
                    self._ensure_worker_locked()
                    self._cond.notify_all()
                    pub = self._public_item(it)
                    break
            else:
                self._seq += 1
                item_id = f"lq-{self._seq}"
                it = {
                    "id": item_id,
                    "kind": "followup",
                    "task_id": task_id,
                    "task_title": task_title,
                    "label": f"继续对话 · {task_id}",
                    "detail": detail,
                    "profile": profile,
                    "repo": repo,
                    "status": "queued",
                    "error": "",
                    "attempts": 1,
                    "created_at": now,
                    "updated_at": now,
                    "cancelled": False,
                    "params": dict(params),
                }
                self._items[item_id] = it
                self._ensure_worker_locked()
                self._cond.notify_all()
                pub = self._public_item(it)

        self._notify_change()
        return pub, False

    def enqueue_merge_push(
        self,
        *,
        task_id: str,
        task_title: str,
        params: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        now = utc_now()
        raw_targets = params.get("targets")
        targets = raw_targets if isinstance(raw_targets, list) else []
        repo_names: list[str] = []
        target_parts: list[str] = []
        for t in targets:
            if not isinstance(t, dict):
                continue
            rn = str(t.get("repo") or "").strip()
            tb = str(t.get("target_branch") or "main").strip()
            if rn:
                repo_names.append(rn)
                target_parts.append(f"{rn} → {tb}")
        if not target_parts:
            rn = str(params.get("repo_name") or "").strip()
            tb = str(params.get("target_branch") or "main").strip()
            if rn:
                repo_names.append(rn)
                target_parts.append(f"{rn} → {tb}")
            else:
                target_parts.append(f"→ {tb}")
        repo_str = ", ".join(dict.fromkeys(repo_names))
        note = str(params.get("note") or "").strip()
        detail = "、".join(target_parts)
        if note:
            detail += f" · {note[:50]}{'…' if len(note) > 50 else ''}"
        profile = str(params.get("profile_name") or self.cfg.coordinator_profile or "gemini").strip()

        with self._lock:
            # Reuse existing queued/launching merge-push entry for the same task & repo set
            for it in self._items.values():
                if (
                    it["kind"] == "merge_push"
                    and it["task_id"] == task_id
                    and it["repo"] == repo_str
                    and not it.get("cancelled")
                    and it["status"] in ("queued", "launching")
                ):
                    return self._public_item(it), True

            # Replace previous failed merge-push entry for the same task with a fresh retry
            for it in self._items.values():
                if (
                    it["kind"] == "merge_push"
                    and it["task_id"] == task_id
                    and not it.get("cancelled")
                    and it["status"] == "failed"
                ):
                    it["params"] = dict(params)
                    it["detail"] = detail
                    it["profile"] = profile
                    it["repo"] = repo_str
                    it["status"] = "queued"
                    it["error"] = ""
                    it["attempts"] += 1
                    it["updated_at"] = now
                    self._ensure_worker_locked()
                    self._cond.notify_all()
                    pub = self._public_item(it)
                    break
            else:
                self._seq += 1
                item_id = f"lq-{self._seq}"
                it = {
                    "id": item_id,
                    "kind": "merge_push",
                    "task_id": task_id,
                    "task_title": task_title,
                    "label": f"合并推送 · {task_id}",
                    "detail": detail,
                    "profile": profile,
                    "repo": repo_str,
                    "status": "queued",
                    "error": "",
                    "attempts": 1,
                    "created_at": now,
                    "updated_at": now,
                    "cancelled": False,
                    "params": dict(params),
                }
                self._items[item_id] = it
                self._ensure_worker_locked()
                self._cond.notify_all()
                pub = self._public_item(it)

        self._notify_change()
        return pub, False

    def retry(self, item_id: str) -> dict[str, Any]:
        with self._lock:
            it = self._items.get(item_id)
            if not it or it.get("cancelled"):
                raise ValueError(f"Launch queue item not found: {item_id}")
            if it["status"] == "launching":
                return self._public_item(it)
            it["status"] = "queued"
            it["error"] = ""
            it["attempts"] += 1
            it["updated_at"] = utc_now()
            self._ensure_worker_locked()
            self._cond.notify_all()
            pub = self._public_item(it)
        self._notify_change()
        return pub

    def delete(self, item_id: str) -> dict[str, Any]:
        with self._lock:
            it = self._items.get(item_id)
            if not it:
                raise ValueError(f"Launch queue item not found: {item_id}")
            prev_status = it["status"]
            if prev_status == "launching":
                it["cancelled"] = True
                it["updated_at"] = utc_now()
            else:
                self._items.pop(item_id, None)
        self._notify_change()
        return {"deleted": item_id, "previous_status": prev_status}

    def _worker_loop(self) -> None:
        while True:
            item_id: str | None = None
            item_kind = "followup"
            params: dict[str, Any] | None = None
            task_id = ""
            with self._lock:
                while True:
                    next_item = next(
                        (
                            it
                            for it in self._items.values()
                            if not it.get("cancelled") and it["status"] == "queued"
                        ),
                        None,
                    )
                    if next_item is not None:
                        next_item["status"] = "launching"
                        next_item["error"] = ""
                        next_item["updated_at"] = utc_now()
                        item_id = next_item["id"]
                        item_kind = str(next_item.get("kind") or "followup")
                        task_id = next_item["task_id"]
                        params = dict(next_item["params"])
                        break
                    self._cond.wait(timeout=5.0)
            self._notify_change()

            if item_id is None or params is None:
                continue
            try:
                want_focus = bool(params.get("focus", True))
                if item_kind == "merge_push":
                    with FleetDB(self.cfg.db_path) as db:
                        res = spawn_merge_push_agent(
                            self.cfg,
                            db,
                            self.client,
                            task_id,
                            targets=params.get("targets") if isinstance(params.get("targets"), list) else None,
                            repo_name=str(params.get("repo_name") or ""),
                            target_branch=str(params.get("target_branch") or ""),
                            remote=str(params.get("remote") or ""),
                            source_branch=str(params.get("source_branch") or ""),
                            profile_name=str(params.get("profile_name") or ""),
                            note=str(params.get("note") or ""),
                            focus=want_focus,
                        )
                    with self._lock:
                        cur = self._items.pop(item_id, None)
                        was_cancelled = bool(cur and cur.get("cancelled"))
                    if was_cancelled:
                        for launched_item in res.get("launched") or []:
                            try:
                                if launched_item.get("tab_id"):
                                    self.client.tab_close(str(launched_item["tab_id"]))
                                if launched_item.get("subtask_id"):
                                    with FleetDB(self.cfg.db_path) as db:
                                        db.update_subtask(
                                            str(launched_item["subtask_id"]),
                                            status="cancelled",
                                            summary="用户在拉起队列中取消了该合并推送",
                                        )
                            except Exception:
                                pass
                    elif want_focus and isinstance(self.client, HerdrClient):
                        try:
                            activate_herdr_terminal_app()
                        except Exception:
                            pass
                else:
                    with FleetDB(self.cfg.db_path) as db:
                        res = spawn_followup_agent(
                            self.cfg,
                            db,
                            self.client,
                            task_id,
                            deliverable_path=str(params.get("deliverable_path") or ""),
                            deliverable_name=str(params.get("deliverable_name") or ""),
                            repo_name=str(params.get("repo_name") or ""),
                            git_ref=str(params.get("git_ref") or ""),
                            profile_name=str(params.get("profile_name") or ""),
                            question=str(params.get("question") or ""),
                            attachments=list(params.get("attachments") or []),
                            focus=want_focus,
                        )
                    with self._lock:
                        cur = self._items.pop(item_id, None)
                        was_cancelled = bool(cur and cur.get("cancelled"))
                    if was_cancelled and not res.get("reused") and res.get("subtask_id"):
                        try:
                            with FleetDB(self.cfg.db_path) as db:
                                close_followup_agent(
                                    self.cfg,
                                    db,
                                    self.client,
                                    str(res["subtask_id"]),
                                    summary="用户在拉起队列中取消了该衍生对话",
                                )
                        except Exception:
                            pass
                    elif not was_cancelled and want_focus and isinstance(self.client, HerdrClient):
                        try:
                            activate_herdr_terminal_app()
                        except Exception:
                            pass
            except Exception as exc:
                err_msg = str(exc).strip() or exc.__class__.__name__
                with self._lock:
                    cur = self._items.get(item_id)
                    if cur:
                        if cur.get("cancelled"):
                            self._items.pop(item_id, None)
                        else:
                            cur["status"] = "failed"
                            cur["error"] = err_msg[:300]
                            cur["updated_at"] = utc_now()
                try:
                    ev_kind = "merge_push_launch_failed" if item_kind == "merge_push" else "followup_launch_failed"
                    ev_label = "merge-push" if item_kind == "merge_push" else "follow-up"
                    with FleetDB(self.cfg.db_path) as db:
                        db.add_event(
                            ev_kind,
                            f"Async {ev_label} launch failed for {task_id}: {err_msg[:200]}",
                            task_id=task_id,
                        )
                except Exception:
                    pass
            finally:
                self._notify_change()


class FleetHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64


def _config_file_signature(path: Path) -> tuple[int, int, int] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return (int(st.st_mtime_ns), int(st.st_size), int(getattr(st, "st_ino", 0)))


def make_handler(cfg: FleetConfig, herdr: HerdrClient | None = None):
    client = herdr or HerdrClient()
    use_state_cache = isinstance(client, HerdrClient)
    state_lock = threading.Lock()
    state_cond = threading.Condition(state_lock)
    state_cache: dict[str, Any] = {
        "payload": None,
        "ts": 0.0,
        "seq": 0,
        "refreshing": False,
        "dirty": True,
        "stale": False,
        "invalidations": 0,
        "worker_started": False,
        "encoded_key": None,
        "raw_bytes": b"",
        "gzip_bytes": b"",
    }
    state_ttl_sec = 2.5

    delete_lock = threading.Lock()
    deleting_tasks: set[str] = set()
    delete_errors: dict[str, str] = {}
    delete_ver = {"v": 0}
    archive_lock = threading.Lock()
    archiving_tasks: set[str] = set()
    archive_results: dict[str, dict[str, Any]] = {}
    archive_ver = {"v": 0}

    def _delete_errors_snapshot() -> tuple[int, dict[str, str]]:
        with delete_lock:
            return int(delete_ver["v"]), dict(delete_errors)

    def _archive_results_snapshot() -> tuple[int, dict[str, dict[str, Any]]]:
        with archive_lock:
            return int(archive_ver["v"]), dict(archive_results)

    def _encode_snapshot(
        payload: dict[str, Any],
        lq_items: list[dict[str, Any]],
        del_errs: dict[str, str] | None = None,
        arch_res: dict[str, dict[str, Any]] | None = None,
    ) -> tuple[bytes, bytes]:
        body_obj = {
            **payload,
            "launch_queue": lq_items,
            "delete_errors": del_errs or {},
            "archive_results": arch_res or {},
        }
        raw = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
        gz = gzip.compress(raw, compresslevel=1) if len(raw) >= 2048 else b""
        return raw, gz

    def _store_snapshot(
        fresh: dict[str, Any],
        *,
        only_if_empty: bool = False,
        generation: int | None = None,
    ) -> None:
        fresh = {**fresh, "generated_at": round(time.time(), 3)}
        lq_ver = launch_queue.version()
        lq_items = launch_queue.list_items()
        d_ver, d_errs = _delete_errors_snapshot()
        a_ver, a_res = _archive_results_snapshot()
        raw, gz = _encode_snapshot(fresh, lq_items, d_errs, a_res)
        with state_cond:
            if only_if_empty and state_cache["payload"] is not None:
                return
            state_cache["payload"] = fresh
            state_cache["ts"] = time.monotonic()
            state_cache["seq"] += 1
            state_cache["stale"] = (
                generation is not None and generation != int(state_cache["invalidations"])
            )
            state_cache["encoded_key"] = (int(state_cache["seq"]), lq_ver, d_ver, a_ver)
            state_cache["raw_bytes"] = raw
            state_cache["gzip_bytes"] = gz
            state_cond.notify_all()

    def _state_refresh_loop() -> None:
        # Fast cold-start warmup without git repo scans so first HTTP request never stalls
        try:
            quick = build_state_payload(cfg, client, include_repo_changes=False)
            _store_snapshot(quick, only_if_empty=True)
        except Exception:
            pass

        while True:
            with state_cond:
                state_cache["refreshing"] = True
                state_cache["dirty"] = False
                generation = int(state_cache["invalidations"])
            t0 = time.monotonic()
            try:
                fresh = build_state_payload(cfg, client, include_repo_changes=True)
                _store_snapshot(fresh, generation=generation)
                with state_cond:
                    state_cache["refreshing"] = False
                    if generation != int(state_cache["invalidations"]):
                        state_cache["dirty"] = True
                    state_cond.notify_all()
            except Exception:
                with state_cond:
                    state_cache["refreshing"] = False
                    state_cond.notify_all()
            build_dt = time.monotonic() - t0
            # Adaptive backoff under heavy host CPU load so refresher doesn't spin back-to-back
            wait_sec = max(state_ttl_sec, min(10.0, build_dt * 1.5))

            with state_cond:
                if not state_cache["dirty"]:
                    state_cond.wait(timeout=wait_sec)

    def _ensure_state_worker() -> None:
        if not use_state_cache:
            return
        with state_cond:
            if not state_cache["worker_started"]:
                state_cache["worker_started"] = True
                th = threading.Thread(target=_state_refresh_loop, name="fleet-state-refresher", daemon=True)
                th.start()

    results_cache_lock = threading.Lock()
    results_cache: dict[str, tuple[float, str, dict[str, Any]]] = {}  # task_id -> (ts, updated_at, payload)

    def _get_cached_task_view(task_id: str) -> dict[str, Any] | None:
        if not use_state_cache:
            return None
        with state_cond:
            payload = state_cache.get("payload")
        if not payload:
            return None
        for t in payload.get("tasks") or []:
            if t.get("id") == task_id:
                return t
        return None

    def _invalidate_state_cache() -> None:
        with results_cache_lock:
            results_cache.clear()
        with state_cond:
            state_cache["ts"] = 0.0
            state_cache["dirty"] = True
            state_cache["stale"] = True
            state_cache["invalidations"] += 1
            state_cond.notify_all()

    models_config_lock = threading.Lock()
    config_signature = {"value": _config_file_signature(cfg.config_path)}

    def _refresh_models_config_if_changed() -> bool:
        """Hot-reload model routing config when an external CLI atomically replaced config.toml.

        The stat signature keeps unchanged polling requests free of TOML parsing. A changed file is
        fully validated by load_config before any field on the live cfg is touched, so a bad or
        transiently unreadable file leaves the running server on its last known-good config. The
        same lock serializes model saves so a stale snapshot can never publish after a newer save.
        """
        signature = _config_file_signature(cfg.config_path)
        if signature is None or signature == config_signature["value"]:
            return False
        with models_config_lock:
            # Re-stat under the lock: a save or external replace may have landed since the fast check.
            signature = _config_file_signature(cfg.config_path)
            if signature is None or signature == config_signature["value"]:
                return False
            try:
                fresh = load_config(cfg.config_path, cfg.state_dir)
            except OSError:
                # Transient read failure: keep the last good signature so the next request retries.
                return False
            except Exception:
                # Invalid content: remember the attempted file so unchanged bad config is not reparsed.
                config_signature["value"] = signature
                return False
            if _config_file_signature(cfg.config_path) != signature:
                # The file changed while parsing; discard this snapshot and retry on the next request.
                return False
            cfg.profiles = fresh.profiles
            cfg.auth_pools = fresh.auth_pools
            cfg.coordinator_profile = fresh.coordinator_profile
            cfg.planner_profile = fresh.planner_profile
            cfg.simple_planner_profile = fresh.simple_planner_profile
            cfg.reviewer_profile = fresh.reviewer_profile
            cfg.qa_profile = fresh.qa_profile
            config_signature["value"] = signature
        _invalidate_state_cache()
        return True

    launch_queue = LaunchQueueManager(cfg, client, on_change=_invalidate_state_cache)
    _ensure_state_worker()

    def _get_state_bytes_fast(force: bool = False) -> tuple[bytes, bytes, float, bool]:
        if not use_state_cache:
            payload = build_state_payload(cfg, client)
            payload["generated_at"] = round(time.time(), 3)
            _, d_errs = _delete_errors_snapshot()
            _, a_res = _archive_results_snapshot()
            raw, gz = _encode_snapshot(payload, launch_queue.list_items(), d_errs, a_res)
            return raw, gz, 0.0, False

        _ensure_state_worker()
        with state_cond:
            cached_payload = state_cache["payload"]
            cur_seq = int(state_cache["seq"])
            cached_age = time.monotonic() - float(state_cache["ts"]) if cached_payload is not None else 999.0
            is_stale = bool(state_cache.get("stale"))

            if force or cached_payload is None or cached_age >= state_ttl_sec:
                state_cache["dirty"] = True
                state_cond.notify_all()

            # Wait for the next rebuild when explicitly forced, cold-starting, or after a
            # write invalidated the cache (prevents serving stale poller/task state).
            if force or cached_payload is None or is_stale:
                wait_cap = 1.2 if cached_payload is not None else 4.0
                deadline = time.monotonic() + wait_cap
                while state_cache["seq"] == cur_seq or bool(state_cache.get("stale")):
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        break
                    state_cond.wait(timeout=rem)

            best = state_cache["payload"]
            best_seq = int(state_cache["seq"])
            best_age = max(0.0, time.monotonic() - float(state_cache["ts"])) if best is not None else 0.0
            is_ref = bool(state_cache["refreshing"])
            enc_key = state_cache["encoded_key"]
            raw_bytes = state_cache["raw_bytes"]
            gzip_bytes = state_cache["gzip_bytes"]

        if best is not None:
            lq_ver = launch_queue.version()
            d_ver, d_errs = _delete_errors_snapshot()
            a_ver, a_res = _archive_results_snapshot()
            if enc_key == (best_seq, lq_ver, d_ver, a_ver) and raw_bytes:
                return raw_bytes, gzip_bytes, round(best_age, 1), is_ref
            # Launch queue / delete / archive state changed since last encode -> re-encode once and cache
            new_raw, new_gz = _encode_snapshot(best, launch_queue.list_items(), d_errs, a_res)
            with state_cond:
                if int(state_cache["seq"]) == best_seq:
                    state_cache["encoded_key"] = (best_seq, lq_ver, d_ver, a_ver)
                    state_cache["raw_bytes"] = new_raw
                    state_cache["gzip_bytes"] = new_gz
            return new_raw, new_gz, round(best_age, 1), is_ref

        # Ultimate fallback if cold warmup hasn't finished within 4s
        quick_fb = build_state_payload(cfg, client, include_repo_changes=False)
        quick_fb["generated_at"] = round(time.time(), 3)
        _, d_errs = _delete_errors_snapshot()
        _, a_res = _archive_results_snapshot()
        raw, gz = _encode_snapshot(quick_fb, launch_queue.list_items(), d_errs, a_res)
        return raw, gz, 0.0, True

    class FleetHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            # Keep server stdout quiet unless debugging
            pass

        def _send_cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Filename, X-Mime-Type")
            self.send_header("Access-Control-Expose-Headers", "X-State-Age, X-State-Refreshing")

        def _should_gzip(self, body_len: int) -> bool:
            if body_len < 2048:
                return False
            ae = (self.headers.get("Accept-Encoding") or "").lower()
            return "gzip" in ae

        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            use_gzip = self._should_gzip(len(body))
            if use_gzip:
                body = gzip.compress(body, compresslevel=1)
            try:
                self.send_response(status)
                self._send_cors()
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                if use_gzip:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass

        def _send_preencoded_json(
            self,
            raw_bytes: bytes,
            gzip_bytes: bytes,
            *,
            extra_headers: dict[str, str] | None = None,
            status: int = HTTPStatus.OK,
        ) -> None:
            use_gzip = bool(gzip_bytes) and self._should_gzip(len(raw_bytes))
            body = gzip_bytes if use_gzip else raw_bytes
            try:
                self.send_response(status)
                self._send_cors()
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                if extra_headers:
                    for hk, hv in extra_headers.items():
                        self.send_header(hk, hv)
                if use_gzip:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass

        def _send_html(self, path: Path) -> None:
            if not path.exists():
                self._send_json({"error": f"HTML file missing: {path}"}, status=HTTPStatus.NOT_FOUND)
                return
            body = path.read_bytes()
            use_gzip = self._should_gzip(len(body))
            if use_gzip:
                body = gzip.compress(body, compresslevel=1)
            try:
                self.send_response(HTTPStatus.OK)
                self._send_cors()
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                if use_gzip:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                val = json.loads(raw.decode("utf-8"))
                return val if isinstance(val, dict) else {}
            except Exception:
                return {}

        def _read_mounted_json_body(self) -> dict[str, Any]:
            """Read a mounted-agent JSON body with a hard byte cap (413 before any DB write)."""
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                raise ValueError("Empty request body")
            if length > MAX_MOUNTED_PAYLOAD_BYTES:
                # Fail-closed before parsing/persisting. Drain the advertised body only to keep
                # the keep-alive socket well-formed; it is never decoded or stored.
                remaining = length
                while remaining > 0:
                    chunk = self.rfile.read(min(65536, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                raise PayloadTooLargeError(
                    f"Mounted agent payload size {length} bytes exceeds limit of "
                    f"{MAX_MOUNTED_PAYLOAD_BYTES} bytes"
                )
            raw = self.rfile.read(length)
            try:
                val = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                raise ValueError(f"Invalid JSON body: {exc}") from exc
            if not isinstance(val, dict):
                raise ValueError("Request body must be a JSON object")
            return val

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self._send_cors()
            self.end_headers()

        def do_GET(self) -> None:
            _refresh_models_config_if_changed()
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/dashboard.html", "/index.html"):
                self._send_html(DASHBOARD_HTML_PATH)
                return
            if parsed.path == "/favicon.ico":
                self.send_response(HTTPStatus.NO_CONTENT)
                self._send_cors()
                self.end_headers()
                return
            if parsed.path == "/api/health":
                self._send_json({"ok": True})
                return
            if parsed.path == "/api/contexts":
                qs = parse_qs(parsed.query)
                layer = (qs.get("layer") or [""])[0].strip() or None
                try:
                    docs = list_contexts(cfg.contexts_dir, include_disabled=True, layer=layer)
                    self._send_json(
                        {
                            "ok": True,
                            "contexts_dir": str(cfg.contexts_dir),
                            "contexts": [d.to_dict() for d in docs],
                            "repos": list(cfg.repos.keys()),
                        }
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/context":
                qs = parse_qs(parsed.query)
                cid = (qs.get("id") or [""])[0].strip()
                if not cid:
                    self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                doc = get_context(cfg.contexts_dir, cid)
                if not doc:
                    self._send_json({"error": f"Context not found: {cid}"}, status=HTTPStatus.NOT_FOUND)
                    return
                self._send_json({"ok": True, "context": doc.to_dict()})
                return
            if parsed.path == "/api/context/audit":
                try:
                    report = audit_contexts(cfg.contexts_dir)
                    self._send_json({"ok": True, "audit": report})
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/tokens":
                qs = parse_qs(parsed.query)
                tid = (qs.get("task") or [""])[0].strip().upper()
                refresh = (qs.get("refresh") or [""])[0].strip().lower() in ("1", "true", "yes")
                try:
                    with FleetDB(cfg.db_path) as db:
                        db_tasks = db.list_tasks()
                    rep = collect_task_token_report(cfg, tasks=db_tasks, force_refresh=refresh)
                    if tid:
                        task_tok = (rep.get("by_task") or {}).get(tid)
                        if not task_tok:
                            self._send_json({"ok": True, "task_id": tid, "token_usage": None, "summary": rep["summary"]})
                            return
                        self._send_json({"ok": True, "task_id": tid, "token_usage": task_tok, "summary": rep["summary"]})
                        return
                    self._send_json({"ok": True, **rep})
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/models/config":
                try:
                    with FleetDB(cfg.db_path) as db:
                        auth_pools, profiles = collect_pools_and_profiles(cfg, db)
                    self._send_json(
                        {
                            "ok": True,
                            "fleet_roles": {
                                "coordinator_profile": cfg.coordinator_profile,
                                "planner_profile": cfg.planner_profile,
                                "simple_planner_profile": cfg.simple_planner_profile,
                                "reviewer_profile": cfg.reviewer_profile,
                            },
                            "auth_pools": auth_pools,
                            "profiles": profiles,
                        }
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/state":
                qs = parse_qs(parsed.query)
                force = (qs.get("force") or [""])[0] in ("1", "true")
                try:
                    raw_b, gz_b, age_sec, is_ref = _get_state_bytes_fast(force=force)
                    self._send_preencoded_json(
                        raw_b,
                        gz_b,
                        extra_headers={
                            "X-State-Age": str(age_sec),
                            "X-State-Refreshing": "1" if is_ref else "0",
                        },
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/pollers":
                try:
                    with FleetDB(cfg.db_path) as db:
                        pollers, summary = build_pollers_api_payload(db)
                    self._send_json(
                        {
                            "ok": True,
                            "pollers": pollers,
                            "summary": summary,
                            "presets": get_poller_presets(),
                        }
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/poller/detail":
                qs = parse_qs(parsed.query)
                poller_id = (qs.get("id") or [""])[0].strip()
                if not poller_id:
                    self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    runs_limit = _parse_query_int(qs, "runs_limit", 30)
                    findings_limit = _parse_query_int(qs, "findings_limit", 50)
                    with FleetDB(cfg.db_path) as db:
                        payload = build_poller_detail_payload(
                            db,
                            poller_id,
                            runs_limit=runs_limit,
                            findings_limit=findings_limit,
                        )
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                    return
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                    return
                if payload is None:
                    self._send_json({"error": f"Poller not found: {poller_id}"}, status=HTTPStatus.NOT_FOUND)
                    return
                self._send_json(payload)
                return
            if parsed.path == "/api/mounted-agents":
                try:
                    with FleetDB(cfg.db_path) as db:
                        agents, summary = build_mounted_agents_payload(db)
                    self._send_json(
                        {
                            "ok": True,
                            "agents": agents,
                            "summary": summary,
                            "presets": get_poller_presets(),
                        }
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/mounted-agent/detail":
                qs = parse_qs(parsed.query)
                agent_id = (qs.get("id") or [""])[0].strip()
                if not agent_id:
                    self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    items_limit = _parse_query_int(qs, "items_limit", 50)
                    runs_limit = _parse_query_int(qs, "runs_limit", 30)
                    with FleetDB(cfg.db_path) as db:
                        payload = build_mounted_agent_detail_payload(
                            db,
                            agent_id,
                            items_limit=items_limit,
                            runs_limit=runs_limit,
                        )
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                    return
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                    return
                if payload is None:
                    self._send_json(
                        {"error": f"Mounted agent not found: {agent_id}"},
                        status=HTTPStatus.NOT_FOUND,
                    )
                    return
                self._send_json(payload)
                return
            if parsed.path == "/api/task/results":
                qs = parse_qs(parsed.query)
                task_id = (qs.get("task_id") or [""])[0].strip()
                if not task_id:
                    self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    cached_tv = _get_cached_task_view(task_id)
                    tv_updated = str((cached_tv or {}).get("updated_at") or "")
                    now_m = time.monotonic()
                    if use_state_cache and cached_tv is not None:
                        with results_cache_lock:
                            hit = results_cache.get(task_id)
                            if hit and (now_m - hit[0]) < 20.0 and hit[1] == tv_updated:
                                self._send_json(hit[2])
                                return
                    payload = build_task_results_payload(
                        cfg,
                        task_id,
                        herdr=client,
                        cached_task_view=cached_tv,
                    )
                    if use_state_cache:
                        with results_cache_lock:
                            results_cache[task_id] = (
                                time.monotonic(),
                                str((payload.get("task") or {}).get("updated_at") or tv_updated),
                                payload,
                            )
                    self._send_json(payload)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            if parsed.path == "/api/task/merge-push/info":
                qs = parse_qs(parsed.query)
                task_id = (qs.get("task_id") or [""])[0].strip()
                if not task_id:
                    self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    self._send_json(
                        build_merge_push_info_payload(
                            cfg,
                            task_id,
                            herdr=client,
                            cached_task_view=_get_cached_task_view(task_id),
                        )
                    )
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            if parsed.path == "/api/agent/read":
                qs = parse_qs(parsed.query)
                target = (qs.get("target") or [""])[0].strip()
                raw_lines = (qs.get("lines") or ["60"])[0].strip()
                if not target:
                    self._send_json({"error": "target required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    n_lines = int(raw_lines) if raw_lines.isdigit() else 60
                    with FleetDB(cfg.db_path) as db:
                        res = read_agent_output(db, client, target, lines=n_lines)
                    self._send_json({"ok": True, **res})
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            if parsed.path == "/api/artifact":
                qs = parse_qs(parsed.query)
                path = (qs.get("path") or [""])[0].strip()
                task_id = (qs.get("task_id") or [""])[0].strip()
                repo_name = (qs.get("repo") or [""])[0].strip()
                git_ref = (qs.get("ref") or [""])[0].strip()
                try:
                    self._send_json(
                        read_task_artifact(
                            cfg,
                            path=path,
                            task_id=task_id,
                            repo_name=repo_name,
                            git_ref=git_ref,
                        )
                    )
                except FileNotFoundError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.NOT_FOUND)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            _refresh_models_config_if_changed()
            parsed = urlparse(self.path)
            if parsed.path == "/api/upload":
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    if length <= 0:
                        self._send_json({"error": "Empty upload body"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if length > MAX_UPLOAD_BYTES + 1024 * 1024:
                        self._send_json({"error": "File exceeds 64MB limit"}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
                        return
                    raw = self.rfile.read(length)
                    ctype = (self.headers.get("Content-Type") or "").lower()
                    if "application/json" in ctype:
                        obj = json.loads(raw.decode("utf-8"))
                        fname = str(obj.get("filename") or "attachment.bin")
                        b64 = str(obj.get("content_base64") or "")
                        mime = str(obj.get("mime_type") or "")
                        data = base64.b64decode(b64)
                    else:
                        fname = self.headers.get("X-Filename") or "attachment.bin"
                        mime = self.headers.get("X-Mime-Type") or ""
                        data = raw
                    saved = save_uploaded_file(cfg.state_dir, fname, data, mime)
                    self._send_json(saved)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return

            if parsed.path in (
                "/api/mounted-agent/register",
                "/api/mounted-agent/heartbeat",
                "/api/mounted-agent/report",
                "/api/mounted-agent/remove",
                "/api/mounted-agent/repair",
            ):
                try:
                    body = self._read_mounted_json_body()
                    if parsed.path == "/api/mounted-agent/register":
                        with FleetDB(cfg.db_path) as db:
                            agent = register_mounted_agent(db, body)
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "agent": agent})
                        return
                    if parsed.path == "/api/mounted-agent/heartbeat":
                        with FleetDB(cfg.db_path) as db:
                            agent = heartbeat_mounted_agent(db, body)
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "agent": agent})
                        return
                    if parsed.path == "/api/mounted-agent/report":
                        raw_id = body.get("agent_id") if body.get("agent_id") is not None else body.get("id")
                        aid = normalize_mounted_agent_id(raw_id)
                        with FleetDB(cfg.db_path) as db:
                            # Reports may NOT auto-register: only explicit /register or
                            # /heartbeat with auto_register:true may create a row.
                            if db.get_mounted_agent(aid) is None:
                                self._send_json(
                                    {"error": f"Mounted agent not found: {aid}"},
                                    status=HTTPStatus.NOT_FOUND,
                                )
                                return
                            agent = report_mounted_agent(db, body)
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "agent": agent})
                        return
                    if parsed.path == "/api/mounted-agent/remove":
                        raw_id = body.get("agent_id") if body.get("agent_id") is not None else body.get("id")
                        aid = normalize_mounted_agent_id(raw_id)
                        with FleetDB(cfg.db_path) as db:
                            deleted = remove_mounted_agent(db, aid)
                        if not deleted:
                            self._send_json(
                                {"error": f"Mounted agent not found: {aid}"},
                                status=HTTPStatus.NOT_FOUND,
                            )
                            return
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "deleted": aid})
                        return
                    if parsed.path == "/api/mounted-agent/repair":
                        raw_id = body.get("agent_id") if body.get("agent_id") is not None else body.get("id")
                        aid = normalize_mounted_agent_id(raw_id)
                        action = str(body.get("action") or "ai_task").strip().lower()
                        note = str(body.get("note") or "").strip()
                        repo_override = str(body.get("repo") or "").strip()
                        priority_val = body.get("priority", 1)
                        if action not in ("ai_task", "retry", "clear_error", "pause", "enable"):
                            raise ValueError(
                                f"Unsupported mounted repair action {action!r}. "
                                "Expected one of: ai_task, retry, clear_error, pause, enable"
                            )
                        with FleetDB(cfg.db_path) as db:
                            if action == "clear_error":
                                updated_agent = clear_mounted_agent_error(db, aid, summary=note)
                                _invalidate_state_cache()
                                self._send_json(
                                    {
                                        "ok": True,
                                        "action": "clear_error",
                                        "agent_id": aid,
                                        "agent": updated_agent,
                                    }
                                )
                                return
                            if action in ("pause", "enable"):
                                updated_agent = set_mounted_agent_enabled(db, aid, enabled=(action == "enable"))
                                _invalidate_state_cache()
                                self._send_json(
                                    {
                                        "ok": True,
                                        "action": action,
                                        "agent_id": aid,
                                        "agent": updated_agent,
                                    }
                                )
                                return
                            if action == "retry":
                                if db.get_poller(aid) is None:
                                    if db.get_mounted_agent(aid) is None:
                                        raise LookupError(f"Mounted agent not found: {aid}")
                                    raise ValueError(
                                        "外部挂载 Agent 无法由服务端直接重试执行，请使用「派发 AI 修复任务」或「清除异常状态」"
                                    )
                                run_res = run_poller_once(
                                    cfg, db, aid, dry_run=False, force=True, herdr=client
                                )
                                detail = build_mounted_agent_detail_payload(db, aid, items_limit=5, runs_limit=5)
                                _invalidate_state_cache()
                                self._send_json(
                                    {
                                        "ok": True,
                                        "action": "retry",
                                        "agent_id": aid,
                                        "run": run_res,
                                        "agent": (detail or {}).get("agent"),
                                    }
                                )
                                return
                            # action == "ai_task"
                            spec = build_mounted_repair_task_spec(
                                db,
                                aid,
                                note=note,
                                repo=repo_override,
                                priority=priority_val,
                                available_repos=list(cfg.repos.keys()),
                            )
                            submitted = submit_task(
                                cfg,
                                db,
                                client,
                                title=spec["title"],
                                description=spec["description"],
                                repo=spec["repo"],
                                priority=spec["priority"],
                            )
                            task_obj = (
                                submitted.get("task")
                                if isinstance(submitted, dict) and isinstance(submitted.get("task"), dict)
                                else (submitted if isinstance(submitted, dict) else {})
                            )
                            tid = str(task_obj.get("id") or "")
                            db.add_event(
                                "mounted_repair_dispatched",
                                f"已为异常挂载 Agent {aid} 派发 AI 修复任务 {tid}",
                                task_id=tid or None,
                            )
                        _invalidate_state_cache()
                        self._send_json(
                            {
                                "ok": True,
                                "action": "ai_task",
                                "agent_id": aid,
                                "task_id": tid,
                                "task": task_obj,
                                "result": submitted,
                                "agent": spec["agent"],
                            }
                        )
                        return
                except PayloadTooLargeError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
                    return
                except LookupError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.NOT_FOUND)
                    return
                except ValueError as exc:
                    code = (
                        HTTPStatus.CONFLICT
                        if "conflicts with existing builtin poller" in str(exc)
                        else HTTPStatus.BAD_REQUEST
                    )
                    self._send_json({"error": str(exc)}, status=code)
                    return
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                    return

            body = self._read_json_body()
            try:
                if parsed.path == "/api/poller/save":
                    with FleetDB(cfg.db_path) as db:
                        poller = upsert_poller_from_payload(db, body)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "poller": poller})
                    return

                if parsed.path == "/api/poller/delete":
                    poller_id = normalize_poller_id(str(body.get("id") or ""))
                    with FleetDB(cfg.db_path) as db:
                        deleted = db.delete_poller(poller_id)
                    if not deleted:
                        self._send_json(
                            {"error": f"Poller not found: {poller_id}"},
                            status=HTTPStatus.NOT_FOUND,
                        )
                        return
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "deleted": poller_id})
                    return

                if parsed.path == "/api/poller/toggle":
                    poller_id = normalize_poller_id(str(body.get("id") or ""))
                    enabled = body.get("enabled")
                    if not isinstance(enabled, bool):
                        raise ValueError("enabled must be a boolean")
                    with FleetDB(cfg.db_path) as db:
                        updated = db.set_poller_enabled(poller_id, enabled)
                        if updated is None:
                            self._send_json(
                                {"error": f"Poller not found: {poller_id}"},
                                status=HTTPStatus.NOT_FOUND,
                            )
                            return
                        poller = get_poller_contract(db, poller_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "poller": poller})
                    return

                if parsed.path == "/api/poller/run":
                    poller_id = normalize_poller_id(str(body.get("id") or ""))
                    dry_run = body.get("dry_run", False)
                    if not isinstance(dry_run, bool):
                        raise ValueError("dry_run must be a boolean")
                    with FleetDB(cfg.db_path) as db:
                        if db.get_poller(poller_id) is None:
                            self._send_json(
                                {"error": f"Poller not found: {poller_id}"},
                                status=HTTPStatus.NOT_FOUND,
                            )
                            return
                        result = run_poller_once(
                            cfg, db, poller_id, dry_run=dry_run, force=True, herdr=client
                        )
                        poller = get_poller_contract(db, poller_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": result, "poller": poller})
                    return

                if parsed.path == "/api/poller/heartbeat":
                    poller_id = normalize_poller_id(str(body.get("id") or ""))
                    heartbeat_status = str(body.get("status") or "ok").strip().lower()
                    findings = body.get("findings") or []
                    if not isinstance(findings, list):
                        raise ValueError("findings must be a JSON array")
                    cursor = body.get("cursor")
                    if cursor is not None and not isinstance(cursor, dict):
                        raise ValueError("cursor must be a JSON object")
                    details = body.get("details")
                    if details is not None and not isinstance(details, dict):
                        raise ValueError("details must be a JSON object")
                    with FleetDB(cfg.db_path) as db:
                        if db.get_poller(poller_id) is None:
                            self._send_json(
                                {"error": f"Poller not found: {poller_id}"},
                                status=HTTPStatus.NOT_FOUND,
                            )
                            return
                        record_poller_heartbeat(
                            db,
                            poller_id,
                            name=str(body.get("name") or "") or None,
                            status=heartbeat_status,
                            summary=str(body.get("summary") or ""),
                            error=str(body.get("error") or ""),
                            duration_ms=int(body.get("duration_ms") or 0),
                            items_scanned=int(body.get("items_scanned") or 0),
                            items_matched=int(body.get("items_matched") or 0),
                            actions_taken=int(body.get("actions_taken") or 0),
                            cursor=cursor,
                            findings=findings,
                            details=details,
                        )
                        poller = get_poller_contract(db, poller_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "poller": poller})
                    return

                if parsed.path == "/api/focus":
                    target = str(body.get("target") or "").strip()
                    pane_id = str(body.get("pane_id") or "").strip()
                    activate_app = _parse_bool_field(body, "activate_app", True)
                    if not target and not pane_id:
                        self._send_json({"error": "target or pane_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    activated_app = None
                    if isinstance(client, HerdrClient):
                        focus_res = client.agent_focus(
                            target or pane_id,
                            pane_id=pane_id,
                            activate_app=activate_app,
                        )
                        activated_app = focus_res.get("activated_app")
                    else:
                        client.agent_focus(target or pane_id)
                    self._send_json({"ok": True, "focused": target or pane_id, "activated_app": activated_app})
                    return

                if parsed.path == "/api/agent/send":
                    target = str(body.get("target") or "").strip()
                    message = str(body.get("message") or "")
                    attachments = [str(x).strip() for x in (body.get("attachments") or []) if str(x).strip()]
                    if not target:
                        self._send_json({"error": "target required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        resolved_target, _ = resolve_live_target(db, client, target)
                        res = send_message_to_agent(
                            client,
                            target=resolved_target,
                            message=message,
                            attachments=attachments,
                        )
                        note = f"Sent message to {resolved_target}" + (f" with {len(attachments)} file(s)" if attachments else "")
                        db.add_event("agent_message", note)
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/agent/resume":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    message = str(body.get("message") or "")
                    grant_full_permission = body.get("grant_full_permission", True)
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = resume_stalled_agent(
                            cfg,
                            db,
                            client,
                            subtask_id=subtask_id,
                            message=message,
                            grant_full_permission=bool(grant_full_permission),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/dispatch":
                    task_id = body.get("task_id") or None
                    with FleetDB(cfg.db_path) as db:
                        res = dispatch_ready(cfg, db, client, task_id=task_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/coordinator/start":
                    want_focus = _parse_bool_field(body, "focus", True)
                    res = ensure_coordinator(cfg, client, focus=want_focus)
                    if want_focus and isinstance(client, HerdrClient):
                        activate_herdr_terminal_app()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/models/save":
                    fleet_roles = body.get("fleet_roles")
                    auth_pools_in = body.get("auth_pools")
                    profiles_in = body.get("profiles")
                    reset_usage = _parse_bool_field(body, "reset_usage", False)
                    with models_config_lock:
                        result = update_models_config(
                            cfg,
                            fleet_roles=fleet_roles if isinstance(fleet_roles, dict) else None,
                            auth_pools=auth_pools_in if isinstance(auth_pools_in, (dict, list)) else None,
                            profiles=profiles_in if isinstance(profiles_in, (dict, list)) else None,
                        )
                    reset_count = 0
                    with FleetDB(cfg.db_path) as db:
                        if reset_usage:
                            reset_count = db.reset_profile_usage()
                        db.add_event(
                            "models_config_saved",
                            f"Updated model routing config (pools={len(result['updated_pools'])}, profiles={len(result['updated_profiles'])}, reset_usage={reset_usage})",
                        )
                        auth_pools_out, profiles_out = collect_pools_and_profiles(cfg, db)
                    _invalidate_state_cache()
                    self._send_json(
                        {
                            "ok": True,
                            "result": result,
                            "reset_usage_count": reset_count,
                            "fleet_roles": result["fleet_roles"],
                            "auth_pools": auth_pools_out,
                            "profiles": profiles_out,
                        }
                    )
                    return

                if parsed.path == "/api/models/reset-usage":
                    raw_prof = str(body.get("profile") or "").strip()
                    prof_target = None if (not raw_prof or raw_prof.upper() == "ALL") else raw_prof
                    with FleetDB(cfg.db_path) as db:
                        cleared = db.reset_profile_usage(prof_target)
                        db.add_event(
                            "profile_usage_reset",
                            f"Reset profile dispatch counts for {prof_target or 'ALL'} (rows={cleared})",
                        )
                        auth_pools_out, profiles_out = collect_pools_and_profiles(cfg, db)
                    _invalidate_state_cache()
                    self._send_json(
                        {
                            "ok": True,
                            "profile": prof_target or "ALL",
                            "cleared": cleared,
                            "auth_pools": auth_pools_out,
                            "profiles": profiles_out,
                        }
                    )
                    return

                if parsed.path == "/api/pool/reset-cooldown":
                    raw_pool = str(body.get("pool") or "").strip()
                    pool_target = None if (not raw_pool or raw_pool.upper() == "ALL") else raw_pool
                    with FleetDB(cfg.db_path) as db:
                        cleared = db.clear_pool_cooldown(pool_target)
                        target_label = pool_target or "ALL"
                        db.add_event(
                            "pool_cooldown_reset",
                            f"Reset cooldown for auth pool: {target_label} (cleared={cleared})",
                        )
                        pool_states = db.get_pool_states()
                    _invalidate_state_cache()
                    self._send_json(
                        {
                            "ok": True,
                            "pool": pool_target or "ALL",
                            "cleared": cleared,
                            "pool_states": pool_states,
                        }
                    )
                    return

                if parsed.path == "/api/submit":
                    title = str(body.get("title") or "").strip()
                    repo = str(body.get("repo") or "CROSS").strip()
                    description = str(body.get("description") or "").strip()
                    attachments = [str(x).strip() for x in (body.get("attachments") or []) if str(x).strip()]
                    raw_refs = body.get("ref_tasks") or []
                    if isinstance(raw_refs, str):
                        ref_tasks = [x.strip() for x in re.split(r"[\s,]+", raw_refs) if x.strip()]
                    elif isinstance(raw_refs, list):
                        ref_tasks = [str(x).strip() for x in raw_refs if str(x).strip()]
                    else:
                        ref_tasks = []
                    dedup_key = str(body.get("request_id") or "").strip() or None
                    async_planner = _parse_bool_field(body, "async_planner", True)
                    planner_profile = str(body.get("planner_profile") or "").strip()
                    priority = body.get("priority", 2)
                    mode = str(body.get("mode") or "").strip() or (
                        "none" if body.get("send_to_coordinator") is False else "planner"
                    )
                    if not title:
                        self._send_json({"error": "title is required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        task = submit_task(
                            cfg,
                            db,
                            client,
                            title=title,
                            repo=repo,
                            description=description,
                            attachments=attachments,
                            ref_tasks=ref_tasks,
                            mode=mode,
                            dedup_key=dedup_key,
                            async_planner=async_planner,
                            planner_profile=planner_profile,
                            priority=priority,
                        )
                    deduped = bool(task.pop("_deduplicated", False))
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "task": task, "deduplicated": deduped})
                    return

                if parsed.path == "/api/task/delete":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    async_delete = _parse_bool_field(body, "async_delete", False)
                    if not async_delete:
                        with FleetDB(cfg.db_path) as db:
                            res = delete_task_and_resources(cfg, db, client, task_id)
                        with delete_lock:
                            deleting_tasks.discard(task_id)
                            if delete_errors.pop(task_id, None) is not None:
                                delete_ver["v"] += 1
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "result": res})
                        return

                    with FleetDB(cfg.db_path) as db:
                        task = db.get_task(task_id)
                        if not task:
                            self._send_json({"error": f"Task not found: {task_id}"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        prev_status = str(task.get("status") or "done")
                        if prev_status != "deleting":
                            db.update_task(task_id, status="deleting")

                    with delete_lock:
                        already_running = task_id in deleting_tasks
                        if not already_running:
                            deleting_tasks.add(task_id)
                        if delete_errors.pop(task_id, None) is not None:
                            delete_ver["v"] += 1

                    _invalidate_state_cache()

                    if not already_running:
                        def _run_bg_delete(tid: str = task_id, restore_st: str = prev_status) -> None:
                            try:
                                with FleetDB(cfg.db_path) as bg_db:
                                    delete_task_and_resources(cfg, bg_db, client, tid)
                            except Exception as exc:
                                err_msg = str(exc).strip() or exc.__class__.__name__
                                try:
                                    with FleetDB(cfg.db_path) as bg_db:
                                        if bg_db.get_task(tid):
                                            bg_db.update_task(
                                                tid,
                                                status=restore_st if restore_st != "deleting" else "done",
                                            )
                                            bg_db.add_event(
                                                "delete_task_failed",
                                                f"Async delete failed for {tid}: {err_msg[:200]}",
                                                task_id=tid,
                                            )
                                except Exception:
                                    pass
                                with delete_lock:
                                    delete_errors[tid] = err_msg[:240]
                                    delete_ver["v"] += 1
                            finally:
                                with delete_lock:
                                    deleting_tasks.discard(tid)
                                _invalidate_state_cache()

                        th = threading.Thread(
                            target=_run_bg_delete,
                            name=f"fleet-delete-{task_id}",
                            daemon=True,
                        )
                        th.start()

                    self._send_json({"ok": True, "async": True, "task_id": task_id, "status": "deleting"})
                    return

                if parsed.path == "/api/task/archive":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    force_arch = _parse_bool_field(body, "force", False)
                    async_archive = _parse_bool_field(body, "async_archive", False)
                    if not async_archive:
                        with FleetDB(cfg.db_path) as db:
                            res = archive_task_and_release_space(cfg, db, client, task_id, force=force_arch)
                        with archive_lock:
                            archiving_tasks.discard(task_id)
                            archive_results[task_id] = {
                                "ok": True,
                                "kept_count": res.get("kept_count", 0),
                                "freed_human": res.get("freed_human", "0 B"),
                                "error": "",
                            }
                            archive_ver["v"] += 1
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "result": res})
                        return

                    with FleetDB(cfg.db_path) as db:
                        task = db.get_task(task_id)
                        if not task:
                            self._send_json({"error": f"Task not found: {task_id}"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        prev_status = str(task.get("status") or "done")
                        if prev_status == "archived":
                            self._send_json({"ok": True, "async": False, "task_id": task_id, "status": "archived"})
                            return
                        if not force_arch and prev_status not in ("done", "archiving"):
                            self._send_json(
                                {"error": f"仅支持归档已完成的无代码改动任务（当前状态：{prev_status}）"},
                                status=HTTPStatus.BAD_REQUEST,
                            )
                            return
                        if prev_status != "archiving":
                            db.update_task(task_id, status="archiving")

                    with archive_lock:
                        already_running = task_id in archiving_tasks
                        if not already_running:
                            archiving_tasks.add(task_id)
                        if archive_results.pop(task_id, None) is not None:
                            archive_ver["v"] += 1

                    _invalidate_state_cache()

                    if not already_running:
                        def _run_bg_archive(
                            tid: str = task_id,
                            restore_st: str = prev_status,
                            do_force: bool = force_arch,
                        ) -> None:
                            try:
                                with FleetDB(cfg.db_path) as bg_db:
                                    res = archive_task_and_release_space(cfg, bg_db, client, tid, force=do_force)
                                with archive_lock:
                                    archive_results[tid] = {
                                        "ok": True,
                                        "kept_count": int(res.get("kept_count", 0)),
                                        "freed_human": str(res.get("freed_human") or "0 B"),
                                        "error": "",
                                    }
                                    archive_ver["v"] += 1
                            except Exception as exc:
                                err_msg = str(exc).strip() or exc.__class__.__name__
                                try:
                                    with FleetDB(cfg.db_path) as bg_db:
                                        if bg_db.get_task(tid):
                                            bg_db.update_task(
                                                tid,
                                                status=restore_st if restore_st != "archiving" else "done",
                                            )
                                            bg_db.add_event(
                                                "archive_task_failed",
                                                f"Async archive failed for {tid}: {err_msg[:200]}",
                                                task_id=tid,
                                            )
                                except Exception:
                                    pass
                                with archive_lock:
                                    archive_results[tid] = {
                                        "ok": False,
                                        "kept_count": 0,
                                        "freed_human": "0 B",
                                        "error": err_msg[:240],
                                    }
                                    archive_ver["v"] += 1
                            finally:
                                with archive_lock:
                                    archiving_tasks.discard(tid)
                                _invalidate_state_cache()

                        th = threading.Thread(
                            target=_run_bg_archive,
                            name=f"fleet-archive-{task_id}",
                            daemon=True,
                        )
                        th.start()

                    self._send_json({"ok": True, "async": True, "task_id": task_id, "status": "archiving"})
                    return

                if parsed.path == "/api/task/pause":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = pause_task(cfg, db, client, task_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/resume":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    async_disp = _parse_bool_field(body, "async_dispatch", isinstance(client, HerdrClient))
                    with FleetDB(cfg.db_path) as db:
                        res = resume_task(
                            cfg,
                            db,
                            client,
                            task_id,
                            auto_dispatch=_parse_bool_field(body, "auto_dispatch", True),
                            async_dispatch=async_disp,
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/priority":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if "priority" not in body:
                        self._send_json({"error": "priority required (P0..P3 or 0..3)"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = set_task_priority(db, task_id, body.get("priority"))
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/extend":
                    task_id = str(body.get("task_id") or "").strip()
                    requirement = str(body.get("requirement") or "").strip()
                    if not task_id or not requirement:
                        self._send_json({"error": "task_id and requirement are required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    attachments = [str(x).strip() for x in (body.get("attachments") or []) if str(x).strip()]
                    planner_profile = str(body.get("planner_profile") or "").strip()
                    async_planner = _parse_bool_field(body, "async_planner", isinstance(client, HerdrClient))
                    with FleetDB(cfg.db_path) as db:
                        res = extend_task(
                            cfg,
                            db,
                            client,
                            task_id,
                            requirement=requirement,
                            attachments=attachments,
                            planner_profile=planner_profile,
                            async_planner=async_planner,
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/followup":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    want_focus = _parse_bool_field(body, "focus", True)
                    async_launch = _parse_bool_field(body, "async_launch", False)
                    followup_params = {
                        "deliverable_path": str(body.get("deliverable_path") or ""),
                        "deliverable_name": str(body.get("deliverable_name") or ""),
                        "repo_name": str(body.get("repo") or ""),
                        "git_ref": str(body.get("ref") or ""),
                        "profile_name": str(body.get("profile") or ""),
                        "question": str(body.get("question") or ""),
                        "attachments": [str(x).strip() for x in (body.get("attachments") or []) if str(x).strip()],
                        "focus": want_focus,
                    }
                    if async_launch:
                        with FleetDB(cfg.db_path) as db:
                            task = db.get_task(task_id)
                            if not task:
                                self._send_json({"error": f"Task not found: {task_id}"}, status=HTTPStatus.BAD_REQUEST)
                                return
                            existing_subs = db.list_subtasks(task_id)
                        # Fast path: if an active derived conversation is already live, focus & reuse immediately
                        live_reused = None
                        try:
                            snap = client.snapshot() or {}
                            live_panes = {p["pane_id"] for p in (snap.get("panes") or []) if p.get("pane_id")}
                        except Exception:
                            live_panes = set()
                        for s in existing_subs:
                            if (
                                s.get("subtask_kind") == "followup"
                                and s["status"] not in ("done", "failed", "dismissed")
                                and s.get("pane_id") in live_panes
                                and s.get("agent_name")
                            ):
                                live_reused = s
                                break
                        if live_reused:
                            if want_focus:
                                try:
                                    client.agent_focus(live_reused["agent_name"])
                                    if isinstance(client, HerdrClient):
                                        activate_herdr_terminal_app()
                                except Exception:
                                    pass
                            self._send_json(
                                {
                                    "ok": True,
                                    "result": {
                                        "subtask_id": live_reused["id"],
                                        "task_id": task_id,
                                        "agent_name": live_reused["agent_name"],
                                        "pane_id": live_reused["pane_id"],
                                        "reused": True,
                                    },
                                }
                            )
                            return
                        q_item, already_queued = launch_queue.enqueue_followup(
                            task_id=task_id,
                            task_title=str(task.get("title") or task_id),
                            params=followup_params,
                        )
                        self._send_json(
                            {
                                "ok": True,
                                "result": {
                                    "queued": True,
                                    "already_queued": already_queued,
                                    "queue_item": q_item,
                                },
                            }
                        )
                        return

                    with FleetDB(cfg.db_path) as db:
                        res = spawn_followup_agent(
                            cfg,
                            db,
                            client,
                            task_id,
                            **followup_params,
                        )
                    if want_focus and isinstance(client, HerdrClient):
                        activate_herdr_terminal_app()
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/launch-queue/retry":
                    item_id = str(body.get("id") or "").strip()
                    if not item_id:
                        self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    item = launch_queue.retry(item_id)
                    self._send_json({"ok": True, "item": item})
                    return

                if parsed.path == "/api/launch-queue/delete":
                    item_id = str(body.get("id") or "").strip()
                    if not item_id:
                        self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    res = launch_queue.delete(item_id)
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/merge-push":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_targets = body.get("targets")
                    targets_list = raw_targets if isinstance(raw_targets, list) else None
                    want_focus = _parse_bool_field(body, "focus", True)
                    async_launch = _parse_bool_field(body, "async_launch", False)
                    if async_launch:
                        with FleetDB(cfg.db_path) as db:
                            task = db.get_task(task_id)
                            if not task:
                                self._send_json({"error": f"Task not found: {task_id}"}, status=HTTPStatus.BAD_REQUEST)
                                return
                            task_title = str(task.get("title") or "")
                        item, already_queued = launch_queue.enqueue_merge_push(
                            task_id=task_id,
                            task_title=task_title,
                            params={
                                "targets": targets_list,
                                "repo_name": str(body.get("repo") or ""),
                                "target_branch": str(body.get("target_branch") or ""),
                                "remote": str(body.get("remote") or ""),
                                "source_branch": str(body.get("source_branch") or ""),
                                "profile_name": str(body.get("profile") or ""),
                                "note": str(body.get("note") or ""),
                                "focus": want_focus,
                            },
                        )
                        self._send_json(
                            {
                                "ok": True,
                                "result": {
                                    "queued": True,
                                    "already_queued": already_queued,
                                    "queue_item": item,
                                },
                            }
                        )
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = spawn_merge_push_agent(
                            cfg,
                            db,
                            client,
                            task_id,
                            targets=targets_list,
                            repo_name=str(body.get("repo") or ""),
                            target_branch=str(body.get("target_branch") or ""),
                            remote=str(body.get("remote") or ""),
                            source_branch=str(body.get("source_branch") or ""),
                            profile_name=str(body.get("profile") or ""),
                            note=str(body.get("note") or ""),
                            focus=want_focus,
                        )
                    if want_focus and isinstance(client, HerdrClient):
                        activate_herdr_terminal_app()
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/artifact/reveal":
                    local_path, exported = resolve_artifact_local_path(
                        cfg,
                        path=str(body.get("path") or ""),
                        task_id=str(body.get("task_id") or ""),
                        repo_name=str(body.get("repo") or ""),
                        git_ref=str(body.get("ref") or ""),
                        source=str(body.get("source") or ""),
                    )
                    reveal_in_finder(local_path)
                    self._send_json(
                        {
                            "ok": True,
                            "path": str(local_path),
                            "exported": exported,
                        }
                    )
                    return

                if parsed.path == "/api/followup/close":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = close_followup_agent(
                            cfg, db, client, subtask_id, summary=str(body.get("summary") or "")
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/planner/finish":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = finish_planner(cfg, db, client, task_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/cleanup":
                    task_id = body.get("task_id") or None
                    all_done = _parse_bool_field(body, "all_done", False)
                    with FleetDB(cfg.db_path) as db:
                        res = cleanup_subtasks(cfg, db, client, task_id=task_id, all_done=all_done)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "cleaned": res})
                    return

                if parsed.path == "/api/repo/save":
                    raw_env = body.get("env")
                    env_map: dict[str, str] = {}
                    if isinstance(raw_env, dict):
                        env_map = {str(k).strip(): str(v) for k, v in raw_env.items() if str(k).strip()}
                    elif isinstance(raw_env, str):
                        for ln in raw_env.splitlines():
                            s = ln.strip()
                            if not s or s.startswith("#") or "=" not in s:
                                continue
                            ek, ev = s.split("=", 1)
                            if ek.strip():
                                env_map[ek.strip()] = ev.strip()
                    saved_repo = upsert_repo_in_config(
                        cfg,
                        name=str(body.get("name") or "").strip(),
                        path=str(body.get("path") or "").strip(),
                        default_base=str(body.get("default_base") or "main").strip(),
                        agents_md=str(body.get("agents_md") or "").strip(),
                        repo_check_cmd=str(body.get("repo_check_cmd") or "").strip(),
                        build_hint=str(body.get("build_hint") or "").strip(),
                        env=env_map,
                        original_name=str(body.get("original_name") or "").strip(),
                    )
                    with FleetDB(cfg.db_path) as db:
                        db.add_event("repo_saved", f"Saved managed repo '{saved_repo.name}' ({saved_repo.path})")
                    _invalidate_state_cache()
                    self._send_json(
                        {
                            "ok": True,
                            "repo": {
                                "name": saved_repo.name,
                                "path": str(saved_repo.path),
                                "exists": saved_repo.path.exists(),
                                "default_base": saved_repo.default_base,
                                "agents_md": saved_repo.agents_md,
                                "repo_check_cmd": saved_repo.repo_check_cmd,
                                "build_hint": saved_repo.build_hint,
                                "env": dict(saved_repo.env),
                            },
                        }
                    )
                    return

                if parsed.path == "/api/repo/delete":
                    repo_name = str(body.get("name") or "").strip()
                    if not repo_name:
                        self._send_json({"error": "name required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    removed = remove_repo_from_config(cfg, repo_name)
                    if not removed:
                        self._send_json({"error": f"Repo not found: {repo_name}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    with FleetDB(cfg.db_path) as db:
                        db.add_event("repo_removed", f"Removed repo '{repo_name}' from config.toml")
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "deleted": repo_name})
                    return

                if parsed.path == "/api/context/save":
                    original_id = str(body.get("original_id") or "").strip()
                    try:
                        saved_doc = save_context(cfg.contexts_dir, body, original_id=original_id)
                    except ValueError as exc:
                        self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                        return
                    hygiene_audit = audit_contexts(cfg.contexts_dir)
                    with FleetDB(cfg.db_path) as db:
                        db.add_event(
                            "context_saved",
                            f"Saved {saved_doc.layer} context '{saved_doc.id}' ({saved_doc.title}); "
                            f"audit_score={hygiene_audit['score']} issues={hygiene_audit['critical_count']+hygiene_audit['warn_count']}",
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "context": saved_doc.to_dict(), "audit": hygiene_audit})
                    return

                if parsed.path == "/api/context/optimize":
                    mode = str(body.get("mode") or "static").strip().lower()
                    if mode == "ai_task":
                        focus_tid = str(body.get("task_id") or "").strip().upper()
                        audit_now = audit_contexts(cfg.contexts_dir)
                        with FleetDB(cfg.db_path) as db:
                            db_tasks = db.list_tasks()
                            tok_rep = collect_task_token_report(cfg, tasks=db_tasks)
                            issues_txt = "\n".join(
                                f"- [{i['severity']}] {i['message']}" for i in (audit_now.get("issues") or [])
                            ) or "- 当前静态上下文体检为绿（重点排查大 Brief 来源、系统提示词/MCP/Skills 与多轮重复读盘）"
                            alert_lines: list[str] = []
                            if focus_tid and focus_tid in (tok_rep.get("by_task") or {}):
                                tu = tok_rep["by_task"][focus_tid]
                                alert_lines.append(
                                    f"- 聚焦任务 `{focus_tid}`：总消耗 {tu['total_tokens']:,} tokens（输入 {tu['input_tokens']:,}，未缓存 {tu['uncached_input_tokens']:,}），"
                                    f"系统+Brief 占比 {tu['context_overhead_pct']:.1f}%，最大 Brief {tu['max_brief_chars']:,} chars ({tu['max_brief_name']})，最高分片重读 {tu['max_brief_reads']} 次"
                                )
                                for ag in (tu.get("agents") or [])[:12]:
                                    alert_lines.append(
                                        f"  - `{ag['subtask_id']}` ({ag['harness']}/{ag['model']}): turns={ag['turns']}, in={ag['input_tokens']:,}, "
                                        f"t0={ag['t0_tokens']:,}, brief={ag['brief_tokens']:,} (reads={ag['brief_reads']}), ovh={ag['context_overhead_pct']:.1f}%"
                                    )
                            else:
                                for al in (tok_rep.get("alerts") or [])[:12]:
                                    alert_lines.append(
                                        f"- [{al['severity'].upper()}] `{al['task_id']}` ({al['total_tokens']:,} tok, 提示词占比 {al['context_overhead_pct']:.1f}%): {al['reason']}"
                                    )
                            alerts_section = "\n".join(alert_lines) or "- 无活跃 Token 告警，执行全量上下文与提示词巡检优化"
                            task_title = (
                                f"Token 与上下文消耗优化（聚焦 {focus_tid}）"
                                if focus_tid
                                else f"Token 与上下文消耗全量优化（{len(tok_rep.get('alerts') or [])} 条告警）"
                            )
                            desc = (
                                f"针对 Fleet 当前 Token/上下文占比报警，自主排查根因并完成系统提示词、任务书模板、上下文库与 Harness 配置优化：\n\n"
                                f"## 1. 触发本次优化的 Token 报警明细\n{alerts_section}\n\n"
                                f"## 2. 当前上下文库静态体检（`{cfg.contexts_dir}`）\n"
                                f"- 健康分：{audit_now['score']}/100，总量：{audit_now['total_chars']:,} / {audit_now['budget_chars']:,} chars\n"
                                f"{issues_txt}\n\n"
                                f"## 3. 优化与验收要求\n"
                                f"1. 定位上述告警的真实高耗来源（如 `prompts.py` 延展 Planner/Test-Review 任务书膨胀、`contexts/*.md` 跨文档重复或作用域过宽、`CODEX_HOME` 多余插件/MCP/Skills 等）；\n"
                                f"2. 能用代码/类型/Lint/测试强制的规则优先下沉为机械检查并删除冗余散文；\n"
                                f"3. 保留不可替代的领域架构红线，确保精简后代表性任务质量保留率 ≥ 90%；\n"
                                f"4. 修改完成后运行 `python3 tools/check_repo.py --all` 与单元测试验证通过，并汇报优化前后实测对比。"
                            )
                            target_repo = "herdr-fleet" if "herdr-fleet" in cfg.repos else "CROSS"
                            res = submit_task(
                                cfg,
                                db,
                                client,
                                title=task_title,
                                description=desc,
                                repo=target_repo,
                                priority=1,
                            )
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "mode": "ai_task", "task": res, "audit": audit_now})
                        return

                    raw_apply = body.get("apply", True)
                    do_apply = raw_apply if isinstance(raw_apply, bool) else str(raw_apply).strip().lower() not in ("0", "false", "no")
                    opt_res = optimize_contexts(
                        cfg.contexts_dir,
                        apply=do_apply,
                        backup_dir=cfg.state_dir / "backups",
                    )
                    if do_apply and opt_res["changed_count"] > 0:
                        with FleetDB(cfg.db_path) as db:
                            db.add_event(
                                "context_optimized",
                                f"Optimized {opt_res['changed_count']} context(s), saved {opt_res['saved_chars']} chars",
                            )
                        _invalidate_state_cache()
                    self._send_json({"ok": True, "mode": "static", **opt_res})
                    return

                if parsed.path == "/api/tokens/dismiss":
                    raw_all = body.get("all", False)
                    do_all = raw_all if isinstance(raw_all, bool) else str(raw_all).strip().lower() in ("1", "true", "yes")
                    if do_all:
                        with FleetDB(cfg.db_path) as db:
                            db_tasks = db.list_tasks()
                            rep = collect_task_token_report(cfg, tasks=db_tasks)
                            tids = [a["task_id"] for a in (rep.get("alerts") or [])]
                            dismissed = dismiss_token_alerts_batch(cfg.state_dir, tids)
                            db.add_event("token_alert_dismissed", f"Dismissed all {len(tids)} token overhead alerts")
                        _invalidate_state_cache()
                        self._send_json({"ok": True, "dismissed_count": len(tids), "dismissed": dismissed})
                        return
                    tid = str(body.get("task_id") or "").strip().upper()
                    if not tid:
                        self._send_json({"error": "task_id required (or set all=true)"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    dismissed = dismiss_token_alert(cfg.state_dir, tid)
                    with FleetDB(cfg.db_path) as db:
                        db.add_event("token_alert_dismissed", f"Dismissed token overhead alert for {tid}", task_id=tid)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "task_id": tid, "dismissed": dismissed})
                    return

                if parsed.path == "/api/context/delete":
                    cid = str(body.get("id") or "").strip()
                    if not cid:
                        self._send_json({"error": "id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    deleted = delete_context(cfg.contexts_dir, cid)
                    if not deleted:
                        self._send_json({"error": f"Context not found: {cid}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    with FleetDB(cfg.db_path) as db:
                        db.add_event("context_deleted", f"Deleted context '{cid}'")
                    self._send_json({"ok": True, "deleted": cid})
                    return

                if parsed.path == "/api/context/preview":
                    role = str(body.get("role") or "planner").strip().lower()
                    if role not in ("planner", "worker", "qa"):
                        self._send_json(
                            {"error": f"Invalid role '{role}'. Expected one of planner, worker, qa"},
                            status=HTTPStatus.BAD_REQUEST,
                        )
                        return
                    repo_arg = str(body.get("repo") or ("CROSS" if role == "planner" else "")).strip()
                    title_arg = str(body.get("title") or "").strip()
                    desc_arg = str(body.get("description") or "").strip()
                    raw_ws = body.get("write_scope") or []
                    ws_list = (
                        [str(x).strip() for x in raw_ws if str(x).strip()]
                        if isinstance(raw_ws, list)
                        else [x.strip() for x in re.split(r"[\n,]+", str(raw_ws)) if x.strip()]
                    )
                    raw_mods = body.get("modules") or []
                    mods_list = (
                        [str(x).strip() for x in raw_mods if str(x).strip()]
                        if isinstance(raw_mods, list)
                        else [x.strip() for x in re.split(r"[\n,]+", str(raw_mods)) if x.strip()]
                    )
                    if role == "worker":
                        bundle = build_worker_context_bundle(
                            cfg.contexts_dir,
                            repo=repo_arg,
                            write_scope=ws_list,
                            declared_modules=mods_list,
                            title=title_arg,
                            prompt_text=desc_arg,
                        )
                    elif role == "qa":
                        bundle = build_qa_context_bundle(
                            cfg.contexts_dir,
                            task_repo=repo_arg or "CROSS",
                            repo=("" if repo_arg == "CROSS" else repo_arg),
                            write_scope=ws_list,
                            declared_modules=mods_list,
                            explicit_modules=mods_list,
                            title=title_arg,
                            description=desc_arg,
                            prompt_text=desc_arg,
                        )
                    elif role == "planner":
                        bundle = build_planner_context_bundle(
                            cfg.contexts_dir,
                            task_repo=repo_arg or "CROSS",
                            title=title_arg,
                            description=desc_arg,
                            explicit_modules=mods_list,
                        )
                    self._send_json({"ok": True, "role": role, **bundle})
                    return

                if parsed.path == "/api/subtask/test-plan":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_tcs = body.get("test_cases")
                    if not isinstance(raw_tcs, list) or not raw_tcs:
                        self._send_json({"error": "test_cases must be a non-empty list"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    trigger_rev = body.get("trigger_review")
                    with FleetDB(cfg.db_path) as db:
                        res = submit_test_plan(
                            cfg,
                            db,
                            client,
                            subtask_id=subtask_id,
                            test_cases=raw_tcs,
                            source=str(body.get("source") or "worker"),
                            trigger_review=None if trigger_rev is None else bool(trigger_rev),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/subtask/test-review":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    st = str(body.get("status") or "").strip()
                    if not subtask_id or not st:
                        self._send_json({"error": "subtask_id and status required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = record_test_review(
                            cfg,
                            db,
                            client,
                            subtask_id=subtask_id,
                            status=st,
                            comment=str(body.get("comment") or ""),
                            add_tests=body.get("add_tests") if isinstance(body.get("add_tests"), list) else None,
                            close_reviewer=_parse_bool_field(body, "close_reviewer", True),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/subtask/trigger-review":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = spawn_test_reviewer(
                            cfg,
                            db,
                            client,
                            subtask_id,
                            profile_name=str(body.get("profile") or ""),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/subtask/correct":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_add = body.get("add_tests")
                    raw_tcs = body.get("test_cases")
                    raw_ws = body.get("write_scope")
                    raw_mods = body.get("modules")
                    with FleetDB(cfg.db_path) as db:
                        res = correct_subtask(
                            cfg,
                            db,
                            client,
                            subtask_id=subtask_id,
                            message=str(body.get("message") or ""),
                            add_tests=raw_add if isinstance(raw_add, list) else None,
                            test_cases=raw_tcs if isinstance(raw_tcs, list) else None,
                            scope_summary=str(body.get("scope_summary") or ""),
                            write_scope=raw_ws if isinstance(raw_ws, list) else None,
                            modules=raw_mods if isinstance(raw_mods, list) else None,
                            deliver=_parse_bool_field(body, "deliver", True),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/subtask/dismiss":
                    subtask_id = str(body.get("subtask_id") or "").strip()
                    if not subtask_id:
                        self._send_json({"error": "subtask_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = dismiss_subtask_alert(
                            cfg,
                            db,
                            client,
                            subtask_id=subtask_id,
                            reason=str(body.get("reason") or ""),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/qa/trigger":
                    target_id = _qa_target_id(body)
                    if not target_id:
                        self._send_json({"error": "target_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_sids = body.get("subtask_ids")
                    if raw_sids is not None and not isinstance(raw_sids, list):
                        self._send_json({"error": "subtask_ids must be a list"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    subtask_ids = (
                        [str(x).strip() for x in raw_sids if str(x).strip()]
                        if isinstance(raw_sids, list)
                        else None
                    )
                    with FleetDB(cfg.db_path) as db:
                        res = spawn_qa_agent(
                            cfg,
                            db,
                            client,
                            target_id,
                            mode=str(body.get("mode") or ""),
                            subtask_ids=subtask_ids,
                            profile_name=str(body.get("profile") or ""),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/qa/publish":
                    target_id = _qa_target_id(body)
                    if not target_id:
                        self._send_json({"error": "target_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_tcs = body.get("test_cases")
                    if raw_tcs is not None and not isinstance(raw_tcs, list):
                        self._send_json({"error": "test_cases must be a list"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_map = body.get("subtask_test_cases")
                    if raw_map is not None and not isinstance(raw_map, dict):
                        self._send_json(
                            {"error": "subtask_test_cases must be an object mapping subtask_id to test_cases"},
                            status=HTTPStatus.BAD_REQUEST,
                        )
                        return
                    verdict = str(body.get("verdict") or "approved").strip()
                    with FleetDB(cfg.db_path) as db:
                        res = publish_qa_design(
                            cfg,
                            db,
                            client,
                            target_id=target_id,
                            test_cases=raw_tcs,
                            subtask_test_cases=raw_map,
                            summary=str(body.get("summary") or ""),
                            verdict=verdict,
                            close_qa_agent=_parse_bool_field(body, "close_qa_agent", True),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/qa/block":
                    target_id = _qa_target_id(body)
                    if not target_id:
                        self._send_json({"error": "target_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    summary = str(body.get("summary") or "").strip()
                    if not summary:
                        self._send_json({"error": "summary required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = block_qa_design(
                            cfg,
                            db,
                            client,
                            target_id=target_id,
                            summary=summary,
                            status=str(body.get("status") or "blocked"),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/qa/skip":
                    target_id = _qa_target_id(body)
                    if not target_id:
                        self._send_json({"error": "target_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with FleetDB(cfg.db_path) as db:
                        res = skip_qa_gate(
                            cfg,
                            db,
                            client,
                            target_id=target_id,
                            reason=str(body.get("reason") or ""),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)

    FleetHandler.invalidate_state_cache = _invalidate_state_cache  # type: ignore[attr-defined]
    FleetHandler.refresh_models_config = _refresh_models_config_if_changed  # type: ignore[attr-defined]
    return FleetHandler


def create_server(
    cfg: FleetConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    herdr: HerdrClient | None = None,
) -> FleetHTTPServer:
    ensure_builtin_pollers_registered()
    handler_cls = make_handler(cfg, herdr=herdr)
    server = FleetHTTPServer((host, port), handler_cls)
    server.invalidate_state_cache = getattr(handler_cls, "invalidate_state_cache", None)  # type: ignore[attr-defined]
    server.refresh_models_config = getattr(handler_cls, "refresh_models_config", None)  # type: ignore[attr-defined]
    return server


def _start_auto_dispatcher(
    cfg: FleetConfig,
    stop_event: threading.Event,
    *,
    interval_sec: float = 10.0,
    refresh_models_config=None,
) -> threading.Thread:
    """Background daemon loop keeping planners, wakeups, and ready subtasks 100% automatic."""
    client = HerdrClient()

    def _loop() -> None:
        while not stop_event.wait(interval_sec):
            if refresh_models_config is not None:
                try:
                    refresh_models_config()
                except Exception:
                    pass
            try:
                res = run_auto_dispatch_tick(cfg, client)
                if res.get("skipped"):
                    continue
                if res.get("planners") or res.get("launched") or res.get("woken") or res.get("healed"):
                    print(
                        f"[herdr-fleet auto-dispatch] planners={len(res.get('planners') or [])} "
                        f"launched={len(res.get('launched') or [])} woken={len(res.get('woken') or [])} "
                        f"healed={len(res.get('healed') or [])}",
                        flush=True,
                    )
                if res.get("errors"):
                    print(f"[herdr-fleet auto-dispatch] errors={res['errors']}", flush=True)
            except Exception as exc:
                print(f"[herdr-fleet auto-dispatch] tick error: {exc}", flush=True)

    th = threading.Thread(target=_loop, name="fleet-auto-dispatch", daemon=True)
    th.start()
    return th


def _start_poller_scheduler(
    cfg: FleetConfig,
    stop_event: threading.Event,
    *,
    interval_sec: float = 5.0,
    on_cycle=None,
) -> threading.Thread:
    """Background daemon loop executing due polling Agents and isolating per-tick failures."""
    ensure_builtin_pollers_registered()
    wait_sec = max(1.0, float(interval_sec or 5.0))

    def _loop() -> None:
        while not stop_event.wait(wait_sec):
            try:
                res = run_due_pollers(cfg)
                if res.get("executed_count") and on_cycle is not None:
                    try:
                        on_cycle()
                    except Exception:
                        pass
                if res.get("executed_count") or res.get("error_count"):
                    print(
                        f"[herdr-fleet poller] due={res.get('due_count', 0)} "
                        f"executed={res.get('executed_count', 0)} "
                        f"skipped={res.get('skipped_count', 0)} "
                        f"errors={res.get('error_count', 0)}",
                        flush=True,
                    )
            except Exception as exc:
                print(f"[herdr-fleet poller] tick error: {exc}", flush=True)

    th = threading.Thread(target=_loop, name="fleet-poller-scheduler", daemon=True)
    th.start()
    return th


def serve_forever(cfg: FleetConfig, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    server = create_server(cfg, host=host, port=port)
    stop_event = threading.Event()
    interval = max(5.0, float(cfg.poll_interval_sec or 5) * 2.0)
    _start_auto_dispatcher(
        cfg,
        stop_event,
        interval_sec=interval,
        refresh_models_config=getattr(server, "refresh_models_config", None),
    )
    _start_poller_scheduler(
        cfg,
        stop_event,
        interval_sec=5.0,
        on_cycle=getattr(server, "invalidate_state_cache", None),
    )
    print(f"[herdr-fleet] Web dashboard running at http://{host}:{port}", flush=True)
    print(f"[herdr-fleet] Auto-dispatch patrol active (every {interval:.0f}s)", flush=True)
    print("[herdr-fleet] Polling Agent scheduler active (every 5s)", flush=True)
    print(f"[herdr-fleet] Local HTML file: {DASHBOARD_HTML_PATH}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[herdr-fleet] Web server stopped.")
    finally:
        stop_event.set()
        server.server_close()
