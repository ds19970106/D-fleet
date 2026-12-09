"""Localhost-only HTTP API & static HTML server for the Herdr Fleet web dashboard."""

from __future__ import annotations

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

from .config import FleetConfig, remove_repo_from_config, upsert_repo_in_config
from .contexts import (
    build_planner_context_bundle,
    build_worker_context_bundle,
    delete_context,
    get_context,
    list_contexts,
    save_context,
)
from .dashboard import collect_pools_and_profiles, format_digest
from .db import FleetDB
from .git_ops import inspect_task_repo_changes, sanitize_slug
from .herdr_client import HerdrClient, activate_herdr_terminal_app
from .orchestrator import (
    cleanup_subtasks,
    close_followup_agent,
    correct_subtask,
    delete_task_and_resources,
    dispatch_ready,
    ensure_coordinator,
    finish_planner,
    pause_task,
    read_agent_output,
    record_test_review,
    resolve_live_target,
    resume_stalled_agent,
    resume_task,
    run_auto_dispatch_tick,
    send_message_to_agent,
    set_task_priority,
    spawn_followup_agent,
    spawn_merge_push_agent,
    spawn_test_reviewer,
    submit_task,
    submit_test_plan,
    sync_with_herdr,
)

MAX_UPLOAD_BYTES = 64 * 1024 * 1024  # 64 MB per file
MAX_ARTIFACT_PREVIEW_BYTES = 512 * 1024  # 512 KB preview cap
_HEX_HASH_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except Exception:
        return False


def _is_allowed_local_path(cfg: FleetConfig, candidate: Path) -> bool:
    allowed_roots = [cfg.state_dir, cfg.worktree_root, *(r.path for r in cfg.repos.values())]
    return any(_is_within(candidate, root) for root in allowed_roots)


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


def build_task_results_payload(
    cfg: FleetConfig,
    task_id: str,
    herdr: HerdrClient | None = None,
) -> dict[str, Any]:
    """Collect a task's deliverables, git integration branch diffs, active follow-up, and subtask reports."""
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        task = db.get_task(task_id)
        if not task:
            raise ValueError(f"Task not found: {task_id}")
        view = sync_with_herdr(cfg, db, client)
        subs = db.list_subtasks(task_id)

    active_followup = None
    active_merge_push = None
    unpushed_repos: set[str] = set()
    for vt in view.tasks:
        if vt["id"] == task_id:
            active_followup = vt.get("active_followup")
            active_merge_push = vt.get("active_merge_push")
            unpushed_repos = set(vt.get("changed_repos") or [])
            break

    # 1. Inspect per-repo integration branches and changed files
    integrations: list[dict[str, Any]] = []
    seen_repo_branches: set[tuple[str, str]] = set()
    git_changed_files: list[tuple[str, str, str]] = []  # (repo_name, branch, rel_path)

    for s in subs:
        repo_name = s["repo"]
        integ_branch = s.get("integration_branch") or f"fleet/{task_id.lower()}-integration"
        if repo_name not in cfg.repos or (repo_name, integ_branch) in seen_repo_branches:
            continue
        seen_repo_branches.add((repo_name, integ_branch))
        repo_cfg = cfg.repos[repo_name]
        if not repo_cfg.path.exists() or not _git_ref_exists(repo_cfg.path, integ_branch):
            continue

        base_ref = s.get("base_branch") or repo_cfg.default_base
        if not _git_ref_exists(repo_cfg.path, base_ref):
            base_ref = repo_cfg.default_base if _git_ref_exists(repo_cfg.path, repo_cfg.default_base) else "HEAD"

        _, diff_stat = _git_capture(repo_cfg.path, ["diff", "--stat", f"{base_ref}..{integ_branch}"])
        _, name_status = _git_capture(repo_cfg.path, ["diff", "--name-status", f"{base_ref}..{integ_branch}"])
        _, log_out = _git_capture(repo_cfg.path, ["log", "--oneline", "-n", "12", f"{base_ref}..{integ_branch}"])

        changed: list[dict[str, str]] = []
        for ln in name_status.splitlines():
            parts = ln.split("\t")
            if len(parts) >= 2:
                st_code = parts[0].strip()
                rel = parts[-1].strip()
                changed.append({"status": st_code, "path": rel})
                if not st_code.startswith("D"):
                    git_changed_files.append((repo_name, integ_branch, rel))

        integrations.append(
            {
                "repo": repo_name,
                "repo_path": str(repo_cfg.path),
                "integration_branch": integ_branch,
                "base_branch": base_ref,
                "diff_stat": diff_stat.strip(),
                "changed_files": changed,
                "commits": [ln.strip() for ln in log_out.splitlines() if ln.strip()],
                "merge_cmd": f"git -C {repo_cfg.path} merge {integ_branch}",
                "already_pushed": (repo_name not in unpushed_repos) if task.get("status") == "done" else False,
            }
        )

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
                elif repo_name in cfg.repos and _git_ref_exists(cfg.repos[repo_name].path, integ_branch):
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
) -> dict[str, Any]:
    """Return changed repositories, selectable target branches, remotes, and active merge-push state for a task."""
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        task = db.get_task(task_id)
        if not task:
            raise ValueError(f"Task not found: {task_id}")
        view = sync_with_herdr(cfg, db, client)
        subs = db.list_subtasks(task_id)

    active_merge_pushes: list[dict[str, Any]] = []
    for vt in view.tasks:
        if vt["id"] == task_id:
            active_merge_pushes = list(vt.get("active_merge_pushes") or [])
            break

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

    # Summary view -> open task report file if present, else reports directory
    if source == "summary" or (not raw_path and not repo_name):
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


def build_state_payload(cfg: FleetConfig, herdr: HerdrClient | None = None) -> dict[str, Any]:
    client = herdr or HerdrClient()
    with FleetDB(cfg.db_path) as db:
        view = sync_with_herdr(cfg, db, client)
        digest_md = format_digest(db)
        events = db.recent_events(limit=40)
        auth_pools, profiles = collect_pools_and_profiles(cfg, db, view)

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

    return {
        "herdr_connected": view.herdr_connected,
        "summary": {
            "total_agents": view.total_agents,
            "working": view.working,
            "idle": view.idle,
            "blocked": view.blocked,
            "done": view.done,
            "unknown": view.unknown,
            "max_active_agents": view.max_active_agents,
            "active_tasks": sum(
                1
                for t in view.tasks
                if t["status"] not in ("done", "cancelled", "paused")
                or t.get("display_status") in ("followup_working", "followup_blocked", "merging_push", "merge_push_blocked")
            ),
            "total_tasks": len(view.tasks),
        },
        "host_resources": host_res,
        "by_model": view.by_model,
        "auth_pools": auth_pools,
        "tasks": slim_tasks,
        "agents": view.agents,
        "alerts": view.alerts,
        "unmanaged_count": len(view.unmanaged_agents),
        "digest": digest_md,
        "events": events,
        "repos": repos,
        "profiles": profiles,
    }


class FleetHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64


def make_handler(cfg: FleetConfig, herdr: HerdrClient | None = None):
    client = herdr or HerdrClient()
    use_state_cache = isinstance(client, HerdrClient)
    state_lock = threading.Lock()
    state_cache: dict[str, Any] = {"payload": None, "ts": 0.0, "refreshing": False}
    state_ttl_sec = 2.0

    def _invalidate_state_cache() -> None:
        state_cache["ts"] = 0.0

    def _get_state_payload_fast(force: bool = False) -> dict[str, Any]:
        if not use_state_cache:
            return build_state_payload(cfg, client)
        now = time.monotonic()
        cached_payload = state_cache["payload"]
        cached_age = now - float(state_cache["ts"])
        if not force and cached_payload is not None and cached_age < state_ttl_sec:
            return cached_payload
        # Stale-while-revalidate: if another request is already syncing, never pile up threads
        if not force and state_cache["refreshing"] and cached_payload is not None and cached_age < 30.0:
            return cached_payload
        with state_lock:
            now2 = time.monotonic()
            cached_payload2 = state_cache["payload"]
            if not force and cached_payload2 is not None and (now2 - float(state_cache["ts"])) < state_ttl_sec:
                return cached_payload2
            state_cache["refreshing"] = True
            try:
                fresh = build_state_payload(cfg, client)
                state_cache["payload"] = fresh
                state_cache["ts"] = time.monotonic()
                return fresh
            finally:
                state_cache["refreshing"] = False

    class FleetHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            # Keep server stdout quiet unless debugging
            pass

        def _send_cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Filename, X-Mime-Type")

        def _should_gzip(self, body_len: int) -> bool:
            if body_len < 2048:
                return False
            ae = (self.headers.get("Accept-Encoding") or "").lower()
            return "gzip" in ae

        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            use_gzip = self._should_gzip(len(body))
            if use_gzip:
                body = gzip.compress(body, compresslevel=5)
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

        def _send_html(self, path: Path) -> None:
            if not path.exists():
                self._send_json({"error": f"HTML file missing: {path}"}, status=HTTPStatus.NOT_FOUND)
                return
            body = path.read_bytes()
            use_gzip = self._should_gzip(len(body))
            if use_gzip:
                body = gzip.compress(body, compresslevel=5)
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

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self._send_cors()
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/dashboard.html", "/index.html"):
                self._send_html(DASHBOARD_HTML_PATH)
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
            if parsed.path == "/api/state":
                qs = parse_qs(parsed.query)
                force = (qs.get("force") or [""])[0] in ("1", "true")
                try:
                    self._send_json(_get_state_payload_fast(force=force))
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/task/results":
                qs = parse_qs(parsed.query)
                task_id = (qs.get("task_id") or [""])[0].strip()
                if not task_id:
                    self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                    return
                try:
                    self._send_json(build_task_results_payload(cfg, task_id, herdr=client))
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
                    self._send_json(build_merge_push_info_payload(cfg, task_id, herdr=client))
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

            body = self._read_json_body()
            try:
                if parsed.path == "/api/focus":
                    target = str(body.get("target") or "").strip()
                    pane_id = str(body.get("pane_id") or "").strip()
                    activate_app = bool(body.get("activate_app", True))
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
                    want_focus = bool(body.get("focus", True))
                    res = ensure_coordinator(cfg, client, focus=want_focus)
                    if want_focus and isinstance(client, HerdrClient):
                        activate_herdr_terminal_app()
                    self._send_json({"ok": True, "result": res})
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
                    dedup_key = str(body.get("request_id") or "").strip() or None
                    async_planner = bool(body.get("async_planner", True))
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
                    with FleetDB(cfg.db_path) as db:
                        res = delete_task_and_resources(cfg, db, client, task_id)
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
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
                    async_disp = bool(body.get("async_dispatch", isinstance(client, HerdrClient)))
                    with FleetDB(cfg.db_path) as db:
                        res = resume_task(
                            cfg,
                            db,
                            client,
                            task_id,
                            auto_dispatch=bool(body.get("auto_dispatch", True)),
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

                if parsed.path == "/api/task/followup":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    want_focus = bool(body.get("focus", True))
                    with FleetDB(cfg.db_path) as db:
                        res = spawn_followup_agent(
                            cfg,
                            db,
                            client,
                            task_id,
                            deliverable_path=str(body.get("deliverable_path") or ""),
                            deliverable_name=str(body.get("deliverable_name") or ""),
                            repo_name=str(body.get("repo") or ""),
                            git_ref=str(body.get("ref") or ""),
                            profile_name=str(body.get("profile") or ""),
                            question=str(body.get("question") or ""),
                            attachments=[str(x).strip() for x in (body.get("attachments") or []) if str(x).strip()],
                            focus=want_focus,
                        )
                    if want_focus and isinstance(client, HerdrClient):
                        activate_herdr_terminal_app()
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                if parsed.path == "/api/task/merge-push":
                    task_id = str(body.get("task_id") or "").strip()
                    if not task_id:
                        self._send_json({"error": "task_id required"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    raw_targets = body.get("targets")
                    targets_list = raw_targets if isinstance(raw_targets, list) else None
                    want_focus = bool(body.get("focus", True))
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
                    all_done = bool(body.get("all_done", False))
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
                    saved_doc = save_context(cfg.contexts_dir, body, original_id=original_id)
                    with FleetDB(cfg.db_path) as db:
                        db.add_event(
                            "context_saved",
                            f"Saved {saved_doc.layer} context '{saved_doc.id}' ({saved_doc.title})",
                        )
                    self._send_json({"ok": True, "context": saved_doc.to_dict()})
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
                    else:
                        role = "planner"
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
                            close_reviewer=bool(body.get("close_reviewer", True)),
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
                            deliver=bool(body.get("deliver", True)),
                        )
                    _invalidate_state_cache()
                    self._send_json({"ok": True, "result": res})
                    return

                self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)

    return FleetHandler


def create_server(
    cfg: FleetConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    herdr: HerdrClient | None = None,
) -> FleetHTTPServer:
    handler_cls = make_handler(cfg, herdr=herdr)
    return FleetHTTPServer((host, port), handler_cls)


def _start_auto_dispatcher(
    cfg: FleetConfig,
    stop_event: threading.Event,
    *,
    interval_sec: float = 10.0,
) -> threading.Thread:
    """Background daemon loop keeping planners, wakeups, and ready subtasks 100% automatic."""
    client = HerdrClient()

    def _loop() -> None:
        while not stop_event.wait(interval_sec):
            try:
                res = run_auto_dispatch_tick(cfg, client)
                if res.get("skipped"):
                    continue
                if res.get("planners") or res.get("launched") or res.get("woken"):
                    print(
                        f"[herdr-fleet auto-dispatch] planners={len(res.get('planners') or [])} "
                        f"launched={len(res.get('launched') or [])} woken={len(res.get('woken') or [])}",
                        flush=True,
                    )
                if res.get("errors"):
                    print(f"[herdr-fleet auto-dispatch] errors={res['errors']}", flush=True)
            except Exception as exc:
                print(f"[herdr-fleet auto-dispatch] tick error: {exc}", flush=True)

    th = threading.Thread(target=_loop, name="fleet-auto-dispatch", daemon=True)
    th.start()
    return th


def serve_forever(cfg: FleetConfig, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    server = create_server(cfg, host=host, port=port)
    stop_event = threading.Event()
    interval = max(5.0, float(cfg.poll_interval_sec or 5) * 2.0)
    _start_auto_dispatcher(cfg, stop_event, interval_sec=interval)
    print(f"[herdr-fleet] Web dashboard running at http://{host}:{port}", flush=True)
    print(f"[herdr-fleet] Auto-dispatch patrol active (every {interval:.0f}s)", flush=True)
    print(f"[herdr-fleet] Local HTML file: {DASHBOARD_HTML_PATH}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[herdr-fleet] Web server stopped.")
    finally:
        stop_event.set()
        server.server_close()
