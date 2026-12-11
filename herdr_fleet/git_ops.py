"""Git worktree lifecycle, write-scope conflict checks, and serialized build locks."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import fcntl
import hashlib
import os
import re
import shutil
import subprocess
import threading
import time
from typing import TYPE_CHECKING, Any

from .config import get_pool_slot_env

if TYPE_CHECKING:
    from .config import RepoConfig


class GitOpsError(RuntimeError):
    """Raised when git worktree creation or removal fails."""


def sanitize_slug(raw: str, max_len: int = 24) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", raw.strip().lower()).strip("-_")
    if not cleaned:
        cleaned = "item"
    return cleaned[:max_len].rstrip("-_") or "item"


def make_agent_name(task_id: str, subtask_id: str, profile_label: str) -> str:
    """Build a valid Herdr agent name matching [a-z][a-z0-9_-]{0,31}.

    Names already within 32 chars keep the exact readable ``<task>-<subtask>-<profile>``
    format. Longer names append a deterministic short hash (preserving trailing
    ``-tr<N>`` review tags) so long subtask IDs and their ``-trN`` reviewers never
    collide after 32-char truncation.
    """
    raw_task = task_id.strip().lower()
    raw_sub = subtask_id.strip().lower()
    base = f"{raw_task}-{raw_sub}-{sanitize_slug(profile_label, 10)}"
    cleaned = re.sub(r"[^a-z0-9_-]+", "-", base)
    if not cleaned or not cleaned[0].isalpha():
        cleaned = "a-" + cleaned
    if len(cleaned) <= 32:
        return cleaned.rstrip("-_")

    clean_sub = re.sub(r"[^a-z0-9_-]+", "-", raw_sub).strip("-_")
    digest = hashlib.sha1(
        f"{raw_task}|{raw_sub}|{profile_label.strip().lower()}".encode("utf-8")
    ).hexdigest()[:5]
    tag_match = re.search(r"-(tr\d+)$", clean_sub)
    if tag_match and len(tag_match.group(1)) <= 8:
        tail = f"-{tag_match.group(1)}-{digest}"
    else:
        tail = f"-{digest}"
    max_prefix = max(1, 32 - len(tail))
    prefix = cleaned[:max_prefix].rstrip("-_")
    if not prefix or not prefix[0].isalpha():
        prefix = "a"
    return f"{prefix}{tail}"[:32].rstrip("-_")


def normalize_scope_entry(entry: str) -> str:
    norm = entry.strip().replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm.rstrip("/")


def scopes_overlap(scope_a: list[str], scope_b: list[str]) -> bool:
    """Return True if two write-scope declarations could touch the same path.

    Empty write_scope is treated conservatively as repo-wide ('*') when compared
    against another empty or non-empty scope in the same repo.
    """
    norm_a = [normalize_scope_entry(x) for x in scope_a if x.strip()]
    norm_b = [normalize_scope_entry(x) for x in scope_b if x.strip()]
    if not norm_a or not norm_b:
        return True
    for a in norm_a:
        if a in ("*", "."):
            return True
        for b in norm_b:
            if b in ("*", "."):
                return True
            if a == b or a.startswith(b + "/") or b.startswith(a + "/"):
                return True
    return False


def create_worktree(
    *,
    repo_path: Path,
    worktree_path: Path,
    branch: str,
    base_ref: str = "main",
) -> Path:
    """Create an isolated git worktree without disturbing the main checkout."""
    worktree_path.parent.mkdir(parents=True, exist_ok=True)
    if worktree_path.exists():
        # Reuse if already registered as a valid git worktree
        check = subprocess.run(
            ["git", "-C", str(worktree_path), "rev-parse", "--is-inside-work-tree"],
            capture_output=True,
            text=True,
        )
        if check.returncode == 0:
            return worktree_path
        raise GitOpsError(f"Worktree path exists and is not a git worktree: {worktree_path}")

    # Resolve base ref: fall back to HEAD if requested base does not exist locally
    ref_check = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", base_ref],
        capture_output=True,
        text=True,
    )
    resolved_base = base_ref if ref_check.returncode == 0 else "HEAD"

    branch_exists = (
        subprocess.run(
            ["git", "-C", str(repo_path), "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"],
            capture_output=True,
        ).returncode
        == 0
    )
    if branch_exists:
        cmd = ["git", "-C", str(repo_path), "worktree", "add", str(worktree_path), branch]
    else:
        cmd = [
            "git",
            "-C",
            str(repo_path),
            "worktree",
            "add",
            "-b",
            branch,
            str(worktree_path),
            resolved_base,
        ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise GitOpsError(f"git worktree add failed: {proc.stderr.strip() or proc.stdout.strip()}")
    return worktree_path


_BASE_SYNC_CACHE: dict[tuple[str, str, str], tuple[float, dict[str, Any]]] = {}
_BASE_SYNC_CACHE_LOCK = threading.Lock()
_BASE_SYNC_TTL_SEC = 60.0


def _run_git_capture(
    repo_path: Path,
    args: list[str],
    *,
    timeout: float | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_path), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


def _base_sync_cache_get(key: tuple[str, str, str], *, force: bool) -> dict[str, Any] | None:
    if force:
        return None
    now = time.monotonic()
    with _BASE_SYNC_CACHE_LOCK:
        cached = _BASE_SYNC_CACHE.get(key)
        if cached is None:
            return None
        ts, payload = cached
        if now - ts >= _BASE_SYNC_TTL_SEC:
            _BASE_SYNC_CACHE.pop(key, None)
            return None
        return dict(payload)


def _base_sync_cache_put(key: tuple[str, str, str], payload: dict[str, Any]) -> None:
    with _BASE_SYNC_CACHE_LOCK:
        _BASE_SYNC_CACHE[key] = (time.monotonic(), dict(payload))


def _list_remotes(repo_path: Path) -> list[str]:
    proc = _run_git_capture(repo_path, ["remote"])
    if proc.returncode != 0:
        return []
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def _worktree_branch_map(repo_path: Path) -> dict[str, str]:
    """Map resolved worktree path -> checked out branch ref (empty for detached)."""
    proc = _run_git_capture(repo_path, ["worktree", "list", "--porcelain"])
    if proc.returncode != 0:
        return {}
    mapping: dict[str, str] = {}
    for block in proc.stdout.split("\n\n"):
        wt_path = ""
        branch_ref = ""
        for line in block.strip().splitlines():
            if line.startswith("worktree "):
                wt_path = line[len("worktree "):].strip()
            elif line.startswith("branch "):
                branch_ref = line[len("branch "):].strip()
        if not wt_path:
            continue
        try:
            resolved = str(Path(wt_path).resolve())
        except OSError:
            resolved = wt_path
        mapping[resolved] = branch_ref
    return mapping


def _cached_or_compute_base_sync(
    repo_path: Path,
    base_branch: str,
    *,
    remote: str,
    fetch_timeout: float,
    force: bool,
) -> dict[str, Any]:
    resolved_repo = str(repo_path.resolve())
    key = (resolved_repo, base_branch, remote)
    cached = _base_sync_cache_get(key, force=force)
    if cached is not None:
        return cached

    remotes = _list_remotes(repo_path)
    effective_remote = remote
    if not effective_remote:
        if "origin" in remotes:
            effective_remote = "origin"
        elif remotes:
            effective_remote = remotes[0]
        else:
            result: dict[str, Any] = {
                "status": "no_remote",
                "base_ref": base_branch,
                "behind": 0,
                "ahead": 0,
                "remote": "",
            }
            _base_sync_cache_put(key, result)
            return result

    # Cache key uses the caller-supplied remote so empty-remote calls share one fetch;
    # refresh the key with the resolved remote for subsequent lookups.
    effective_key = (resolved_repo, base_branch, effective_remote)
    if effective_key != key:
        cached = _base_sync_cache_get(effective_key, force=force)
        if cached is not None:
            _base_sync_cache_put(key, cached)
            return cached

    refspec = f"+refs/heads/{base_branch}:refs/remotes/{effective_remote}/{base_branch}"
    fetch_env = dict(os.environ)
    fetch_env["GIT_TERMINAL_PROMPT"] = "0"
    try:
        fetch_proc = _run_git_capture(
            repo_path,
            ["fetch", effective_remote, refspec],
            timeout=fetch_timeout,
            env=fetch_env,
        )
    except subprocess.TimeoutExpired as exc:
        raise GitOpsError(
            f"git fetch timed out after {fetch_timeout:.1f}s for {effective_remote}/{base_branch}"
        ) from exc
    if fetch_proc.returncode != 0:
        detail = (fetch_proc.stderr or fetch_proc.stdout or "").strip()
        lowered = detail.lower()
        if "couldn't find remote ref" in lowered or "could not find remote ref" in lowered:
            result = {
                "status": "no_remote_ref",
                "base_ref": base_branch,
                "behind": 0,
                "ahead": 0,
                "remote": effective_remote,
            }
            _base_sync_cache_put(key, result)
            _base_sync_cache_put(effective_key, result)
            return result
        raise GitOpsError(
            f"git fetch failed for {effective_remote}/{base_branch}: {detail or 'unknown error'}"
        )

    remote_ref = f"refs/remotes/{effective_remote}/{base_branch}"
    remote_sha_proc = _run_git_capture(repo_path, ["rev-parse", "--verify", "--quiet", remote_ref])
    if remote_sha_proc.returncode != 0:
        result = {
            "status": "no_remote_ref",
            "base_ref": base_branch,
            "behind": 0,
            "ahead": 0,
            "remote": effective_remote,
        }
        _base_sync_cache_put(key, result)
        _base_sync_cache_put(effective_key, result)
        return result
    remote_sha = remote_sha_proc.stdout.strip()

    local_ref = f"refs/heads/{base_branch}"
    local_sha_proc = _run_git_capture(repo_path, ["rev-parse", "--verify", "--quiet", local_ref])
    if local_sha_proc.returncode != 0:
        result = {
            "status": "remote_only",
            "base_ref": f"{effective_remote}/{base_branch}",
            "behind": 0,
            "ahead": 0,
            "remote": effective_remote,
            "remote_sha": remote_sha,
        }
        _base_sync_cache_put(key, result)
        _base_sync_cache_put(effective_key, result)
        return result
    local_sha = local_sha_proc.stdout.strip()

    if local_sha == remote_sha:
        result = {
            "status": "up_to_date",
            "base_ref": base_branch,
            "behind": 0,
            "ahead": 0,
            "remote": effective_remote,
            "local_sha": local_sha,
            "remote_sha": remote_sha,
        }
        _base_sync_cache_put(key, result)
        _base_sync_cache_put(effective_key, result)
        return result

    count_proc = _run_git_capture(
        repo_path,
        ["rev-list", "--left-right", "--count", f"{local_ref}...{remote_ref}"],
    )
    if count_proc.returncode != 0:
        raise GitOpsError(
            f"git rev-list failed for {base_branch}...{effective_remote}/{base_branch}: "
            f"{(count_proc.stderr or '').strip()}"
        )
    try:
        ahead, behind = (int(part) for part in count_proc.stdout.strip().split())
    except (TypeError, ValueError) as exc:
        raise GitOpsError(
            f"unexpected git rev-list output for {base_branch}: {count_proc.stdout.strip()!r}"
        ) from exc

    if behind == 0:
        result = {
            "status": "ahead",
            "base_ref": base_branch,
            "behind": 0,
            "ahead": ahead,
            "remote": effective_remote,
            "local_sha": local_sha,
            "remote_sha": remote_sha,
        }
        _base_sync_cache_put(key, result)
        _base_sync_cache_put(effective_key, result)
        return result

    if ahead > 0:
        raise GitOpsError(
            f"base branch '{base_branch}' has diverged from {effective_remote}/{base_branch} "
            f"(ahead={ahead}, behind={behind}); manual rebase/merge required before dispatch"
        )

    wt_branches = _worktree_branch_map(repo_path)
    base_full_ref = f"refs/heads/{base_branch}"
    checked_out_elsewhere = any(ref == base_full_ref for ref in wt_branches.values())
    current_branch_ref = wt_branches.get(resolved_repo, "")
    checked_out_here = current_branch_ref == base_full_ref

    if checked_out_here:
        status_proc = _run_git_capture(
            repo_path, ["status", "--porcelain", "--untracked-files=no"]
        )
        if status_proc.returncode == 0 and not status_proc.stdout.strip():
            ff_proc = _run_git_capture(repo_path, ["merge", "--ff-only", remote_ref])
            if ff_proc.returncode == 0:
                result = {
                    "status": "fast_forwarded",
                    "base_ref": base_branch,
                    "behind": behind,
                    "ahead": 0,
                    "remote": effective_remote,
                    "local_sha": remote_sha,
                    "remote_sha": remote_sha,
                }
                _base_sync_cache_put(key, result)
                _base_sync_cache_put(effective_key, result)
                return result

    if not checked_out_elsewhere:
        update_proc = _run_git_capture(
            repo_path, ["update-ref", local_ref, remote_sha, local_sha]
        )
        if update_proc.returncode == 0:
            result = {
                "status": "fast_forwarded",
                "base_ref": base_branch,
                "behind": behind,
                "ahead": 0,
                "remote": effective_remote,
                "local_sha": remote_sha,
                "remote_sha": remote_sha,
            }
            _base_sync_cache_put(key, result)
            _base_sync_cache_put(effective_key, result)
            return result

    result = {
        "status": "remote_ahead_used",
        "base_ref": f"{effective_remote}/{base_branch}",
        "behind": behind,
        "ahead": 0,
        "remote": effective_remote,
        "local_sha": local_sha,
        "remote_sha": remote_sha,
    }
    _base_sync_cache_put(key, result)
    _base_sync_cache_put(effective_key, result)
    return result


def sync_base_branch(
    repo_path: Path,
    base_branch: str,
    *,
    remote: str = "",
    fetch_timeout: float = 45.0,
    force: bool = False,
) -> dict[str, Any]:
    """Fetch a base branch and guarantee it is not behind its remote tracking branch.

    Returns a dict with at least ``status``, ``base_ref``, ``behind`` and ``ahead``.
    Calls are cached for 60 seconds per (repo, base, remote) unless ``force=True``.
    """
    return _cached_or_compute_base_sync(
        repo_path,
        base_branch,
        remote=remote,
        fetch_timeout=fetch_timeout,
        force=force,
    )


def _validate_safe_relpath(rel: str, root: Path | None = None) -> Path:
    """Validate that `rel` is a safe relative path without traversal, absolute root, or root escape."""
    raw = str(rel or "").strip()
    if not raw or "\x00" in raw:
        raise ValueError(f"Empty or invalid relative path: {rel!r}")
    if raw.startswith(("/", "\\", "~")):
        raise ValueError(f"Absolute or home-relative path rejected: {rel!r}")
    norm_slashes = raw.replace("\\", "/")
    raw_segments = [seg for seg in norm_slashes.split("/") if seg]
    if not raw_segments or any(seg == ".." for seg in raw_segments):
        raise ValueError(f"Parent traversal path rejected: {rel!r}")
    clean_parts = [seg for seg in raw_segments if seg != "."]
    if not clean_parts:
        raise ValueError(f"Root-only relative path rejected: {rel!r}")
    rel_path = Path(*clean_parts)
    if rel_path.is_absolute() or ".." in rel_path.parts:
        raise ValueError(f"Unsafe relative path rejected: {rel!r}")
    if root is not None:
        root_resolved = root.resolve()
        candidate_resolved = (root / rel_path).resolve()
        try:
            candidate_resolved.relative_to(root_resolved)
        except ValueError as exc:
            raise ValueError(f"Path escapes root {root_resolved}: {rel!r}") from exc
        if candidate_resolved == root_resolved:
            raise ValueError(f"Path resolves to root itself: {rel!r}")
    return rel_path


def _ensure_parent_within_root(root: Path, safe_rel: Path) -> None:
    """Ensure the parent directory of `root / safe_rel` resolves inside `root` without following the leaf."""
    root_resolved = root.resolve()
    parent = (root / safe_rel).parent
    parent_resolved = parent.resolve()
    try:
        parent_resolved.relative_to(root_resolved)
    except ValueError as exc:
        raise ValueError(f"Parent path escapes root {root_resolved}: {safe_rel}") from exc


def _unlink_worktree_symlinks(
    worktree_path: Path,
    seed_symlinks: list[str] | None = None,
) -> list[str]:
    """Unlink registered seed symlinks and top-level build-cache symlinks before removing a worktree."""
    if not worktree_path.exists():
        return []
    unlinked: list[str] = []
    candidates: list[Path] = []
    for rel in seed_symlinks or []:
        try:
            safe_rel = _validate_safe_relpath(rel)
            _ensure_parent_within_root(worktree_path, safe_rel)
        except ValueError:
            continue
        candidates.append(worktree_path / safe_rel)
    for name in _BUILD_CACHE_NAMES:
        candidates.append(worktree_path / name)

    seen: set[str] = set()
    for p in candidates:
        key = str(p)
        if key in seen:
            continue
        seen.add(key)
        try:
            if p.is_symlink():
                p.unlink()
                unlinked.append(key)
        except OSError:
            pass
    return unlinked


def init_worktree_submodules(repo_path: Path, worktree_path: Path) -> list[str]:
    """Initialize git submodules in a worktree, reusing local main-repo objects via --reference."""
    gitmodules = worktree_path / ".gitmodules"
    if not gitmodules.is_file():
        return []

    proc = subprocess.run(
        ["git", "config", "--file", str(gitmodules), "--get-regexp", r"^submodule\..*\.path$"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return []

    entries: list[tuple[str, str]] = []
    for line in (proc.stdout or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split(None, 1)
        if len(parts) == 2 and parts[1].strip():
            entries.append((parts[0].strip(), parts[1].strip()))

    if not entries:
        return []

    url_map: dict[str, str] = {}
    url_proc = subprocess.run(
        ["git", "config", "--file", str(gitmodules), "--get-regexp", r"^submodule\..*\.url$"],
        capture_output=True,
        text=True,
    )
    if url_proc.returncode == 0:
        for line in (url_proc.stdout or "").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            parts = stripped.split(None, 1)
            if len(parts) == 2 and parts[0].endswith(".url"):
                url_map[parts[0][:-4]] = parts[1].strip()

    initialized: list[str] = []
    for path_key, sub_path in entries:
        safe_sub = _validate_safe_relpath(sub_path, root=worktree_path)
        sub_prefix = path_key[:-5] if path_key.endswith(".path") else ""
        sub_url = url_map.get(sub_prefix, "")
        is_local_url = bool(
            sub_url
            and (
                sub_url.startswith(("file://", "/", "./", "../"))
                or Path(sub_url).expanduser().exists()
            )
        )
        git_base = ["git"]
        if is_local_url:
            git_base.extend(["-c", "protocol.file.allow=always"])
        git_base.extend(["-C", str(worktree_path)])

        ref_dir = repo_path / safe_sub
        ok = False
        last_err = ""
        if ref_dir.is_dir() and (ref_dir / ".git").exists():
            ref_cmd = [
                *git_base,
                "submodule",
                "update",
                "--init",
                "--recursive",
                "--reference",
                str(ref_dir),
                "--",
                sub_path,
            ]
            ref_res = subprocess.run(ref_cmd, capture_output=True, text=True)
            if ref_res.returncode == 0:
                ok = True
            else:
                last_err = ref_res.stderr.strip() or ref_res.stdout.strip()

        if not ok:
            fb_cmd = [
                *git_base,
                "submodule",
                "update",
                "--init",
                "--recursive",
                "--",
                sub_path,
            ]
            fb_res = subprocess.run(fb_cmd, capture_output=True, text=True)
            if fb_res.returncode == 0:
                ok = True
            else:
                last_err = fb_res.stderr.strip() or fb_res.stdout.strip() or last_err

        if not ok:
            raise GitOpsError(f"git submodule update failed for '{sub_path}': {last_err}")
        initialized.append(sub_path)

    return initialized


def _cow_merge_dir(src_dir: Path, dst_dir: Path) -> tuple[int, list[str]]:
    """APFS CoW-clone missing entries from `src_dir` into existing `dst_dir` without overwriting existing files."""
    cloned_count = 0
    warnings: list[str] = []
    for child in sorted(src_dir.iterdir(), key=lambda p: p.name):
        dst_child = dst_dir / child.name
        if not dst_child.exists() and not dst_child.is_symlink():
            proc = subprocess.run(
                ["/bin/cp", "-cR", str(child), str(dst_child)],
                capture_output=True,
                text=True,
            )
            if proc.returncode == 0:
                cloned_count += 1
            else:
                err = proc.stderr.strip() or proc.stdout.strip() or f"rc={proc.returncode}"
                warnings.append(f"cp -cR failed for {child} -> {dst_child}: {err}")
        elif (
            child.is_dir()
            and not child.is_symlink()
            and dst_child.is_dir()
            and not dst_child.is_symlink()
        ):
            sub_count, sub_warns = _cow_merge_dir(child, dst_child)
            cloned_count += sub_count
            warnings.extend(sub_warns)
    return cloned_count, warnings


def seed_worktree_caches(
    repo_cfg: RepoConfig,
    worktree_path: Path,
    locks_dir: Path,
) -> dict[str, Any]:
    """Warm a worktree using APFS CoW clones and optional read-only symlinks under a shared seed lock."""
    result: dict[str, list[str]] = {
        "copied": [],
        "symlinked": [],
        "skipped": [],
        "rejected": [],
        "warnings": [],
    }
    if not worktree_path.exists():
        result["warnings"].append(f"worktree does not exist: {worktree_path}")
        return result

    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_file = locks_dir / f"{sanitize_slug(repo_cfg.name, 32)}.seed.lock"
    src_root = Path(repo_cfg.seed_source).expanduser() if repo_cfg.seed_source else repo_cfg.path

    with lock_file.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_SH)
        try:
            wt_dev = os.stat(worktree_path).st_dev

            for raw_rel in repo_cfg.seed_copy_cow:
                try:
                    safe_rel = _validate_safe_relpath(raw_rel)
                except ValueError as exc:
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"rejected unsafe seed_copy_cow path {raw_rel!r}: {exc}")
                    continue

                src = src_root / safe_rel
                if not src.exists() and not src.is_symlink():
                    result["skipped"].append(str(safe_rel))
                    continue

                try:
                    _validate_safe_relpath(str(safe_rel), root=src_root)
                except ValueError as exc:
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"rejected escaping seed_copy_cow source {raw_rel!r}: {exc}")
                    continue

                if not src.exists():
                    result["skipped"].append(str(safe_rel))
                    continue

                dst = worktree_path / safe_rel
                try:
                    _ensure_parent_within_root(worktree_path, safe_rel)
                except ValueError as exc:
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"rejected escaping seed_copy_cow target {raw_rel!r}: {exc}")
                    continue

                if dst.is_symlink():
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"refusing to write CoW clone into existing symlink: {safe_rel}")
                    continue

                try:
                    src_dev = os.stat(src).st_dev
                except OSError as exc:
                    result["skipped"].append(str(safe_rel))
                    result["warnings"].append(f"failed to stat seed source {src}: {exc}")
                    continue

                if src_dev != wt_dev:
                    result["skipped"].append(str(safe_rel))
                    result["warnings"].append(
                        f"cross-volume seed_copy_cow skipped (no CoW across devices): {safe_rel}"
                    )
                    continue

                if not dst.exists():
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    proc = subprocess.run(
                        ["/bin/cp", "-cR", str(src), str(dst)],
                        capture_output=True,
                        text=True,
                    )
                    if proc.returncode == 0:
                        result["copied"].append(str(safe_rel))
                    else:
                        err = proc.stderr.strip() or proc.stdout.strip() or f"rc={proc.returncode}"
                        result["skipped"].append(str(safe_rel))
                        result["warnings"].append(f"cp -cR failed for {safe_rel}: {err}")
                elif src.is_dir() and dst.is_dir():
                    cloned_cnt, merge_warns = _cow_merge_dir(src, dst)
                    result["warnings"].extend(merge_warns)
                    if cloned_cnt > 0:
                        result["copied"].append(str(safe_rel))
                    else:
                        result["skipped"].append(str(safe_rel))
                else:
                    result["skipped"].append(str(safe_rel))

            for raw_rel in repo_cfg.seed_symlinks:
                try:
                    safe_rel = _validate_safe_relpath(raw_rel)
                except ValueError as exc:
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"rejected unsafe seed_symlinks path {raw_rel!r}: {exc}")
                    continue

                src = src_root / safe_rel
                if not src.exists() and not src.is_symlink():
                    result["skipped"].append(str(safe_rel))
                    continue

                try:
                    _validate_safe_relpath(str(safe_rel), root=src_root)
                    _ensure_parent_within_root(worktree_path, safe_rel)
                except ValueError as exc:
                    result["rejected"].append(str(raw_rel))
                    result["warnings"].append(f"rejected escaping seed_symlinks path {raw_rel!r}: {exc}")
                    continue

                if not src.exists():
                    result["skipped"].append(str(safe_rel))
                    continue

                dst = worktree_path / safe_rel
                if dst.exists() or dst.is_symlink():
                    result["skipped"].append(str(safe_rel))
                    continue

                dst.parent.mkdir(parents=True, exist_ok=True)
                os.symlink(src, dst)
                result["symlinked"].append(str(safe_rel))
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    return result


def compute_pool_slot_paths(
    pool_root: Path,
    repo_name: str,
    pool_size: int,
) -> list[tuple[str, Path]]:
    """Generate canonical (slot_id, slot_path) pairs for a repository worktree pool."""
    count = max(0, int(pool_size or 0))
    root = Path(pool_root).expanduser()
    repo_slug = sanitize_slug(repo_name, 32)
    return [
        (f"{repo_name}:{i:02d}", root / repo_slug / f"slot-{i:02d}")
        for i in range(1, count + 1)
    ]


def is_pool_slot_path(worktree_path: str | Path | None, pool_root: Path) -> bool:
    """Return True if `worktree_path` resolves strictly inside `pool_root`."""
    if worktree_path is None:
        return False
    raw = str(worktree_path).strip()
    if not raw:
        return False
    try:
        wt_resolved = Path(raw).expanduser().resolve()
        root_resolved = Path(pool_root).expanduser().resolve()
    except OSError:
        return False
    return wt_resolved != root_resolved and wt_resolved.is_relative_to(root_resolved)


def _is_valid_git_worktree(path: Path) -> bool:
    if not path.is_dir() or not (path / ".git").exists():
        return False
    proc = subprocess.run(
        ["git", "-C", str(path), "rev-parse", "--is-inside-work-tree"],
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0 and (proc.stdout or "").strip() == "true"


def _resolve_base_ref(repo_path: Path, base_ref: str) -> str:
    candidate = str(base_ref or "").strip()
    if candidate:
        ref_check = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "--verify", candidate],
            capture_output=True,
            text=True,
        )
        if ref_check.returncode == 0:
            return candidate
    return "HEAD"


def _resolve_git_dir(worktree_path: Path) -> Path | None:
    proc = subprocess.run(
        ["git", "-C", str(worktree_path), "rev-parse", "--git-dir"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return None
    raw = (proc.stdout or "").strip()
    if not raw:
        return None
    gd = Path(raw)
    if not gd.is_absolute():
        gd = (worktree_path / gd).resolve()
    return gd


def _clear_stale_git_state(worktree_path: Path) -> list[str]:
    """Remove stale index.lock in real worktree gitdir and abort residual merge/rebase/cherry-pick."""
    cleaned: list[str] = []
    gd = _resolve_git_dir(worktree_path)
    if gd is None:
        return cleaned

    index_lock = gd / "index.lock"
    if index_lock.exists() or index_lock.is_symlink():
        try:
            index_lock.unlink()
            cleaned.append(str(index_lock))
        except OSError:
            pass

    if (gd / "MERGE_HEAD").exists():
        res = subprocess.run(
            ["git", "-C", str(worktree_path), "merge", "--abort"],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            for name in ("MERGE_HEAD", "MERGE_MSG", "MERGE_MODE", "SQUASH_MSG"):
                p = gd / name
                if p.exists():
                    try:
                        p.unlink()
                    except OSError:
                        pass
        cleaned.append("merge_abort")

    if (gd / "rebase-merge").exists() or (gd / "rebase-apply").exists():
        subprocess.run(
            ["git", "-C", str(worktree_path), "rebase", "--abort"],
            capture_output=True,
            text=True,
        )
        cleaned.append("rebase_abort")

    if (gd / "CHERRY_PICK_HEAD").exists():
        res = subprocess.run(
            ["git", "-C", str(worktree_path), "cherry-pick", "--abort"],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0 and (gd / "CHERRY_PICK_HEAD").exists():
            try:
                (gd / "CHERRY_PICK_HEAD").unlink()
            except OSError:
                pass
        cleaned.append("cherry_pick_abort")

    if (gd / "REVERT_HEAD").exists():
        res = subprocess.run(
            ["git", "-C", str(worktree_path), "revert", "--abort"],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0 and (gd / "REVERT_HEAD").exists():
            try:
                (gd / "REVERT_HEAD").unlink()
            except OSError:
                pass
        cleaned.append("revert_abort")

    return cleaned


def _normalize_preserve_entries(pool_preserve: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in pool_preserve or []:
        try:
            safe_rel = _validate_safe_relpath(raw)
        except ValueError:
            continue
        norm = safe_rel.as_posix()
        if norm not in seen:
            seen.add(norm)
            out.append(norm)
    return out


def _build_git_clean_exclude_args(preserve_items: list[str]) -> list[str]:
    args: list[str] = []
    for item in preserve_items:
        args.extend(["-e", f"/{item}", "-e", f"/{item}/**"])
    return args


def _list_submodule_paths(worktree_path: Path) -> list[str]:
    gitmodules = worktree_path / ".gitmodules"
    if not gitmodules.is_file():
        return []
    proc = subprocess.run(
        ["git", "config", "--file", str(gitmodules), "--get-regexp", r"^submodule\..*\.path$"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return []
    sub_paths: list[str] = []
    for line in (proc.stdout or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split(None, 1)
        if len(parts) != 2 or not parts[1].strip():
            continue
        try:
            safe_sub = _validate_safe_relpath(parts[1].strip(), root=worktree_path)
        except ValueError:
            continue
        sub_paths.append(safe_sub.as_posix())
    return sub_paths


def _clean_pool_slot_worktree(slot_path: Path, pool_preserve: list[str] | None) -> list[str]:
    """Reset tracked files and selectively clean untracked files while preserving whitelisted build outputs."""
    cleaned = _clear_stale_git_state(slot_path)

    reset_proc = subprocess.run(
        ["git", "-C", str(slot_path), "reset", "--hard"],
        capture_output=True,
        text=True,
    )
    if reset_proc.returncode != 0:
        raise GitOpsError(
            f"git reset --hard failed in pool slot {slot_path}: {reset_proc.stderr.strip() or reset_proc.stdout.strip()}"
        )

    preserve_items = _normalize_preserve_entries(pool_preserve)
    clean_cmd = ["git", "-C", str(slot_path), "clean", "-ffd", *_build_git_clean_exclude_args(preserve_items)]
    clean_proc = subprocess.run(clean_cmd, capture_output=True, text=True)
    if clean_proc.returncode != 0:
        raise GitOpsError(
            f"git clean failed in pool slot {slot_path}: {clean_proc.stderr.strip() or clean_proc.stdout.strip()}"
        )

    for sub_posix in _list_submodule_paths(slot_path):
        sub_dir = slot_path / Path(sub_posix)
        if not sub_dir.is_dir() or not (sub_dir / ".git").exists():
            continue
        cleaned.extend(_clear_stale_git_state(sub_dir))
        sub_reset = subprocess.run(
            ["git", "-C", str(sub_dir), "reset", "--hard"],
            capture_output=True,
            text=True,
        )
        if sub_reset.returncode != 0:
            raise GitOpsError(
                f"git reset --hard failed in submodule {sub_dir}: {sub_reset.stderr.strip() or sub_reset.stdout.strip()}"
            )
        if sub_posix in preserve_items:
            continue
        sub_prefix = sub_posix + "/"
        sub_preserve = [p[len(sub_prefix):] for p in preserve_items if p.startswith(sub_prefix)]
        sub_clean_cmd = [
            "git",
            "-C",
            str(sub_dir),
            "clean",
            "-ffd",
            *_build_git_clean_exclude_args(sub_preserve),
        ]
        sub_clean = subprocess.run(sub_clean_cmd, capture_output=True, text=True)
        if sub_clean.returncode != 0:
            raise GitOpsError(
                f"git clean failed in submodule {sub_dir}: {sub_clean.stderr.strip() or sub_clean.stdout.strip()}"
            )

    return cleaned


def _slot_needs_seed_rehydration(repo_cfg: RepoConfig, slot_path: Path) -> bool:
    if not (repo_cfg.seed_copy_cow or repo_cfg.seed_symlinks):
        return False
    src_root = Path(repo_cfg.seed_source).expanduser() if repo_cfg.seed_source else repo_cfg.path
    for raw_rel in (*repo_cfg.seed_copy_cow, *repo_cfg.seed_symlinks):
        try:
            safe_rel = _validate_safe_relpath(raw_rel)
        except ValueError:
            continue
        src = src_root / safe_rel
        dst = slot_path / safe_rel
        if src.exists() and not dst.exists() and not dst.is_symlink():
            return True
    return False


def _estimate_slot_cache_bytes(
    slot_path: Path,
    pool_preserve: list[str] | None = None,
) -> int:
    """Estimate physical disk bytes occupied by build caches inside `slot_path` using st_blocks * 512."""
    if not slot_path.exists():
        return 0
    slot_resolved = slot_path.resolve()
    raw_targets: list[Path] = []
    for name in _BUILD_CACHE_NAMES:
        raw_targets.append(slot_path / name)
    for p in slot_path.glob(".sconsign*"):
        raw_targets.append(p)
    for item in _normalize_preserve_entries(pool_preserve):
        raw_targets.append(slot_path / Path(item))

    existing_targets: list[Path] = []
    for t in raw_targets:
        if not t.exists() or t.is_symlink():
            continue
        try:
            t_res = t.resolve()
            if t_res == slot_resolved or not t_res.is_relative_to(slot_resolved):
                continue
        except OSError:
            continue
        existing_targets.append(t_res)

    # Deduplicate and drop nested paths already covered by a parent cache directory
    unique_sorted = sorted(set(existing_targets), key=lambda p: (len(p.parts), str(p)))
    roots: list[Path] = []
    for cand in unique_sorted:
        if any(cand == parent or cand.is_relative_to(parent) for parent in roots):
            continue
        roots.append(cand)

    total_bytes = 0
    seen_inodes: set[tuple[int, int]] = set()

    def _add_path(p: Path) -> None:
        nonlocal total_bytes
        try:
            st = os.lstat(p)
        except OSError:
            return
        if os.path.islink(p):
            return
        ino_key = (st.st_dev, st.st_ino)
        if ino_key in seen_inodes:
            return
        seen_inodes.add(ino_key)
        total_bytes += int(getattr(st, "st_blocks", 0)) * 512

    for root in roots:
        if root.is_file():
            _add_path(root)
        elif root.is_dir():
            for dp, _dirnames, filenames in os.walk(root, followlinks=False):
                dp_path = Path(dp)
                for fn in filenames:
                    _add_path(dp_path / fn)
    return total_bytes


def init_pool_slot(
    repo_cfg: RepoConfig,
    slot_path: Path,
    locks_dir: Path,
    *,
    base_ref: str = "",
) -> dict[str, Any]:
    """Initialize a persistent detached git worktree slot, submodules, and CoW/symlink caches."""
    slot_path = Path(slot_path).expanduser()
    repo_path = repo_cfg.path
    resolved_base = _resolve_base_ref(repo_path, base_ref or repo_cfg.default_base or "main")
    created = False

    if not _is_valid_git_worktree(slot_path):
        slot_path.parent.mkdir(parents=True, exist_ok=True)
        if slot_path.exists():
            if slot_path.is_dir() and not any(slot_path.iterdir()):
                slot_path.rmdir()
            else:
                raise GitOpsError(
                    f"Pool slot path exists and is not a valid git worktree: {slot_path}"
                )
        subprocess.run(
            ["git", "-C", str(repo_path), "worktree", "prune"],
            capture_output=True,
            text=True,
        )
        proc = subprocess.run(
            ["git", "-C", str(repo_path), "worktree", "add", "--detach", str(slot_path), resolved_base],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise GitOpsError(
                f"git worktree add --detach failed for pool slot {slot_path}: {proc.stderr.strip() or proc.stdout.strip()}"
            )
        created = True

    submodules: list[str] = []
    if repo_cfg.init_submodules:
        submodules = init_worktree_submodules(repo_path, slot_path)

    seed_result: dict[str, Any] | None = None
    if repo_cfg.seed_copy_cow or repo_cfg.seed_symlinks:
        seed_result = seed_worktree_caches(repo_cfg, slot_path, locks_dir)

    return {
        "slot_path": str(slot_path),
        "created": created,
        "base_ref": resolved_base,
        "submodules": submodules,
        "seed": seed_result,
    }


def reset_pool_slot(
    repo_cfg: RepoConfig,
    slot_path: Path,
    *,
    branch: str,
    base_ref: str,
    locks_dir: Path,
) -> dict[str, Any]:
    """Clean a warm pool slot preserving build outputs, then checkout target branch keeping unchanged file mtimes."""
    slot_path = Path(slot_path).expanduser()
    if not _is_valid_git_worktree(slot_path):
        raise GitOpsError(f"Pool slot is not a valid git worktree: {slot_path}")

    resolved_base = _resolve_base_ref(repo_cfg.path, base_ref or repo_cfg.default_base or "main")
    cleaned_locks = _clean_pool_slot_worktree(slot_path, repo_cfg.pool_preserve)

    co_proc = subprocess.run(
        ["git", "-C", str(slot_path), "checkout", "-f", "-B", branch, resolved_base],
        capture_output=True,
        text=True,
    )
    if co_proc.returncode != 0:
        raise GitOpsError(
            f"git checkout -f -B {branch} {resolved_base} failed in pool slot {slot_path}: "
            f"{co_proc.stderr.strip() or co_proc.stdout.strip()}"
        )

    submodules: list[str] = []
    if repo_cfg.init_submodules:
        submodules = init_worktree_submodules(repo_cfg.path, slot_path)

    seed_result: dict[str, Any] | None = None
    if _slot_needs_seed_rehydration(repo_cfg, slot_path):
        seed_result = seed_worktree_caches(repo_cfg, slot_path, locks_dir)

    head_sha = subprocess.run(
        ["git", "-C", str(slot_path), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
    ).stdout.strip()

    return {
        "slot_path": str(slot_path),
        "branch": branch,
        "base_ref": resolved_base,
        "head": head_sha,
        "cleaned_locks": cleaned_locks,
        "submodules": submodules,
        "seed": seed_result,
    }


def release_pool_slot(
    repo_cfg: RepoConfig,
    slot_path: Path,
    *,
    min_free_disk_gb: float = 20.0,
    max_slot_cache_gb: float = 25.0,
) -> dict[str, Any]:
    """Clean a pool slot preserving build caches, detach HEAD to unlock branch, and enforce disk/cache watermarks."""
    slot_path = Path(slot_path).expanduser()
    if not _is_valid_git_worktree(slot_path):
        raise GitOpsError(f"Pool slot is not a valid git worktree: {slot_path}")

    cleaned_locks = _clean_pool_slot_worktree(slot_path, repo_cfg.pool_preserve)

    detach_proc = subprocess.run(
        ["git", "-C", str(slot_path), "checkout", "--detach", "HEAD"],
        capture_output=True,
        text=True,
    )
    if detach_proc.returncode != 0:
        raise GitOpsError(
            f"git checkout --detach HEAD failed in pool slot {slot_path}: "
            f"{detach_proc.stderr.strip() or detach_proc.stdout.strip()}"
        )

    free_gb = shutil.disk_usage(slot_path).free / (1024 ** 3)
    cache_bytes = _estimate_slot_cache_bytes(slot_path, repo_cfg.pool_preserve)
    cache_gb = cache_bytes / (1024 ** 3)

    reasons: list[str] = []
    if min_free_disk_gb > 0 and free_gb < min_free_disk_gb:
        reasons.append(f"free_disk {free_gb:.2f}GB < {min_free_disk_gb:.2f}GB")
    if max_slot_cache_gb >= 0 and cache_gb > max_slot_cache_gb:
        reasons.append(f"slot_cache {cache_gb:.4f}GB > {max_slot_cache_gb:.4f}GB")

    pruned_items: list[str] = []
    pruned = False
    if reasons:
        pruned_items = prune_build_caches(slot_path)
        pruned = bool(pruned_items)

    return {
        "slot_path": str(slot_path),
        "detached": True,
        "pruned": pruned,
        "pruned_items": pruned_items,
        "prune_reasons": reasons,
        "cache_gb": cache_gb,
        "free_gb": free_gb,
        "cleaned_locks": cleaned_locks,
    }


def acquire_pool_slot(
    repo_cfg: RepoConfig,
    slot_path: Path,
    *,
    branch: str,
    base_ref: str,
    locks_dir: Path,
) -> dict[str, Any]:
    """Ensure a pool slot is initialized, then reset and checkout the target branch."""
    slot_path = Path(slot_path).expanduser()
    init_info: dict[str, Any] | None = None
    if not _is_valid_git_worktree(slot_path):
        init_info = init_pool_slot(repo_cfg, slot_path, locks_dir, base_ref=base_ref)
    reset_info = reset_pool_slot(
        repo_cfg,
        slot_path,
        branch=branch,
        base_ref=base_ref,
        locks_dir=locks_dir,
    )
    return {
        **reset_info,
        "initialized": init_info is not None,
        "init": init_info,
    }


def remove_worktree(
    repo_path: Path,
    worktree_path: Path,
    *,
    force: bool = False,
    seed_symlinks: list[str] | None = None,
) -> None:
    if not worktree_path.exists() and not worktree_path.is_symlink():
        return
    _unlink_worktree_symlinks(worktree_path, seed_symlinks)
    cmd = ["git", "-C", str(repo_path), "worktree", "remove"]
    if force:
        cmd.extend(["--force", "--force"])
    cmd.append(str(worktree_path))
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        if force:
            _unlink_worktree_symlinks(worktree_path, seed_symlinks)
            if worktree_path.is_symlink():
                try:
                    worktree_path.unlink()
                except OSError:
                    pass
            elif worktree_path.exists():
                shutil.rmtree(worktree_path, ignore_errors=True)
            subprocess.run(
                ["git", "-C", str(repo_path), "worktree", "prune"],
                capture_output=True,
                text=True,
            )
            if not worktree_path.exists() and not worktree_path.is_symlink():
                return
        raise GitOpsError(f"git worktree remove failed: {proc.stderr.strip() or proc.stdout.strip()}")


def make_integration_branch(task_id: str) -> str:
    return f"fleet/{task_id.lower()}-integration"


def ensure_integration_branch(repo_path: Path, branch: str, base_ref: str = "main") -> str:
    """Create the task-level integration branch from base_ref if it does not exist yet."""
    exists = (
        subprocess.run(
            ["git", "-C", str(repo_path), "show-ref", "--verify", "--quiet", f"refs/heads/{branch}"],
            capture_output=True,
        ).returncode
        == 0
    )
    if exists:
        return branch

    ref_check = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", base_ref],
        capture_output=True,
        text=True,
    )
    resolved_base = base_ref if ref_check.returncode == 0 else "HEAD"
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "branch", branch, resolved_base],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise GitOpsError(f"git branch {branch} failed: {proc.stderr.strip() or proc.stdout.strip()}")
    return branch


def merge_branch_into_integration(
    *,
    repo_path: Path,
    repo_name: str,
    integration_branch: str,
    source_branch: str,
    base_ref: str,
    worktree_root: Path,
    locks_dir: Path,
) -> tuple[bool, str, str]:
    """Merge a completed subtask branch into the task integration branch without touching main checkout.

    Returns (ok, commit_sha, message).
    """
    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_file = locks_dir / f"{sanitize_slug(repo_name, 32)}.merge.lock"
    with lock_file.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            ensure_integration_branch(repo_path, integration_branch, base_ref)

            # Verify source branch exists
            src_check = subprocess.run(
                ["git", "-C", str(repo_path), "rev-parse", "--verify", source_branch],
                capture_output=True,
                text=True,
            )
            if src_check.returncode != 0:
                return True, "", f"source branch '{source_branch}' not found (no-op)"

            # Check if source has commits ahead of integration
            ahead = subprocess.run(
                [
                    "git",
                    "-C",
                    str(repo_path),
                    "rev-list",
                    "--count",
                    f"{integration_branch}..{source_branch}",
                ],
                capture_output=True,
                text=True,
            )
            if ahead.returncode == 0 and (ahead.stdout or "").strip() == "0":
                sha = subprocess.run(
                    ["git", "-C", str(repo_path), "rev-parse", "--short", integration_branch],
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                return True, sha, "already up to date (0 new commits)"

            merge_wt = (
                worktree_root
                / "_integration"
                / sanitize_slug(repo_name, 24)
                / sanitize_slug(integration_branch, 32)
            )
            create_worktree(
                repo_path=repo_path,
                worktree_path=merge_wt,
                branch=integration_branch,
                base_ref=base_ref,
            )
            merge_proc = subprocess.run(
                [
                    "git",
                    "-C",
                    str(merge_wt),
                    "merge",
                    "--no-edit",
                    "-m",
                    f"fleet: merge {source_branch} into {integration_branch}",
                    source_branch,
                ],
                capture_output=True,
                text=True,
            )
            if merge_proc.returncode != 0:
                subprocess.run(
                    ["git", "-C", str(merge_wt), "merge", "--abort"],
                    capture_output=True,
                )
                err = (merge_proc.stderr or merge_proc.stdout or "").strip()
                return False, "", f"merge conflict merging {source_branch} into {integration_branch}: {err}"

            sha = subprocess.run(
                ["git", "-C", str(merge_wt), "rev-parse", "--short", "HEAD"],
                capture_output=True,
                text=True,
            ).stdout.strip()
            return True, sha, f"merged {source_branch} into {integration_branch} ({sha})"
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _canonicalize_pool_slot_lock_key(raw: str) -> str:
    """Normalize slot identifiers (`CORE:01` or `core-slot-01`) to one canonical lock key (`core-slot-01`)."""
    cleaned = str(raw or "").strip()
    if ":" in cleaned:
        repo_part, idx_part = cleaned.rsplit(":", 1)
        repo_part = repo_part.strip()
        idx_part = idx_part.strip()
        if repo_part and idx_part.isdigit():
            repo_slug = sanitize_slug(repo_part, 32)
            slot_num = idx_part.zfill(2) if len(idx_part) < 2 else idx_part
            return sanitize_slug(f"{repo_slug}-slot-{slot_num}", 48)
    return sanitize_slug(cleaned, 48)


def _detect_pool_slot_lock_key(
    slot_lock_key: str | None = None,
    pool_root: Path | None = None,
) -> str | None:
    """Resolve a per-slot build lock key from explicit argument, HERDR_FLEET_POOL_SLOT env, or cwd under pool_root."""
    if slot_lock_key is not None and str(slot_lock_key).strip():
        return _canonicalize_pool_slot_lock_key(str(slot_lock_key).strip())
    env_slot = get_pool_slot_env()
    if env_slot:
        return _canonicalize_pool_slot_lock_key(env_slot)
    if pool_root is not None:
        try:
            cwd_resolved = Path(os.getcwd()).resolve()
            root_resolved = Path(pool_root).expanduser().resolve()
            if cwd_resolved != root_resolved and cwd_resolved.is_relative_to(root_resolved):
                rel_parts = cwd_resolved.relative_to(root_resolved).parts
                if len(rel_parts) >= 2:
                    return sanitize_slug(f"{rel_parts[0]}-{rel_parts[1]}", 48)
                if len(rel_parts) == 1:
                    return sanitize_slug(rel_parts[0], 48)
        except OSError:
            pass
    return None


def _acquire_global_build_semaphore(
    locks_dir: Path,
    max_concurrent_builds: int,
    *,
    repo_name: str,
    slot_key: str | None,
    command: list[str],
    poll_interval_sec: float = 0.05,
) -> tuple[Any, int]:
    """Acquire one slot from global-build-slot-{0..K-1}.lock via non-blocking flock polling."""
    started_wait = time.monotonic()
    announced_wait = False
    while True:
        for idx in range(max_concurrent_builds):
            sem_file = locks_dir / f"global-build-slot-{idx}.lock"
            fh = sem_file.open("a+", encoding="utf-8")
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                fh.close()
                continue
            except Exception:
                fh.close()
                raise
            fh.seek(0)
            fh.truncate()
            fh.write(
                f"pid={os.getpid()} repo={repo_name} slot={slot_key or '-'} cmd={' '.join(command)}\n"
            )
            fh.flush()
            if announced_wait:
                waited = time.monotonic() - started_wait
                print(
                    f"[herdr-fleet] Acquired global build slot {idx} after {waited:.1f}s",
                    flush=True,
                )
            return fh, idx
        if not announced_wait:
            print(
                f"[herdr-fleet] Waiting for global build semaphore ({max_concurrent_builds} slots busy)...",
                flush=True,
            )
            announced_wait = True
        time.sleep(poll_interval_sec)


def run_with_build_lock(
    locks_dir: Path,
    repo_name: str,
    command: list[str],
    repo_env: dict[str, str] | None = None,
    max_concurrent_builds: int = 0,
    slot_lock_key: str | None = None,
    pool_root: Path | None = None,
) -> int:
    """Serialize builds per slot (or per repo) and optionally cap global concurrent builds via semaphore.

    Strict lock acquisition order (deadlock-free):
      1) Per-slot mutex `slot-<slug>.build.lock` (or legacy `<repo>.build.lock`)
      2) Global semaphore `global-build-slot-{0..K-1}.lock` (when max_concurrent_builds >= 1)
    Released strictly in reverse order (LIFO) inside `finally`.
    """
    locks_dir.mkdir(parents=True, exist_ok=True)
    effective_slot_key = _detect_pool_slot_lock_key(slot_lock_key=slot_lock_key, pool_root=pool_root)
    if effective_slot_key:
        lock_file = locks_dir / f"slot-{effective_slot_key}.build.lock"
        lock_label = f"{repo_name} slot {effective_slot_key}"
    else:
        lock_file = locks_dir / f"{sanitize_slug(repo_name, 32)}.build.lock"
        lock_label = repo_name

    with lock_file.open("a+", encoding="utf-8") as fh:
        started_wait = time.monotonic()
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"[herdr-fleet] Waiting for {lock_label} build lock ({lock_file})...", flush=True)
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            waited = time.monotonic() - started_wait
            print(f"[herdr-fleet] Acquired {lock_label} build lock after {waited:.1f}s", flush=True)
        fh.seek(0)
        fh.truncate()
        fh.write(f"pid={os.getpid()} cmd={' '.join(command)}\n")
        fh.flush()

        global_fh = None
        try:
            if max_concurrent_builds >= 1:
                global_fh, _slot_idx = _acquire_global_build_semaphore(
                    locks_dir,
                    int(max_concurrent_builds),
                    repo_name=repo_name,
                    slot_key=effective_slot_key,
                    command=command,
                )
            try:
                merged_env = {**repo_env, **os.environ} if repo_env else None
                proc = subprocess.run(command, env=merged_env)
                return proc.returncode
            finally:
                if global_fh is not None:
                    try:
                        fcntl.flock(global_fh.fileno(), fcntl.LOCK_UN)
                    finally:
                        global_fh.close()
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


_BUILD_CACHE_NAMES = ("build", "bin", "target", ".build_cache", "node_modules")
_SKIP_ARCHIVE_DIRS = {".git", "build", "bin", "target", ".build_cache", "node_modules", "__pycache__"}
_SKIP_ARCHIVE_EXTS = {".o", ".a", ".lo", ".la", ".so", ".dylib", ".dll", ".pdb", ".obj", ".pyc", ".sconsign"}
_KEEP_LOCAL_EXTS = {
    ".md", ".txt", ".json", ".jsonl", ".csv", ".tsv", ".yaml", ".yml", ".toml", ".xml", ".html",
    ".log", ".png", ".jpg", ".jpeg", ".webp", ".svg", ".pdf",
    ".py", ".sh", ".cpp", ".cc", ".h", ".hpp", ".rs", ".ts", ".js", ".gd", ".dsl", ".rml", ".rcss",
}
MAX_AUTO_ARCHIVE_BYTES = 200 * 1024 * 1024  # 200 MB per subtask archive cap

_TEMP_COMMIT_DIR_NAMES = {
    "local",
    "tmp",
    "temp",
    ".tmp",
    "scratch",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".build_cache",
    "test-results",
    "test_results",
    "test_output",
    "test-output",
    "playwright-report",
    "coverage",
    "htmlcov",
    ".coverage",
    "artifacts",
    "screenshots",
}
_TEMP_COMMIT_EXACT_NAMES = {
    ".ds_store",
    "thumbs.db",
    "nohup.out",
    ".sconsign.dblite",
}
_TEMP_COMMIT_EXTS = {
    ".log",
    ".tmp",
    ".temp",
    ".bak",
    ".orig",
    ".rej",
    ".swp",
    ".swo",
    ".pyc",
    ".pyo",
    ".o",
    ".a",
    ".obj",
    ".pdb",
    ".profraw",
    ".profdata",
    ".dmp",
    ".crash",
    ".lcov",
    ".gcda",
    ".gcno",
}
_TASK_INTERNAL_REPORT_RE = re.compile(r"^(?:docs|reports)/t\d{3,}[_-]", re.IGNORECASE)
_TEMP_SCRIPT_PREFIX_RE = re.compile(
    r"^(?:tmp|temp|scratch|debug|repro|probe|verify|smoke|bench|adhoc|oneoff|exp|experiment)[-_]",
    re.IGNORECASE,
)
_TEMP_TEST_PREFIX_RE = re.compile(
    r"^test[-_](?:tmp|temp|scratch|debug|repro|probe|manual|local|quick|adhoc|oneoff|verify)",
    re.IGNORECASE,
)
_TEMP_SUFFIX_RE = re.compile(
    r"[-_](?:tmp|temp|scratch|debug|repro|probe|adhoc|wip|bak|old)\.[a-z0-9]+$",
    re.IGNORECASE,
)
_TASK_PREFIX_FILE_RE = re.compile(
    r"^t\d{3,}[_-].*\.(?:py|sh|bash|zsh|js|ts|mjs|rs|cpp|cc|c|h|hpp|md|txt|json|jsonl|yaml|yml|log|csv)$",
    re.IGNORECASE,
)


def classify_commit_file(rel_path: str) -> tuple[bool, str]:
    """Classify whether a repo-relative file looks like a temporary/scratch/non-deliverable file.

    Returns (should_exclude, reason). Genuine repo source & permanent regression tests return (False, "").
    """
    norm = normalize_scope_entry(rel_path)
    if not norm:
        return False, ""
    parts = [p for p in norm.split("/") if p]
    if not parts:
        return False, ""

    lower_parts = [p.lower() for p in parts]
    dir_parts = lower_parts[:-1]
    fname = parts[-1]
    fname_lower = fname.lower()
    suffix = Path(fname_lower).suffix

    for d in dir_parts:
        if d in _TEMP_COMMIT_DIR_NAMES:
            return True, f"临时/测试输出目录 ({d}/)"

    if _TASK_INTERNAL_REPORT_RE.match(norm):
        return True, "任务过程排查/阶段报告文档"

    if fname_lower in _TEMP_COMMIT_EXACT_NAMES or fname_lower.startswith(".sconsign"):
        return True, "系统/构建缓存文件"

    if suffix in _TEMP_COMMIT_EXTS:
        return True, f"日志/临时/缓存文件 ({suffix})"

    if _TEMP_SCRIPT_PREFIX_RE.match(fname_lower):
        return True, "一次性临时验证/调试脚本"

    if _TEMP_TEST_PREFIX_RE.match(fname_lower):
        return True, "一次性临时测试文件"

    if _TEMP_SUFFIX_RE.search(fname_lower):
        return True, "临时/调试后缀文件"

    if _TASK_PREFIX_FILE_RE.match(fname_lower):
        return True, "任务临时脚本/草稿文件"

    return False, ""


_TEST_FILE_DIR_NAMES = {
    "test",
    "tests",
    "__tests__",
    "__test__",
    "spec",
    "specs",
    "e2e",
    "test_data",
    "testdata",
    "fixtures",
    "__snapshots__",
}
_TEST_FILE_NAME_RE = re.compile(
    r"^(?:test[-_].+|.+[-_](?:test|tests|spec|specs)\.[^.]+|.+\.(?:test|tests|spec|specs)\.[^.]+)$",
    re.IGNORECASE,
)


def is_test_file(rel_path: str) -> bool:
    """Return True if a repo-relative path is a test file or sits inside a test directory."""
    norm = normalize_scope_entry(rel_path)
    if not norm:
        return False
    parts = [p for p in norm.split("/") if p]
    if not parts:
        return False
    lower_parts = [p.lower() for p in parts]
    dir_parts = lower_parts[:-1]
    fname_lower = lower_parts[-1]
    for d in dir_parts:
        if d in _TEST_FILE_DIR_NAMES:
            return True
    if _TEST_FILE_NAME_RE.match(fname_lower):
        return True
    return False


def _parse_porcelain_z_paths(raw: str) -> list[str]:
    """Parse `git status --porcelain -z` output into repo-relative file paths."""
    tokens = raw.split("\0")
    paths: list[str] = []
    i = 0
    while i < len(tokens):
        entry = tokens[i]
        i += 1
        if not entry or len(entry) < 4:
            continue
        code = entry[:2]
        path = entry[3:]
        if path:
            paths.append(path)
        # Renames/copies emit an extra NUL-terminated original path right after the new path
        if ("R" in code or "C" in code) and i < len(tokens):
            orig = tokens[i]
            i += 1
            if orig:
                paths.append(orig)
    return list(dict.fromkeys(paths))


def auto_commit_pending_work(
    worktree_path: Path,
    subtask_id: str,
    summary: str = "",
) -> tuple[bool, str, int]:
    """Safety net: commit any uncommitted non-ignored source/test changes before merging & reclaiming.

    Respects `.gitignore` AND automatically filters out temporary/scratch/debug/log files so
    throwaway test artifacts are never accidentally committed into integration branches.
    Returns (committed, short_sha, file_count).
    """
    if not worktree_path.exists():
        return False, "", 0
    st = subprocess.run(
        ["git", "-C", str(worktree_path), "status", "--porcelain", "-z", "--untracked-files=all"],
        capture_output=True,
        text=True,
    )
    if st.returncode != 0:
        return False, "", 0
    all_paths = _parse_porcelain_z_paths(st.stdout or "")
    if not all_paths:
        return False, "", 0

    kept_paths: list[str] = []
    for rel in all_paths:
        excluded, _ = classify_commit_file(rel)
        if not excluded:
            kept_paths.append(rel)

    if not kept_paths:
        return False, "", 0

    add_proc = subprocess.run(
        ["git", "-C", str(worktree_path), "add", "--", *kept_paths],
        capture_output=True,
        text=True,
    )
    if add_proc.returncode != 0:
        return False, "", 0

    # Confirm something is actually staged after selective git add
    diff_cached = subprocess.run(
        ["git", "-C", str(worktree_path), "diff", "--cached", "--quiet"],
        capture_output=True,
    )
    if diff_cached.returncode == 0:
        return False, "", 0

    msg_summary = (summary.strip().splitlines()[0][:90]) if summary.strip() else "preserve uncommitted work"
    commit_proc = subprocess.run(
        [
            "git",
            "-C",
            str(worktree_path),
            "commit",
            "--no-verify",
            "-m",
            f"fleet(auto-commit {subtask_id}): {msg_summary}",
        ],
        capture_output=True,
        text=True,
    )
    if commit_proc.returncode != 0:
        return False, "", 0

    sha = subprocess.run(
        ["git", "-C", str(worktree_path), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return True, sha, len(kept_paths)


def _is_tracked_in_git(worktree_path: Path, rel_path: str) -> bool:
    proc = subprocess.run(
        ["git", "-C", str(worktree_path), "ls-files", "--error-unmatch", rel_path],
        capture_output=True,
    )
    return proc.returncode == 0


def _collect_files_under(root: Path, *, filter_exts: bool = False) -> list[Path]:
    if root.is_file():
        if root.suffix.lower() in _SKIP_ARCHIVE_EXTS:
            return []
        return [root]
    if not root.is_dir():
        return []
    found: list[Path] = []
    for dp, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in _SKIP_ARCHIVE_DIRS]
        for fn in filenames:
            p = Path(dp) / fn
            ext = p.suffix.lower()
            if ext in _SKIP_ARCHIVE_EXTS or fn.startswith(".sconsign"):
                continue
            if filter_exts and ext not in _KEEP_LOCAL_EXTS:
                continue
            found.append(p)
    return found


def archive_untracked_artifacts(
    *,
    worktree_path: Path,
    archive_dir: Path,
    declared_artifacts: list[str],
    task_id: str,
    subtask_id: str,
    max_total_bytes: int = MAX_AUTO_ARCHIVE_BYTES,
) -> tuple[list[str], bool, str]:
    """Archive untracked/gitignored deliverables (test reports, screenshots, fixtures) before worktree removal.

    Returns (archived_abs_paths, preserve_worktree, note).
    If untracked deliverables exceed `max_total_bytes`, returns preserve_worktree=True so caller
    prunes only rebuildable build caches instead of deleting the entire worktree.
    """
    if not worktree_path.exists():
        return [], False, ""

    candidates: dict[str, Path] = {}  # rel_key -> abs Path

    # 1. Explicitly declared relative artifacts that are NOT tracked in git
    for raw in declared_artifacts:
        art = str(raw).strip()
        if not art or Path(art).is_absolute():
            continue
        rel = art.lstrip("/")
        if ".." in Path(rel).parts:
            continue
        target = worktree_path / rel
        if not target.exists():
            continue
        if target.is_file() and _is_tracked_in_git(worktree_path, rel):
            continue
        for f in _collect_files_under(target, filter_exts=False):
            f_rel = str(f.relative_to(worktree_path))
            if not _is_tracked_in_git(worktree_path, f_rel):
                candidates[f_rel] = f

    # 2. Subtask local workspace outputs (e.g. local/<task_id>-<subtask_id>/ or local/<subtask_id>/)
    short_sid = subtask_id.replace(f"{task_id}-", "", 1)
    for local_name in (f"{task_id}-{short_sid}", f"{task_id}-{subtask_id}", subtask_id):
        local_dir = worktree_path / "local" / local_name
        if local_dir.exists() and local_dir.is_dir():
            for f in _collect_files_under(local_dir, filter_exts=True):
                f_rel = str(f.relative_to(worktree_path))
                candidates[f_rel] = f

    if not candidates:
        return [], False, ""

    total_bytes = 0
    for f in candidates.values():
        try:
            total_bytes += f.stat().st_size
        except OSError:
            pass

    if total_bytes > max_total_bytes:
        mb = total_bytes / (1024 * 1024)
        return (
            [],
            True,
            f"untracked artifacts ({mb:.1f} MB) exceed archive cap; preserving worktree and pruning build caches only",
        )

    dest_root = archive_dir / task_id / subtask_id
    archived: list[str] = []
    for rel_key, src in sorted(candidates.items()):
        dest = dest_root / rel_key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)
        archived.append(str(dest))

    mb = total_bytes / (1024 * 1024)
    return archived, False, f"archived {len(archived)} untracked file(s) ({mb:.2f} MB) to {dest_root}"


def prune_build_caches(worktree_path: Path) -> list[str]:
    """Delete only heavy rebuildable build/cache dirs inside a worktree while preserving tests & data."""
    if not worktree_path.exists():
        return []
    removed: list[str] = []
    for name in _BUILD_CACHE_NAMES:
        p = worktree_path / name
        if p.exists() and not p.is_symlink():
            shutil.rmtree(p, ignore_errors=True)
            removed.append(name)
    for p in worktree_path.glob(".sconsign*"):
        try:
            if p.is_file() or p.is_symlink():
                p.unlink()
            elif p.is_dir():
                shutil.rmtree(p, ignore_errors=True)
            removed.append(p.name)
        except OSError:
            pass
    return removed


def _git_run(repo_path: Path, args: list[str], *, timeout: float = 3.0) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_path), *args],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return proc.returncode, (proc.stdout or "")
    except Exception:
        return 1, ""


def _git_ref_ok(repo_path: Path, ref: str) -> bool:
    if not ref:
        return False
    rc, _ = _git_run(repo_path, ["rev-parse", "--verify", "--quiet", ref])
    return rc == 0


def list_repo_branches(
    repo_path: Path,
    *,
    default_base: str = "main",
) -> tuple[list[str], str, list[str]]:
    """Return (selectable_branches, current_branch, remotes) excluding internal `fleet/*` branches."""
    rc_rem, out_rem = _git_run(repo_path, ["remote"])
    remotes = [ln.strip() for ln in out_rem.splitlines() if ln.strip()] if rc_rem == 0 else []
    if "origin" in remotes:
        remotes = ["origin", *[r for r in remotes if r != "origin"]]

    rc_cur, out_cur = _git_run(repo_path, ["branch", "--show-current"])
    current_branch = out_cur.strip() if rc_cur == 0 else ""

    rc_loc, out_loc = _git_run(
        repo_path, ["for-each-ref", "--format=%(refname:short)", "refs/heads"]
    )
    local_branches = [
        ln.strip()
        for ln in out_loc.splitlines()
        if ln.strip() and not ln.strip().startswith("fleet/")
    ] if rc_loc == 0 else []

    rc_rbr, out_rbr = _git_run(
        repo_path, ["for-each-ref", "--format=%(refname:short)", "refs/remotes"]
    )
    remote_branches: list[str] = []
    if rc_rbr == 0:
        for ln in out_rbr.splitlines():
            raw = ln.strip()
            if not raw or "/" not in raw:
                continue
            _, short = raw.split("/", 1)
            if short == "HEAD" or short.startswith("fleet/"):
                continue
            remote_branches.append(short)

    ordered: list[str] = []
    seen: set[str] = set()

    def _add(b: str) -> None:
        if b and not b.startswith("fleet/") and b not in seen:
            seen.add(b)
            ordered.append(b)

    if default_base:
        _add(default_base)
    for common in ("main", "master"):
        if common in local_branches or common in remote_branches:
            _add(common)
    if current_branch:
        _add(current_branch)
    for b in sorted(local_branches):
        _add(b)
    for b in sorted(remote_branches):
        _add(b)

    return ordered, current_branch, remotes


_FAST_CHANGES_CACHE: dict[tuple[Any, ...], tuple[float, list[dict[str, Any]]]] = {}
_FAST_DELIVERY_CACHE: dict[tuple[Any, ...], tuple[float, dict[str, Any]]] = {}
_FAST_CHANGES_LOCK = threading.Lock()
_FAST_CHANGES_TTL_SEC = 180.0


def invalidate_repo_changes_cache(task_id: str | None = None) -> None:
    """Clear cached fast repo-change detection results (all tasks or a single task)."""
    with _FAST_CHANGES_LOCK:
        if not task_id:
            _FAST_CHANGES_CACHE.clear()
            _FAST_DELIVERY_CACHE.clear()
        else:
            for k in [k for k in _FAST_CHANGES_CACHE if k and k[0] == task_id]:
                _FAST_CHANGES_CACHE.pop(k, None)
            for k in [k for k in _FAST_DELIVERY_CACHE if k and k[0] == task_id]:
                _FAST_DELIVERY_CACHE.pop(k, None)


def _parse_iso_unix(ts: str | None) -> float | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def _ref_branch_display_name(full_ref: str) -> str:
    """Return human-readable branch name for a full or short git ref."""
    if full_ref.startswith("refs/remotes/"):
        rest = full_ref[len("refs/remotes/"):]
        if "/" in rest:
            return rest.split("/", 1)[1]
        return rest
    if full_ref.startswith("refs/heads/"):
        return full_ref[len("refs/heads/"):]
    if full_ref.startswith("origin/"):
        return full_ref[len("origin/"):]
    return full_ref


def _is_ignored_landing_branch(branch_name: str) -> bool:
    """Exclude symbolic HEAD refs and internal fleet task working branches."""
    return (
        not branch_name
        or branch_name == "HEAD"
        or branch_name.endswith("/HEAD")
        or branch_name.startswith("fleet/")
    )


def _collect_landing_refs(
    repo_path: Path,
    *,
    default_base: str,
    cand_branches: list[str],
    done_targets: list[str],
    extra_local_refs: list[str] | None = None,
) -> tuple[
    dict[str, str],
    dict[str, float],
    dict[str, str],
    list[str],
    list[str],
    bool,
]:
    """Collect candidate source refs, primary target refs, and any other pushed remote branches.

    Returns (refs_map, ref_times, ref_display, primary_refs, extra_refs, uses_remotes):
      - `refs_map`: maps full ref (and short local branch name for `cand_branches`/bases) -> SHA
      - `ref_times`: maps full ref -> committer unix timestamp
      - `ref_display`: maps full ref -> display branch name (without `origin/` or `refs/.../`)
      - `primary_refs`: ordered high-priority full refs (`default_base`, then `done_targets`)
      - `extra_refs`: other non-`fleet/*` remote tracking refs (sorted newest-first), or local
        non-`fleet/*` refs when the repo has no remote tracking branches at all
      - `uses_remotes`: True if any `refs/remotes/*` branch exists in the repository
    """
    ref_patterns: list[str] = [
        "refs/remotes/",
        f"refs/heads/{default_base}",
        *(f"refs/heads/{b}" for b in cand_branches if b),
        *(f"refs/heads/{tb}" for tb in done_targets if tb),
        *(f"refs/heads/{eb}" for eb in (extra_local_refs or []) if eb and eb != "HEAD"),
    ]
    rc_refs, out_refs = _git_run(
        repo_path,
        [
            "for-each-ref",
            "--sort=-committerdate",
            "--format=%(refname) %(objectname) %(committerdate:unix)",
            *dict.fromkeys(ref_patterns),
        ],
        timeout=3.0,
    )
    refs_map: dict[str, str] = {}
    ref_times: dict[str, float] = {}
    ref_display: dict[str, str] = {}
    all_remote_refs: list[str] = []

    if rc_refs == 0:
        for ln in out_refs.splitlines():
            parts = ln.strip().split()
            if len(parts) < 2:
                continue
            full_ref, sha = parts[0], parts[1]
            ts = float(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else 0.0
            refs_map[full_ref] = sha
            ref_times[full_ref] = ts
            disp = _ref_branch_display_name(full_ref)
            ref_display[full_ref] = disp
            if full_ref.startswith("refs/heads/"):
                refs_map[disp] = sha
                ref_times[disp] = ts
                ref_display[disp] = disp
            elif full_ref.startswith("refs/remotes/"):
                short_remote = full_ref[len("refs/remotes/"):]
                refs_map[short_remote] = sha
                ref_times[short_remote] = ts
                ref_display[short_remote] = disp
                if not _is_ignored_landing_branch(disp):
                    all_remote_refs.append(full_ref)

    uses_remotes = bool(all_remote_refs)
    primary_refs: list[str] = []

    def _add_primary(ref: str) -> None:
        if ref in refs_map and ref not in primary_refs:
            primary_refs.append(ref)

    origin_default = f"refs/remotes/origin/{default_base}"
    local_default = f"refs/heads/{default_base}"
    if origin_default in refs_map:
        _add_primary(origin_default)
    elif local_default in refs_map:
        _add_primary(local_default)

    for tb in done_targets:
        origin_tb = f"refs/remotes/origin/{tb}"
        local_tb = f"refs/heads/{tb}"
        if origin_tb in refs_map:
            _add_primary(origin_tb)
        elif local_tb in refs_map:
            _add_primary(local_tb)

    extra_refs: list[str] = []
    if uses_remotes:
        for rf in all_remote_refs:
            if rf not in primary_refs and rf not in extra_refs:
                extra_refs.append(rf)
    else:
        # Local-only repository without remotes: inspect other non-fleet local branches as fallback targets
        rc_loc, out_loc = _git_run(
            repo_path,
            [
                "for-each-ref",
                "--sort=-committerdate",
                "--format=%(refname) %(objectname) %(committerdate:unix)",
                "refs/heads/",
            ],
            timeout=2.0,
        )
        cand_set = {f"refs/heads/{b}" for b in cand_branches if b}
        if rc_loc == 0:
            for ln in out_loc.splitlines():
                parts = ln.strip().split()
                if len(parts) < 2:
                    continue
                full_ref, sha = parts[0], parts[1]
                ts = float(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else 0.0
                disp = _ref_branch_display_name(full_ref)
                if full_ref in cand_set or full_ref in primary_refs or _is_ignored_landing_branch(disp):
                    continue
                refs_map[full_ref] = sha
                ref_times[full_ref] = ts
                ref_display[full_ref] = disp
                if full_ref not in extra_refs:
                    extra_refs.append(full_ref)

    return refs_map, ref_times, ref_display, primary_refs, extra_refs, uses_remotes


def _classify_branch_landing(
    repo_path: Path,
    src_branch: str,
    target_refs: list[str],
    refs_map: dict[str, str] | None = None,
    *,
    extra_target_refs: list[str] | None = None,
    ref_times: dict[str, float] | None = None,
    ref_display: dict[str, str] | None = None,
    uses_remotes: bool = True,
) -> tuple[str, list[str], str]:
    """Classify `src_branch` against `target_refs` (primary) and `extra_target_refs` (any pushed branch).

    Returns (status, kept_files, matched_branch_name) where status is one of:
    - "ancestor": `src_branch` is already in a target ref's commit ancestry
    - "content_matches": `src_branch` introduced substantive files whose contents already match a target ref
    - "only_temp_or_empty": `src_branch` introduced 0 substantive (non-temp/non-report) files
    - "unlanded": `src_branch` has unlanded substantive file changes
    """
    extra_refs = extra_target_refs or []
    if not src_branch or (not target_refs and not extra_refs):
        return "only_temp_or_empty", [], ""

    def _disp(ref: str) -> str:
        if ref_display and ref in ref_display:
            return ref_display[ref]
        return _ref_branch_display_name(ref)

    src_full = f"refs/heads/{src_branch}" if not src_branch.startswith("refs/") else src_branch
    src_sha = ""
    if refs_map:
        src_sha = refs_map.get(src_full) or refs_map.get(src_branch) or ""

    # 1. Check primary targets (default_base / done_targets) first so `main` takes precedence over feature branches
    for tr in target_refs:
        tr_sha = refs_map.get(tr, "") if refs_map else ""
        if src_sha and tr_sha and src_sha == tr_sha:
            return "ancestor", [], _disp(tr)
        rc_mb, _ = _git_run(
            repo_path,
            ["merge-base", "--is-ancestor", src_branch, tr],
            timeout=2.0,
        )
        if rc_mb == 0:
            return "ancestor", [], _disp(tr)

    # 2. Check all other pushed remote branches (exact SHA first in O(1), then single `--contains` query)
    if extra_refs:
        for tr in extra_refs:
            tr_sha = refs_map.get(tr, "") if refs_map else ""
            if src_sha and tr_sha and src_sha == tr_sha:
                return "ancestor", [], _disp(tr)
        extra_set = set(extra_refs)
        contains_ns = "refs/remotes/" if uses_remotes else "refs/heads/"
        rc_c, out_c = _git_run(
            repo_path,
            [
                "for-each-ref",
                "--contains",
                src_branch,
                "--sort=-committerdate",
                "--format=%(refname)",
                contains_ns,
            ],
            timeout=3.0,
        )
        if rc_c == 0:
            for ln in out_c.splitlines():
                rf = ln.strip()
                if rf in extra_set:
                    return "ancestor", [], _disp(rf)

    # 3. Inspect substantive files introduced relative to primary base (for temp-only & squash/cherry-pick)
    primary_ref = target_refs[0] if target_refs else extra_refs[0]
    rc_intro, out_intro = _git_run(
        repo_path,
        ["diff", "--name-only", f"{primary_ref}...{src_branch}"],
        timeout=3.0,
    )
    if rc_intro != 0:
        return "unlanded", [], ""
    intro_files = [ln.strip() for ln in out_intro.splitlines() if ln.strip()]
    kept_files = [f for f in intro_files if not classify_commit_file(f)[0]]
    if not kept_files:
        return "only_temp_or_empty", [], ""

    for tr in target_refs:
        rc_same, _ = _git_run(
            repo_path,
            ["diff", "--quiet", tr, src_branch, "--", *kept_files],
            timeout=3.0,
        )
        if rc_same == 0:
            return "content_matches", kept_files, _disp(tr)

    if extra_refs:
        src_ts = 0.0
        if ref_times:
            src_ts = ref_times.get(src_full) or ref_times.get(src_branch) or 0.0
        # Limit squash/cherry-pick diffs to recently updated remote branches to stay fast on large repos
        recent_extra: list[str] = []
        for tr in extra_refs:
            tr_ts = ref_times.get(tr, 0.0) if ref_times else 0.0
            if src_ts > 0 and tr_ts > 0 and tr_ts < (src_ts - 86400.0):
                continue
            recent_extra.append(tr)
            if len(recent_extra) >= 20:
                break
        for tr in recent_extra:
            rc_same, _ = _git_run(
                repo_path,
                ["diff", "--quiet", tr, src_branch, "--", *kept_files],
                timeout=3.0,
            )
            if rc_same == 0:
                return "content_matches", kept_files, _disp(tr)

    return "unlanded", kept_files, ""


def summarize_task_repo_delivery(
    repos: dict[str, Any],
    task_id: str,
    subtasks: list[dict[str, Any]],
    *,
    task_created_at: str = "",
) -> dict[str, Any]:
    """Classify a completed task's repository delivery state for dashboard clarity.

    Returns:
      {
        "state": "pending_push" | "pushed" | "no_code_changes",
        "unpushed_repos": [...],
        "pushed_repos": [...],
        "target_branch": "main",
        "repo_branches": {"REPO": "branch"},
      }
    """
    by_repo: dict[str, list[dict[str, Any]]] = {}
    mp_done_targets: dict[str, list[str]] = {}
    for s in subtasks:
        rname = str(s.get("repo") or "").strip()
        if s.get("subtask_kind") == "merge_push":
            if s.get("status") == "done" and rname:
                tb = str(s.get("base_branch") or "").strip()
                if tb:
                    mp_done_targets.setdefault(rname, [])
                    if tb not in mp_done_targets[rname]:
                        mp_done_targets[rname].append(tb)
            continue
        if rname and rname in repos:
            by_repo.setdefault(rname, []).append(s)

    if not by_repo:
        return {
            "state": "no_code_changes",
            "unpushed_repos": [],
            "pushed_repos": [],
            "target_branch": "",
            "repo_branches": {},
        }

    cache_key = (
        task_id,
        task_created_at,
        tuple((rname, str(repos[rname].path)) for rname in sorted(by_repo.keys())),
        tuple(
            (
                s["id"],
                s.get("subtask_kind"),
                s.get("status"),
                s.get("base_branch"),
                s.get("updated_at"),
                s.get("branch"),
                s.get("integration_branch"),
                s.get("merged_commit"),
            )
            for s in subtasks
        ),
    )
    now_m = time.monotonic()
    with _FAST_CHANGES_LOCK:
        cached = _FAST_DELIVERY_CACHE.get(cache_key)
        if cached and (now_m - cached[0]) < _FAST_CHANGES_TTL_SEC:
            return {
                **cached[1],
                "unpushed_repos": list(cached[1]["unpushed_repos"]),
                "pushed_repos": list(cached[1]["pushed_repos"]),
                "repo_branches": dict(cached[1].get("repo_branches") or {}),
            }

    created_unix = _parse_iso_unix(task_created_at)
    unpushed_repos: list[str] = []
    pushed_repos: list[str] = []
    repo_branches: dict[str, str] = {}
    landed_branches: list[str] = []

    for repo_name, r_subs in by_repo.items():
        repo_cfg = repos[repo_name]
        repo_path: Path = repo_cfg.path
        if not repo_path.exists():
            continue

        default_base = getattr(repo_cfg, "default_base", "main") or "main"
        integ_branch = next(
            (str(s.get("integration_branch") or "").strip() for s in r_subs if s.get("integration_branch")),
            make_integration_branch(task_id),
        )
        cand_branches: list[str] = [integ_branch]
        for s in reversed(r_subs):
            b = str(s.get("branch") or "").strip()
            if b and b not in cand_branches:
                cand_branches.append(b)
        done_targets = mp_done_targets.get(repo_name) or []

        refs_map, ref_times, ref_display, target_refs, extra_refs, uses_remotes = _collect_landing_refs(
            repo_path,
            default_base=default_base,
            cand_branches=cand_branches,
            done_targets=done_targets,
        )

        primary_cands = [cb for cb in cand_branches if cb in refs_map]
        if not primary_cands or (not target_refs and not extra_refs):
            if done_targets:
                pushed_repos.append(repo_name)
                br = done_targets[-1]
                repo_branches[repo_name] = br
                if br and br not in landed_branches:
                    landed_branches.append(br)
            continue

        to_check = [integ_branch] if integ_branch in refs_map else primary_cands
        repo_unpushed = False
        repo_pushed = False
        repo_landed_branch = ""
        for cb in to_check:
            landing, _kept, matched_branch = _classify_branch_landing(
                repo_path,
                cb,
                target_refs,
                refs_map,
                extra_target_refs=extra_refs,
                ref_times=ref_times,
                ref_display=ref_display,
                uses_remotes=uses_remotes,
            )
            if landing == "unlanded":
                repo_unpushed = True
                break
            if landing == "content_matches":
                repo_pushed = True
                if matched_branch and not repo_landed_branch:
                    repo_landed_branch = matched_branch
            elif landing == "ancestor":
                if done_targets:
                    repo_pushed = True
                    if matched_branch and not repo_landed_branch:
                        repo_landed_branch = matched_branch
                else:
                    # Distinguish real landed task commits from an untouched branch created at an old base commit
                    tip_unix = ref_times.get(cb) or None
                    if not tip_unix:
                        rc_ct, out_ct = _git_run(repo_path, ["show", "-s", "--format=%ct", cb], timeout=2.0)
                        tip_unix = float(out_ct.strip()) if (rc_ct == 0 and out_ct.strip().isdigit()) else None
                    if created_unix is not None and tip_unix is not None:
                        if tip_unix >= (created_unix - 2.0):
                            repo_pushed = True
                            if matched_branch and not repo_landed_branch:
                                repo_landed_branch = matched_branch
                    elif any(s.get("merged_commit") for s in r_subs):
                        repo_pushed = True
                        if matched_branch and not repo_landed_branch:
                            repo_landed_branch = matched_branch

        if repo_unpushed:
            unpushed_repos.append(repo_name)
        elif repo_pushed:
            pushed_repos.append(repo_name)
            br = repo_landed_branch or (done_targets[-1] if done_targets else default_base)
            repo_branches[repo_name] = br
            if br and br not in landed_branches:
                landed_branches.append(br)

    if unpushed_repos:
        state = "pending_push"
    elif pushed_repos:
        state = "pushed"
    else:
        state = "no_code_changes"

    landed_branch_label = ", ".join(landed_branches) if state == "pushed" else ""
    res = {
        "state": state,
        "unpushed_repos": unpushed_repos,
        "pushed_repos": pushed_repos,
        "target_branch": landed_branch_label,
        "repo_branches": repo_branches if state == "pushed" else {},
    }
    with _FAST_CHANGES_LOCK:
        _FAST_DELIVERY_CACHE[cache_key] = (
            now_m,
            {
                **res,
                "unpushed_repos": list(unpushed_repos),
                "pushed_repos": list(pushed_repos),
                "repo_branches": dict(res["repo_branches"]),
            },
        )
    return res


def inspect_task_repo_changes(
    repos: dict[str, Any],
    task_id: str,
    subtasks: list[dict[str, Any]],
    *,
    include_branches: bool = False,
) -> list[dict[str, Any]]:
    """Inspect repositories modified by a task's subtasks (integration/subtask branches or dirty worktrees).

    When `include_branches=False` (fast path for status sync), only returns repos that actually have
    repository content changes, avoids expensive `git diff`/`git status` when commits already exist,
    and caches results for 30s to keep `/api/state` sub-100ms.
    When `include_branches=True` (modal/CLI path), performs a fresh full inspection including selectable
    branches, remotes, commits, and diff stats.
    """
    by_repo: dict[str, list[dict[str, Any]]] = {}
    mp_done_targets: dict[str, list[str]] = {}
    for s in subtasks:
        rname = str(s.get("repo") or "").strip()
        if s.get("subtask_kind") == "merge_push":
            if s.get("status") == "done" and rname:
                tb = str(s.get("base_branch") or "").strip()
                if tb:
                    mp_done_targets.setdefault(rname, [])
                    if tb not in mp_done_targets[rname]:
                        mp_done_targets[rname].append(tb)
            continue
        if rname and rname in repos:
            by_repo.setdefault(rname, []).append(s)

    if not by_repo:
        return []

    cache_key: tuple[Any, ...] | None = None
    if not include_branches:
        cache_key = (
            task_id,
            tuple(
                (rname, str(repos[rname].path))
                for rname in sorted(by_repo.keys())
            ),
            tuple(
                (
                    s["id"],
                    s.get("subtask_kind"),
                    s.get("status"),
                    s.get("base_branch"),
                    s.get("updated_at"),
                    s.get("branch"),
                    s.get("integration_branch"),
                    s.get("worktree_path"),
                )
                for s in subtasks
            ),
        )
        now_m = time.monotonic()
        with _FAST_CHANGES_LOCK:
            cached = _FAST_CHANGES_CACHE.get(cache_key)
            if cached and (now_m - cached[0]) < _FAST_CHANGES_TTL_SEC:
                return [dict(item) for item in cached[1]]

    def _branch_has_unlanded_content(
        repo_path: Path,
        src_branch: str,
        target_refs: list[str],
        refs_map: dict[str, str] | None = None,
        *,
        extra_target_refs: list[str] | None = None,
        ref_times: dict[str, float] | None = None,
        ref_display: dict[str, str] | None = None,
        uses_remotes: bool = True,
    ) -> tuple[bool, list[str], str]:
        landing, kept_files, matched_branch = _classify_branch_landing(
            repo_path,
            src_branch,
            target_refs,
            refs_map,
            extra_target_refs=extra_target_refs,
            ref_times=ref_times,
            ref_display=ref_display,
            uses_remotes=uses_remotes,
        )
        return (landing == "unlanded"), kept_files, matched_branch

    results: list[dict[str, Any]] = []
    for repo_name, r_subs in by_repo.items():
        repo_cfg = repos[repo_name]
        repo_path: Path = repo_cfg.path
        if not repo_path.exists():
            continue

        default_base = getattr(repo_cfg, "default_base", "main") or "main"
        base_ref = default_base
        if include_branches and not _git_ref_ok(repo_path, base_ref):
            sub_base = next((str(s.get("base_branch") or "").strip() for s in r_subs if s.get("base_branch")), "")
            if sub_base and _git_ref_ok(repo_path, sub_base):
                base_ref = sub_base
            else:
                base_ref = "HEAD"

        integ_branch = next(
            (str(s.get("integration_branch") or "").strip() for s in r_subs if s.get("integration_branch")),
            make_integration_branch(task_id),
        )

        def _ahead_count(base: str, head: str) -> int:
            rc, out = _git_run(repo_path, ["rev-list", "--count", f"{base}..{head}"])
            if rc == 0 and out.strip().isdigit():
                return int(out.strip())
            return 0

        # Ultra-fast path for status polling (`include_branches=False`):
        # 1 `for-each-ref` call per repo, then ancestor + substantive-content check against pushed target ref(s).
        if not include_branches:
            cand_branches: list[str] = [integ_branch]
            for s in reversed(r_subs):
                b = str(s.get("branch") or "").strip()
                if b and b not in cand_branches:
                    cand_branches.append(b)
            done_targets = mp_done_targets.get(repo_name) or []
            extra_locals = [base_ref] if base_ref not in (default_base, "HEAD") else []
            refs_map, ref_times, ref_display, target_refs, extra_refs, uses_remotes = _collect_landing_refs(
                repo_path,
                default_base=default_base,
                cand_branches=cand_branches,
                done_targets=done_targets,
                extra_local_refs=extra_locals,
            )

            base_key = default_base if default_base in refs_map else base_ref

            matched_branch = ""
            kept_count = 0
            # Check primary branch (integration branch if present, else latest existing subtask branch)
            primary_cands = [cb for cb in cand_branches if cb in refs_map]
            if primary_cands and (target_refs or extra_refs):
                # If integration branch exists, it is the canonical task head; only check subtask branches if no integration branch exists
                to_check = [integ_branch] if integ_branch in refs_map else primary_cands
                for cb in to_check:
                    unlanded, kept_files, _landed_br = _branch_has_unlanded_content(
                        repo_path,
                        cb,
                        target_refs,
                        refs_map,
                        extra_target_refs=extra_refs,
                        ref_times=ref_times,
                        ref_display=ref_display,
                        uses_remotes=uses_remotes,
                    )
                    if unlanded:
                        matched_branch = cb
                        kept_count = len(kept_files)
                        break

            if matched_branch:
                results.append(
                    {
                        "repo": repo_name,
                        "repo_path": str(repo_path),
                        "source_branch": matched_branch,
                        "extra_branches": [],
                        "base_branch": base_key,
                        "default_target_branch": default_base,
                        "commits_count": 1,
                        "ahead_local_base": 1,
                        "ahead_remote_base": 0,
                        "changed_files_count": kept_count,
                        "dirty_worktrees": [],
                        "has_changes": True,
                        "already_merged_into_default": False,
                        "landed_branch": "",
                    }
                )
            continue

        # Gather existing task branches (integration + subtask branches)
        integ_exists = _git_ref_ok(repo_path, integ_branch)
        sub_branches: list[str] = []
        dirty_worktrees: list[str] = []
        for s in r_subs:
            b = str(s.get("branch") or "").strip()
            if b and b != integ_branch and b not in sub_branches and _git_ref_ok(repo_path, b):
                sub_branches.append(b)
            wt = s.get("worktree_path")
            if wt and (include_branches or s.get("status") != "done"):
                wt_p = Path(wt)
                if wt_p.exists():
                    rc_st, out_st = _git_run(wt_p, ["status", "--porcelain", "--untracked-files=normal"])
                    if rc_st == 0 and out_st.strip():
                        dirty_worktrees.append(str(wt_p))

        source_branch = ""
        extra_branches: list[str] = []
        commits_count = 0

        if integ_exists:
            integ_ahead = _ahead_count(base_ref, integ_branch)
            if integ_ahead > 0:
                source_branch = integ_branch
                commits_count = integ_ahead
            else:
                for sb in reversed(sub_branches):
                    cnt = _ahead_count(base_ref, sb)
                    if cnt > 0:
                        source_branch = sb
                        commits_count = cnt
                        break
                if not source_branch:
                    source_branch = integ_branch
        else:
            for sb in reversed(sub_branches):
                cnt = _ahead_count(base_ref, sb)
                if cnt > 0:
                    source_branch = sb
                    commits_count = cnt
                    break
            if not source_branch and sub_branches:
                source_branch = sub_branches[-1]

        if source_branch:
            for sb in sub_branches:
                if sb != source_branch and _ahead_count(source_branch, sb) > 0:
                    extra_branches.append(sb)
            if integ_exists and source_branch != integ_branch and _ahead_count(source_branch, integ_branch) > 0:
                extra_branches.append(integ_branch)

        # Also check ahead against origin/<default_base> in case local base was fast-forwarded or behind remote
        remote_base_ref = f"origin/{default_base}"
        has_remote_base = _git_ref_ok(repo_path, remote_base_ref)
        ahead_remote = _ahead_count(remote_base_ref, source_branch) if (source_branch and has_remote_base) else 0

        full_refs_map, full_ref_times, full_ref_display, target_refs_full, extra_refs_full, full_uses_remotes = (
            _collect_landing_refs(
                repo_path,
                default_base=default_base,
                cand_branches=[source_branch] if source_branch else [],
                done_targets=mp_done_targets.get(repo_name) or [],
                extra_local_refs=[base_ref] if base_ref not in (default_base, "HEAD") else [],
            )
        )

        unlanded_full, _kept_intro_full, landed_branch_full = (
            _branch_has_unlanded_content(
                repo_path,
                source_branch,
                target_refs_full,
                full_refs_map,
                extra_target_refs=extra_refs_full,
                ref_times=full_ref_times,
                ref_display=full_ref_display,
                uses_remotes=full_uses_remotes,
            )
            if (source_branch and (target_refs_full or extra_refs_full))
            else (bool(commits_count > 0 or ahead_remote > 0), [], "")
        )
        already_landed = bool(source_branch and not unlanded_full and not extra_branches and not dirty_worktrees)

        changed_files: list[str] = []
        if source_branch and (include_branches or unlanded_full):
            compare_ref = remote_base_ref if has_remote_base else base_ref
            rc_df, out_df = _git_run(repo_path, ["diff", "--name-only", f"{compare_ref}...{source_branch}"])
            if rc_df == 0:
                changed_files = [ln.strip() for ln in out_df.splitlines() if ln.strip()]

        has_changes = bool(
            (not already_landed)
            and (
                unlanded_full
                or len(extra_branches) > 0
                or len(dirty_worktrees) > 0
            )
        )

        if not has_changes and not (include_branches and source_branch):
            continue

        entry: dict[str, Any] = {
            "repo": repo_name,
            "repo_path": str(repo_path),
            "source_branch": source_branch,
            "extra_branches": extra_branches,
            "base_branch": base_ref,
            "default_target_branch": default_base,
            "commits_count": ahead_remote if has_remote_base else commits_count,
            "ahead_local_base": commits_count,
            "ahead_remote_base": ahead_remote,
            "changed_files_count": len(changed_files),
            "dirty_worktrees": dirty_worktrees,
            "has_changes": has_changes,
            "already_merged_into_default": already_landed,
            "landed_branch": landed_branch_full if already_landed else "",
        }

        if include_branches:
            branches, cur_branch, remotes = list_repo_branches(repo_path, default_base=default_base)
            compare_ref = base_ref if commits_count > 0 else (remote_base_ref if ahead_remote > 0 else base_ref)
            _, diff_stat = _git_run(repo_path, ["diff", "--stat", f"{compare_ref}..{source_branch}"]) if source_branch else (1, "")
            _, name_status = _git_run(repo_path, ["diff", "--name-status", f"{compare_ref}..{source_branch}"]) if source_branch else (1, "")
            _, log_out = _git_run(repo_path, ["log", "--oneline", "-n", "12", f"{compare_ref}..{source_branch}"]) if source_branch else (1, "")

            file_items: list[dict[str, Any]] = []
            seen_fi: set[str] = set()
            for ln in name_status.splitlines():
                parts = ln.split("\t")
                if len(parts) < 2:
                    continue
                st_code = parts[0].strip()
                rel = parts[-1].strip()
                if not rel or rel in seen_fi:
                    continue
                seen_fi.add(rel)
                auto_excl, excl_reason = classify_commit_file(rel)
                file_items.append(
                    {
                        "path": rel,
                        "status": st_code,
                        "auto_excluded": auto_excl,
                        "exclude_reason": excl_reason,
                    }
                )
            # Sort: kept files first, auto-excluded files at bottom for clean review
            file_items.sort(key=lambda x: (1 if x["auto_excluded"] else 0, x["path"]))
            auto_excluded_count = sum(1 for x in file_items if x["auto_excluded"])

            entry.update(
                {
                    "current_head_branch": cur_branch,
                    "branches": branches,
                    "remotes": remotes,
                    "default_remote": remotes[0] if remotes else "",
                    "diff_stat": diff_stat.strip(),
                    "commits": [ln.strip() for ln in log_out.splitlines() if ln.strip()],
                    "changed_files": changed_files[:40],
                    "file_items": file_items,
                    "auto_excluded_count": auto_excluded_count,
                }
            )

        results.append(entry)

    if cache_key is not None:
        with _FAST_CHANGES_LOCK:
            _FAST_CHANGES_CACHE[cache_key] = (time.monotonic(), [dict(item) for item in results])

    return results
