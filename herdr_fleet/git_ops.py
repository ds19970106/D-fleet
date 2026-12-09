"""Git worktree lifecycle, write-scope conflict checks, and serialized build locks."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import fcntl
import os
import re
import shutil
import subprocess
import threading
import time
from typing import Any


class GitOpsError(RuntimeError):
    """Raised when git worktree creation or removal fails."""


def sanitize_slug(raw: str, max_len: int = 24) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", raw.strip().lower()).strip("-_")
    if not cleaned:
        cleaned = "item"
    return cleaned[:max_len].rstrip("-_") or "item"


def make_agent_name(task_id: str, subtask_id: str, profile_label: str) -> str:
    """Build a valid Herdr agent name matching [a-z][a-z0-9_-]{0,31}."""
    base = f"{task_id.lower()}-{subtask_id.lower()}-{sanitize_slug(profile_label, 10)}"
    cleaned = re.sub(r"[^a-z0-9_-]+", "-", base)
    if not cleaned or not cleaned[0].isalpha():
        cleaned = "a-" + cleaned
    return cleaned[:32].rstrip("-_")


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


def remove_worktree(repo_path: Path, worktree_path: Path, *, force: bool = False) -> None:
    if not worktree_path.exists():
        return
    cmd = ["git", "-C", str(repo_path), "worktree", "remove"]
    if force:
        cmd.append("--force")
    cmd.append(str(worktree_path))
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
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


def run_with_build_lock(
    locks_dir: Path,
    repo_name: str,
    command: list[str],
) -> int:
    """Serialize heavy C++/Rust builds and tests per repository via flock."""
    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_file = locks_dir / f"{sanitize_slug(repo_name, 32)}.build.lock"
    with lock_file.open("a+", encoding="utf-8") as fh:
        started_wait = time.monotonic()
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"[herdr-fleet] Waiting for {repo_name} build lock ({lock_file})...", flush=True)
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            waited = time.monotonic() - started_wait
            print(f"[herdr-fleet] Acquired {repo_name} build lock after {waited:.1f}s", flush=True)
        fh.seek(0)
        fh.truncate()
        fh.write(f"pid={os.getpid()} cmd={' '.join(command)}\n")
        fh.flush()
        try:
            proc = subprocess.run(command)
            return proc.returncode
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


_BUILD_CACHE_NAMES = ("build", "bin", "target", "node_modules")
_SKIP_ARCHIVE_DIRS = {".git", "build", "bin", "target", "node_modules", "__pycache__"}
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
_FAST_CHANGES_TTL_SEC = 60.0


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


def _classify_branch_landing(
    repo_path: Path,
    src_branch: str,
    target_refs: list[str],
    refs_map: dict[str, str] | None = None,
) -> tuple[str, list[str]]:
    """Classify `src_branch` against `target_refs`.

    Returns (status, kept_files) where status is one of:
    - "ancestor": `src_branch` is already in target's commit ancestry
    - "content_matches": `src_branch` introduced substantive files whose contents already match a target ref
    - "only_temp_or_empty": `src_branch` introduced 0 substantive (non-temp/non-report) files
    - "unlanded": `src_branch` has unlanded substantive file changes
    """
    if not src_branch or not target_refs:
        return "only_temp_or_empty", []
    src_sha = refs_map.get(src_branch, "") if refs_map else ""
    for tr in target_refs:
        tr_sha = refs_map.get(tr, "") if refs_map else ""
        if src_sha and tr_sha and src_sha == tr_sha:
            return "ancestor", []
        rc_mb, _ = _git_run(
            repo_path,
            ["merge-base", "--is-ancestor", src_branch, tr],
            timeout=2.0,
        )
        if rc_mb == 0:
            return "ancestor", []

    primary_ref = target_refs[0]
    rc_intro, out_intro = _git_run(
        repo_path,
        ["diff", "--name-only", f"{primary_ref}...{src_branch}"],
        timeout=3.0,
    )
    if rc_intro != 0:
        return "unlanded", []
    intro_files = [ln.strip() for ln in out_intro.splitlines() if ln.strip()]
    kept_files = [f for f in intro_files if not classify_commit_file(f)[0]]
    if not kept_files:
        return "only_temp_or_empty", []

    for tr in target_refs:
        rc_same, _ = _git_run(
            repo_path,
            ["diff", "--quiet", tr, src_branch, "--", *kept_files],
            timeout=3.0,
        )
        if rc_same == 0:
            return "content_matches", kept_files

    return "unlanded", kept_files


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
            }

    created_unix = _parse_iso_unix(task_created_at)
    unpushed_repos: list[str] = []
    pushed_repos: list[str] = []
    landed_branch = ""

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

        ref_patterns = [
            f"refs/heads/{default_base}",
            f"refs/remotes/origin/{default_base}",
            *(f"refs/heads/{b}" for b in cand_branches),
            *(f"refs/remotes/origin/{tb}" for tb in done_targets),
            *(f"refs/heads/{tb}" for tb in done_targets),
        ]
        rc_refs, out_refs = _git_run(
            repo_path,
            ["for-each-ref", "--format=%(refname:short) %(objectname)", *dict.fromkeys(ref_patterns)],
            timeout=2.0,
        )
        refs_map: dict[str, str] = {}
        if rc_refs == 0:
            for ln in out_refs.splitlines():
                parts = ln.strip().split(None, 1)
                if len(parts) == 2:
                    refs_map[parts[0]] = parts[1]

        remote_key = f"origin/{default_base}"
        target_refs: list[str] = []
        if remote_key in refs_map:
            target_refs.append(remote_key)
        elif default_base in refs_map:
            target_refs.append(default_base)
        for tb in done_targets:
            if f"origin/{tb}" in refs_map and f"origin/{tb}" not in target_refs:
                target_refs.append(f"origin/{tb}")
            elif tb in refs_map and tb not in target_refs:
                target_refs.append(tb)

        primary_cands = [cb for cb in cand_branches if cb in refs_map]
        if not primary_cands or not target_refs:
            if done_targets:
                pushed_repos.append(repo_name)
                if not landed_branch:
                    landed_branch = done_targets[-1]
            continue

        to_check = [integ_branch] if integ_branch in refs_map else primary_cands
        repo_unpushed = False
        repo_pushed = False
        for cb in to_check:
            landing, _kept = _classify_branch_landing(repo_path, cb, target_refs, refs_map)
            if landing == "unlanded":
                repo_unpushed = True
                break
            if landing == "content_matches":
                repo_pushed = True
            elif landing == "ancestor":
                if done_targets:
                    repo_pushed = True
                else:
                    # Distinguish real landed task commits from an untouched branch created at an old base commit
                    rc_ct, out_ct = _git_run(repo_path, ["show", "-s", "--format=%ct", cb], timeout=2.0)
                    tip_unix = float(out_ct.strip()) if (rc_ct == 0 and out_ct.strip().isdigit()) else None
                    if created_unix is not None and tip_unix is not None:
                        if tip_unix >= (created_unix - 2.0):
                            repo_pushed = True
                    elif any(s.get("merged_commit") for s in r_subs):
                        repo_pushed = True

        if repo_unpushed:
            unpushed_repos.append(repo_name)
        elif repo_pushed:
            pushed_repos.append(repo_name)
            if not landed_branch:
                landed_branch = done_targets[-1] if done_targets else default_base

    if unpushed_repos:
        state = "pending_push"
    elif pushed_repos:
        state = "pushed"
    else:
        state = "no_code_changes"

    res = {
        "state": state,
        "unpushed_repos": unpushed_repos,
        "pushed_repos": pushed_repos,
        "target_branch": landed_branch if state == "pushed" else "",
    }
    with _FAST_CHANGES_LOCK:
        _FAST_DELIVERY_CACHE[cache_key] = (
            now_m,
            {
                **res,
                "unpushed_repos": list(unpushed_repos),
                "pushed_repos": list(pushed_repos),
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
    ) -> tuple[bool, list[str]]:
        landing, kept_files = _classify_branch_landing(repo_path, src_branch, target_refs, refs_map)
        return (landing == "unlanded"), kept_files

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
            ref_patterns = [
                f"refs/heads/{default_base}",
                f"refs/remotes/origin/{default_base}",
                *(f"refs/heads/{b}" for b in cand_branches),
                *(f"refs/remotes/origin/{tb}" for tb in done_targets),
                *(f"refs/heads/{tb}" for tb in done_targets),
            ]
            if base_ref not in (default_base, "HEAD"):
                ref_patterns.append(f"refs/heads/{base_ref}")
            rc_refs, out_refs = _git_run(
                repo_path,
                ["for-each-ref", "--format=%(refname:short) %(objectname)", *dict.fromkeys(ref_patterns)],
                timeout=2.0,
            )
            refs_map: dict[str, str] = {}
            if rc_refs == 0:
                for ln in out_refs.splitlines():
                    parts = ln.strip().split(None, 1)
                    if len(parts) == 2:
                        refs_map[parts[0]] = parts[1]

            base_key = default_base if default_base in refs_map else base_ref
            remote_key = f"origin/{default_base}"
            # Prefer origin/<default_base> as pushed truth when a remote tracking branch exists
            target_refs: list[str] = []
            if remote_key in refs_map:
                target_refs.append(remote_key)
            elif base_key in refs_map:
                target_refs.append(base_key)
            for tb in done_targets:
                if f"origin/{tb}" in refs_map and f"origin/{tb}" not in target_refs:
                    target_refs.append(f"origin/{tb}")
                elif tb in refs_map and tb not in target_refs:
                    target_refs.append(tb)

            matched_branch = ""
            kept_count = 0
            # Check primary branch (integration branch if present, else latest existing subtask branch)
            primary_cands = [cb for cb in cand_branches if cb in refs_map]
            if primary_cands and target_refs:
                # If integration branch exists, it is the canonical task head; only check subtask branches if no integration branch exists
                to_check = [integ_branch] if integ_branch in refs_map else primary_cands
                for cb in to_check:
                    unlanded, kept_files = _branch_has_unlanded_content(
                        repo_path, cb, target_refs, refs_map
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

        target_refs_full: list[str] = []
        if has_remote_base:
            target_refs_full.append(remote_base_ref)
        elif _git_ref_ok(repo_path, base_ref):
            target_refs_full.append(base_ref)
        for tb in mp_done_targets.get(repo_name) or []:
            if _git_ref_ok(repo_path, f"origin/{tb}") and f"origin/{tb}" not in target_refs_full:
                target_refs_full.append(f"origin/{tb}")
            elif _git_ref_ok(repo_path, tb) and tb not in target_refs_full:
                target_refs_full.append(tb)

        unlanded_full, _kept_intro_full = (
            _branch_has_unlanded_content(repo_path, source_branch, target_refs_full)
            if (source_branch and target_refs_full)
            else (bool(commits_count > 0 or ahead_remote > 0), [])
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
