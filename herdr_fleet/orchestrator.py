"""Core fleet orchestration: task submission, DAG planning, dispatching, syncing, reporting."""

from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
from typing import Any, Iterator

_SUBMIT_LOCK = threading.Lock()
_LAST_WS_META_CACHE: dict[str, tuple[str, str]] = {}


@contextmanager
def _dispatch_file_lock(cfg: FleetConfig, *, blocking: bool = True) -> Iterator[bool]:
    """Cross-process flock preventing report CLI and web daemon from double-dispatching."""
    cfg.locks_dir.mkdir(parents=True, exist_ok=True)
    lock_file = cfg.locks_dir / "dispatch.lock"
    fh = lock_file.open("a+", encoding="utf-8")
    acquired = False
    try:
        flags = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            fcntl.flock(fh.fileno(), flags)
            acquired = True
        except BlockingIOError:
            acquired = False
        yield acquired
    finally:
        if acquired:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        fh.close()

from .acceptance_gate import AcceptanceGateError, validate_task_level_acceptance
from .config import FleetConfig, ProfileConfig, RepoConfig, profile_args_with_thinking_level
from .contexts import (
    build_planner_context_bundle,
    build_qa_context_bundle,
    build_reviewer_context_bundle,
    build_worker_context_bundle,
    check_scope_violations,
)
from .db import (
    VALID_QA_MODES,
    FleetDB,
    merge_test_cases,
    normalize_acceptance_tier,
    normalize_priority,
    normalize_test_cases,
    utc_now,
    validate_test_cases_for_done,
)
from .git_ops import (
    _BUILD_CACHE_NAMES,
    _SKIP_ARCHIVE_DIRS,
    _is_tracked_in_git,
    acquire_pool_slot,
    archive_untracked_artifacts,
    auto_commit_pending_work,
    compute_pool_slot_paths,
    create_worktree,
    ensure_integration_branch,
    init_worktree_submodules,
    inspect_task_repo_changes,
    invalidate_repo_changes_cache,
    is_pool_slot_path,
    is_test_file,
    make_agent_name,
    make_integration_branch,
    merge_branch_into_integration,
    normalize_scope_entry,
    prune_build_caches,
    release_pool_slot,
    remove_worktree,
    sanitize_slug,
    scopes_overlap,
    seed_worktree_caches,
    summarize_task_repo_delivery,
    sync_base_branch,
)
from .herdr_client import HerdrClient, HerdrError
from .mounted_agents import build_mounted_repair_task_spec, project_active_mounted_for_fleet
from .prompts import (
    build_agent_attachment_prompt,
    build_coordinator_bootstrap_prompt,
    build_correction_message,
    build_dependency_wakeup_prompt,
    build_followup_prompt,
    build_followup_extension_wakeup_prompt,
    build_merge_push_prompt,
    build_planner_prompt,
    build_qa_design_prompt,
    build_task_intake_prompt,
    build_test_review_prompt,
    build_worker_prompt,
)
from .resources import HostResourceSnapshot, probe_host_resources


@dataclass
class FleetView:
    total_agents: int = 0
    task_agents: int = 0
    mounted_agents: int = 0
    standing_agents: int = 0
    working: int = 0
    idle: int = 0
    blocked: int = 0
    done: int = 0
    unknown: int = 0
    max_active_agents: int = 100
    herdr_connected: bool = False
    host_resources: HostResourceSnapshot | None = None
    by_model: dict[str, dict[str, int]] = field(default_factory=dict)
    mounted_agent_summary: dict[str, Any] = field(default_factory=dict)
    auth_pools: dict[str, dict[str, Any]] = field(default_factory=dict)
    profile_usage: dict[str, dict[str, Any]] = field(default_factory=dict)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    agents: list[dict[str, Any]] = field(default_factory=list)
    unmanaged_agents: list[dict[str, Any]] = field(default_factory=list)
    alerts: list[dict[str, Any]] = field(default_factory=list)


def _enforce_acceptance_gate(
    db: FleetDB,
    sub: dict[str, Any],
    *,
    test_cases: list[dict[str, Any]] | None,
    stage: str,
    checks: str = "",
    summary: str = "",
    report_status: str = "",
) -> None:
    """Enforce task-level live-run acceptance before any state mutation."""
    task = db.get_task(sub["task_id"])
    all_task_subs = db.list_subtasks(sub["task_id"])
    gate = validate_task_level_acceptance(
        subtask=sub,
        test_cases=test_cases,
        stage=stage,
        task=task,
        all_task_subtasks=all_task_subs,
        checks=checks,
        summary=summary,
        report_status=report_status,
    )
    if gate.passed:
        return

    violation_summary = "; ".join(f"{v.code}({v.tc_id})" for v in gate.violations[:5])
    db.add_event(
        "acceptance_gate_blocked",
        f"[{stage}] {sub['id']} 被任务级实盘验收门禁拦截: {violation_summary}",
        task_id=sub["task_id"],
        subtask_id=sub["id"],
    )
    raise AcceptanceGateError(gate)


STALL_GRACE_SECONDS = 20.0
STALLED_SUMMARY_PREFIX = "[异常中断] "

_COOLDOWN_ERROR_LABELS: tuple[str, ...] = ("API 限流", "配额不足")

_HARD_PLANNER_KEYWORDS: tuple[str, ...] = (
    "架构",
    "重构",
    "协议",
    "同步",
    "性能",
    "安全",
    "迁移",
    "跨仓",
    "疑难",
    "死锁",
    "deadlock",
    "architecture",
    "protocol",
    "refactor",
)
_HARD_PLANNER_WORD_RE = re.compile(r"\bdsl\b", re.IGNORECASE)

_PANE_ERROR_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"(exceeded retry limit.*|429\s+Too Many Requests.*|rate[\s_-]*limit.*)", re.IGNORECASE), "API 限流"),
    (
        re.compile(
            r"(insufficient[_ ]quota|out of quota|credit balance|billing.*limit|"
            r"usage[\s_-]*limit|hit your.*limit|weekly[\s_-]*limit|5[\s_-]*hour[\s_-]*limit|"
            r"purchase more credits|reached your.*limit)",
            re.IGNORECASE,
        ),
        "配额不足",
    ),
    (re.compile(r"(Yes,\s*I trust this folder|Do you trust the files)", re.IGNORECASE), "等待目录信任确认"),
    (re.compile(r"(hook needs review|hooks?.*needs? review)", re.IGNORECASE), "等待 Hook 审核确认"),
    (re.compile(r"(Auto is now the default agent mode|esc to dismiss)", re.IGNORECASE), "等待关闭 CLI 启动提示框"),
    (
        re.compile(
            r"(thinking_budget.*(?:positive integer|131072|invalid)|InternalError\.Algo\.InvalidParameter.*thinking_budget)",
            re.IGNORECASE,
        ),
        "DeepSeek 思考预算超限",
    ),
    (re.compile(r"(stream disconnected|stream error|API error|overloaded_error|502 Bad Gateway|503 Service|504 Gateway|ECONNREFUSED|connection reset|timed out)", re.IGNORECASE), "服务/网络异常"),
    (re.compile(r"(Traceback \(most recent call last\)|^fatal:|\bUnhandled\b)", re.IGNORECASE), "运行崩溃"),
]


_PANE_BG_ACTIVE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\b([1-9]\d*)\s+task\(s\)\s*·\s*/tasks\b", re.IGNORECASE), "后台任务执行中"),
    (re.compile(r"●\s*\[\d{2}:\d{2}:\d{2}\].*\brunning\b", re.IGNORECASE), "后台命令运行中"),
    (re.compile(r"\b([1-9]\d*)\s+(?:sub)?agent\(s\)\b", re.IGNORECASE), "后台子 Agent 运行中"),
    (re.compile(r"●\s*Agent\([^)]+\)", re.IGNORECASE), "后台子 Agent 运行中"),
    (re.compile(r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏⢿⣻⣽⣾⣷⣯⣟⡿]\s+\d+/\d+\s+steps\b"), "步骤执行中"),
    (re.compile(r"\b(?:Esc|Ctrl\+C)\s+to\s+(?:interrupt|cancel)\b", re.IGNORECASE), "任务执行中"),
    (
        re.compile(
            r"(?:正在等待|等待).{0,24}(?:子代理|子\s*agent|subagent|后台任务|后台|审计返回|调研.{0,8}(?:完成|返回)|并发.{0,8}(?:完成|返回))",
            re.IGNORECASE,
        ),
        "等待后台子 Agent 返回",
    ),
]


def detect_pane_background_activity(pane_text: str) -> str:
    """Detect active background tasks/subagents in the live footer (bottom lines) of agy/codex."""
    if not pane_text:
        return ""
    lines = [ln.strip() for ln in pane_text.splitlines() if ln.strip()]
    tail = lines[-16:]
    for pattern, label in _PANE_BG_ACTIVE_PATTERNS:
        for ln in reversed(tail):
            if pattern.search(ln):
                return label
    return ""


def detect_pane_error(pane_text: str) -> str:
    """Inspect recent pane lines and return a concise diagnostic error line if found."""
    if not pane_text:
        return ""
    lines = [ln.strip() for ln in pane_text.splitlines() if ln.strip()]
    # Scan from bottom up so the most recent error wins
    for pattern, label in _PANE_ERROR_PATTERNS:
        for ln in reversed(lines[-40:]):
            if pattern.search(ln):
                cleaned = re.sub(r"^[■▲⚠•›>]+\s*", "", ln).strip()
                if len(cleaned) > 160:
                    cleaned = cleaned[:157] + "..."
                return f"{label}: {cleaned}" if label not in cleaned else cleaned
    return ""


def _seconds_since_iso(ts: str | None) -> float | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
    except Exception:
        return None


def _read_pane_text(herdr: HerdrClient, pane_id: str, lines: int = 30) -> str:
    reader = getattr(herdr, "pane_read", None)
    if not pane_id or not callable(reader):
        return ""
    try:
        return str(reader(pane_id, lines=lines) or "")
    except Exception:
        return ""


def _read_pane_diagnostic(herdr: HerdrClient, pane_id: str) -> str:
    return detect_pane_error(_read_pane_text(herdr, pane_id, lines=30))


def normalize_subtask_id(task_id: str, raw_id: str) -> str:
    prefix = f"{task_id}-"
    cleaned = raw_id.strip()
    if cleaned.upper().startswith(prefix.upper()):
        return cleaned
    return f"{task_id}-{cleaned}"


def _write_brief(cfg: FleetConfig, filename: str, content: str) -> Path:
    cfg.briefs_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.briefs_dir / filename
    path.write_text(content, encoding="utf-8")
    return path


_CODEX_CONFIG_LOCK = threading.Lock()


def _resolve_git_main_repo_root(cwd: Path) -> Path | None:
    """If cwd is a git worktree ('.git' file pointing to '<repo>/.git/worktrees/<name>'), return '<repo>'."""
    git_entry = cwd / ".git"
    if git_entry.is_dir():
        return cwd.resolve()
    if git_entry.is_file():
        try:
            text = git_entry.read_text(encoding="utf-8", errors="replace").strip()
            if text.lower().startswith("gitdir:"):
                raw_dir = text.split(":", 1)[1].strip()
                gitdir = Path(raw_dir)
                if not gitdir.is_absolute():
                    gitdir = (cwd / gitdir).resolve()
                else:
                    gitdir = gitdir.resolve()
                # Typical worktree gitdir: <repo>/.git/worktrees/<name>
                for parent in (gitdir, *gitdir.parents):
                    if parent.name == ".git":
                        return parent.parent.resolve()
        except Exception:
            pass
    return None


def _ensure_codex_trusted_paths(cfg: FleetConfig, profile: ProfileConfig, cwd: Path) -> None:
    """Ensure Codex trusts the target repo/worktree root in CODEX_HOME/config.toml to prevent startup trust prompts."""
    import tempfile as _tempfile

    raw_home = str((profile.env or {}).get("CODEX_HOME") or "").strip()
    codex_home = Path(raw_home).expanduser() if raw_home else (Path.home() / ".codex")
    config_path = codex_home / "config.toml"
    if not config_path.is_file():
        return

    tmp_root = Path(_tempfile.gettempdir()).resolve()
    codex_home_is_tmp = codex_home.resolve().is_relative_to(tmp_root)

    candidates: list[Path] = []
    main_repo = _resolve_git_main_repo_root(cwd)
    if main_repo is not None:
        candidates.append(main_repo)
    candidates.append(cfg.worktree_root.resolve())
    try:
        cwd_res = cwd.resolve()
        if not cwd_res.is_relative_to(cfg.worktree_root.resolve()):
            candidates.append(cwd_res)
    except Exception:
        pass

    to_trust: list[str] = []
    seen: set[str] = set()
    for p in candidates:
        try:
            rp = p.resolve()
        except Exception:
            continue
        if not codex_home_is_tmp and rp.is_relative_to(tmp_root):
            continue
        s = str(rp)
        if s not in seen:
            seen.add(s)
            to_trust.append(s)

    if not to_trust:
        return

    with _CODEX_CONFIG_LOCK:
        try:
            text = config_path.read_text(encoding="utf-8", errors="replace")
        except Exception:
            return
        additions: list[str] = []
        for path_str in to_trust:
            escaped = path_str.replace("\\", "\\\\").replace('"', '\\"')
            header = f'[projects."{escaped}"]'
            if header not in text:
                additions.append(f'\n{header}\ntrust_level = "trusted"\n')
        if additions:
            sep = "" if text.endswith("\n") else "\n"
            try:
                config_path.write_text(text + sep + "".join(additions), encoding="utf-8")
            except Exception:
                pass


def _ensure_codex_fleet_hygiene(profile: ProfileConfig) -> None:
    """Disable configured non-coding skill prefixes in dedicated Fleet CODEX_HOME (never touches personal ~/.codex)."""
    import tempfile as _tempfile

    raw_home = str((profile.env or {}).get("CODEX_HOME") or "").strip()
    raw_prefixes = str((profile.env or {}).get("FLEET_DISABLE_SKILL_PREFIXES") or "").strip()
    if not raw_home or not raw_prefixes:
        return
    prefixes = [p.strip() for p in raw_prefixes.split(",") if p.strip()]
    if not prefixes:
        return
    codex_home = Path(raw_home).expanduser()
    personal_home = (Path.home() / ".codex").resolve()
    try:
        resolved_home = codex_home.resolve()
    except Exception:
        return
    if resolved_home == personal_home:
        return
    config_path = codex_home / "config.toml"
    if not config_path.is_file():
        return
    tmp_root = Path(_tempfile.gettempdir()).resolve()
    if not resolved_home.is_relative_to(tmp_root):
        skills_root = Path.home() / ".agents" / "skills"
    else:
        return
    if not skills_root.is_dir():
        return
    matched_skills: list[Path] = []
    for pref in prefixes:
        matched_skills.extend(sorted(skills_root.glob(f"{pref}*/SKILL.md")))
    if not matched_skills:
        return
    with _CODEX_CONFIG_LOCK:
        try:
            text = config_path.read_text(encoding="utf-8", errors="replace")
        except Exception:
            return
        additions: list[str] = []
        for sk in matched_skills:
            sk_str = str(sk)
            if sk_str not in text:
                escaped = sk_str.replace("\\", "\\\\").replace('"', '\\"')
                additions.append(f'\n[[skills.config]]\npath = "{escaped}"\nenabled = false\n')
        if additions:
            sep = "" if text.endswith("\n") else "\n"
            try:
                config_path.write_text(text + sep + "".join(additions), encoding="utf-8")
            except Exception:
                pass


def _build_effective_agent_args(
    cfg: FleetConfig,
    profile: ProfileConfig,
    agent_name: str,
    cwd: Path,
) -> list[str]:
    """Build CLI args for launching an agent cleanly without interactive trust prompts or dead plugins."""
    args = profile_args_with_thinking_level(profile)
    if profile.kind == "agy" and not any(arg.split("=", 1)[0] == "--settings" for arg in args):
        cfg.briefs_dir.mkdir(parents=True, exist_ok=True)
        settings_path = cfg.briefs_dir / f"{sanitize_slug(agent_name, 32)}.agy-settings.json"
        trusted = list(dict.fromkeys([str(cwd), str(Path.home())]))
        settings_path.write_text(
            json.dumps({"trustedWorkspaces": trusted}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        args.extend(["--settings", str(settings_path)])
    elif profile.kind == "codex":
        _ensure_codex_trusted_paths(cfg, profile, cwd)
        _ensure_codex_fleet_hygiene(profile)
        # Strip heavy desktop plugins/apps (~22KB dead tool schemas per turn) unless explicitly enabled
        for feat in ("plugins", "apps"):
            already = any(
                args[i] in ("--disable", "--enable") and i + 1 < len(args) and args[i + 1] == feat
                for i in range(len(args))
            )
            if not already:
                args.extend(["--disable", feat])
    return args


def _deliver_brief(
    herdr: HerdrClient,
    agent_name: str,
    brief_path: Path,
    instruction: str,
    *,
    settle_sec: float = 0.8,
) -> None:
    """Deliver a crisp 1-line prompt referencing a local brief file (avoids PTY multiline truncation)."""
    if settle_sec > 0:
        time.sleep(settle_sec)
    herdr.agent_prompt(agent_name, f"{instruction}：{brief_path}")


def _is_profile_routable(cfg: FleetConfig, profile_name: str) -> bool:
    """Return True if profile or any balance_with peer has positive profile & auth_pool concurrency."""
    prof = cfg.profiles.get(profile_name)
    if prof is None:
        return False
    candidates = [profile_name, *(prof.balance_with or [])]
    for cand in candidates:
        p = cfg.profiles.get(cand)
        if p is None or int(p.max_concurrent) <= 0:
            continue
        if p.auth_pool:
            pool = cfg.auth_pools.get(p.auth_pool)
            if pool is not None and int(pool.max_concurrent) <= 0:
                continue
        return True
    return False


def detect_parallel_write_scope_overlaps(subtasks: list[dict[str, Any]]) -> list[tuple[str, str, str, list[str]]]:
    """Detect same-repo parallel subtasks (no dependency path between them) with overlapping write_scope."""
    dep_map: dict[str, set[str]] = {s["id"]: set(s.get("depends_on") or []) for s in subtasks}

    def _reaches(a: str, b: str, vis: set[str] | None = None) -> bool:
        seen = vis if vis is not None else set()
        for d in dep_map.get(a, ()):
            if d == b:
                return True
            if d not in seen:
                seen.add(d)
                if _reaches(d, b, seen):
                    return True
        return False

    overlaps: list[tuple[str, str, str, list[str]]] = []
    for i in range(len(subtasks)):
        for j in range(i + 1, len(subtasks)):
            s1, s2 = subtasks[i], subtasks[j]
            if s1.get("repo") != s2.get("repo"):
                continue
            if _reaches(s1["id"], s2["id"]) or _reaches(s2["id"], s1["id"]):
                continue
            ws1 = [str(x).strip().strip("/") for x in (s1.get("write_scope") or []) if str(x).strip()]
            ws2 = [str(x).strip().strip("/") for x in (s2.get("write_scope") or []) if str(x).strip()]
            shared = sorted(
                {
                    a
                    for a in ws1
                    for b in ws2
                    if a == b or a.startswith(b + "/") or b.startswith(a + "/") or a in ("*", "**", ".") or b in ("*", "**", ".")
                }
            )
            if shared:
                overlaps.append((s1["id"], s2["id"], str(s1.get("repo") or ""), shared))
    return overlaps


def validate_dag(
    subtasks: list[dict[str, Any]],
    *,
    external_ids: set[str] | None = None,
) -> None:
    """Ensure no missing dependency references or cycles exist in the DAG."""
    ids = {s["id"] for s in subtasks}
    allowed = ids | (external_ids or set())
    adj: dict[str, list[str]] = {}
    for s in subtasks:
        deps = s.get("depends_on") or []
        for dep in deps:
            if dep not in allowed:
                raise ValueError(f"Subtask {s['id']} depends on unknown subtask {dep}")
        adj[s["id"]] = [d for d in deps if d in ids]

    visiting: set[str] = set()
    visited: set[str] = set()

    def dfs(node: str) -> None:
        if node in visiting:
            raise ValueError(f"Cycle detected in subtask dependencies involving {node}")
        if node in visited:
            return
        visiting.add(node)
        for dep in adj.get(node, []):
            dfs(dep)
        visiting.remove(node)
        visited.add(node)

    for node in ids:
        dfs(node)


SOFT_SUBTASK_PROMPT_WARN_CHARS = 2200
MAX_SUBTASK_PROMPT_CHARS = 3000
MAX_SCOPE_SUMMARY_CHARS = 260
MAX_TEST_CASES_PER_SUBTASK = 10
MAX_TEST_CASES_TOTAL_CHARS = 3000
MAX_TEST_CASE_FIELD_CHARS = 200
MAX_MOCKS_PER_CASE = 4
MAX_MOCK_ITEM_CHARS = 80
MAX_REPORT_SUMMARY_CHARS = 600
MAX_TEST_EVIDENCE_CHARS = 320


def _compact_report_text(text: str, max_chars: int) -> str:
    s = str(text or "").strip()
    if len(s) <= max_chars:
        return s
    return s[: max(0, max_chars - 1)].rstrip() + "…"


def _find_intra_prompt_duplication(text: str) -> tuple[str, int] | None:
    """Detect repeated rules/paragraphs within a single subtask prompt (punctuation-insensitive)."""
    if len(text or "") < 600:
        return None
    prose = re.sub(r"```[\s\S]*?```", "\n", text or "")
    prose = re.sub(r"`[^`\n]+`", " ", prose)
    prose = re.sub(r"https?://\S+|(?<![A-Za-z0-9_])/[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+", " ", prose)
    norm_lines: list[str] = []
    for line in prose.splitlines():
        n = re.sub(r"[^\u4e00-\u9fffA-Za-z0-9]+", "", line).lower()
        if len(n) >= 20:
            norm_lines.append(n)
    if not norm_lines:
        return None
    line_counts = Counter(norm_lines)
    for n, cnt in line_counts.most_common():
        if (cnt >= 2 and len(n) >= 50) or (cnt >= 3 and len(n) >= 24):
            return n[:40], cnt
    joined = "|".join(norm_lines)
    best: tuple[str, int] | None = None
    seen: set[str] = set()
    win = 20
    for n in norm_lines:
        if len(n) < win:
            continue
        for i in range(0, len(n) - win + 1, 2):
            sub = n[i : i + win]
            if sub in seen:
                continue
            if len(re.findall(r"[\u4e00-\u9fff]", sub)) < 3:
                continue
            seen.add(sub)
            cnt = joined.count(sub)
            if cnt >= 3 and (best is None or cnt > best[1]):
                best = (sub, cnt)
    return best


def _find_cross_subtask_copy_paste(
    subtasks: list[dict[str, Any]],
) -> list[tuple[str, str, int, int]]:
    """Detect >=5 contiguous identical non-trivial lines (>=300 chars) duplicated across sibling prompts."""
    if len(subtasks) < 2:
        return []
    per_sub_lines: list[tuple[str, list[str]]] = []
    for s in subtasks:
        lines = [
            re.sub(r"\s+", " ", ln).strip()
            for ln in str(s.get("prompt") or "").splitlines()
        ]
        norm = [ln for ln in lines if len(ln) >= 12]
        per_sub_lines.append((str(s.get("id") or "?"), norm))

    hits: list[tuple[str, str, int, int]] = []
    for i in range(len(per_sub_lines)):
        sid1, lines1 = per_sub_lines[i]
        if len(lines1) < 5:
            continue
        windows1: dict[tuple[str, ...], int] = {}
        for k in range(len(lines1) - 4):
            block = tuple(lines1[k : k + 5])
            char_len = sum(len(x) for x in block)
            if char_len >= 300:
                windows1[block] = char_len
        if not windows1:
            continue
        for j in range(i + 1, len(per_sub_lines)):
            sid2, lines2 = per_sub_lines[j]
            if len(lines2) < 5:
                continue
            for k in range(len(lines2) - 4):
                block = tuple(lines2[k : k + 5])
                if block in windows1:
                    hits.append((sid1, sid2, 5, windows1[block]))
                    break
    return hits


def validate_test_cases_conciseness(
    subtask_id: str,
    test_cases: list[dict[str, Any]],
    *,
    stage: str = "qa_publish",
) -> None:
    """Reject bloated test-case lists at design/publish time so QA/Worker briefs stay lean."""
    if not test_cases:
        return
    issues: list[str] = []
    if len(test_cases) > MAX_TEST_CASES_PER_SUBTASK:
        issues.append(
            f"{subtask_id} 用例数 {len(test_cases)} 超过上限 {MAX_TEST_CASES_PER_SUBTASK} 条"
            "（请合并等价用例，保留高杠杆主路径与关键风险断言）"
        )
    design_payload: list[dict[str, Any]] = []
    for tc in test_cases:
        tc_id = str(tc.get("id") or "?")
        sc = str(tc.get("scenario") or "").strip()
        ex = str(tc.get("expected") or "").strip()
        mocks = tc.get("mocks") or []
        if len(sc) > MAX_TEST_CASE_FIELD_CHARS:
            issues.append(
                f"{subtask_id}/{tc_id} scenario 长度 {len(sc)} 超过上限 {MAX_TEST_CASE_FIELD_CHARS} 字"
            )
        if len(ex) > MAX_TEST_CASE_FIELD_CHARS:
            issues.append(
                f"{subtask_id}/{tc_id} expected 长度 {len(ex)} 超过上限 {MAX_TEST_CASE_FIELD_CHARS} 字"
            )
        if isinstance(mocks, list):
            if len(mocks) > MAX_MOCKS_PER_CASE:
                issues.append(
                    f"{subtask_id}/{tc_id} mocks 条数 {len(mocks)} 超过上限 {MAX_MOCKS_PER_CASE}"
                )
            for m in mocks:
                ms = str(m or "").strip()
                if len(ms) > MAX_MOCK_ITEM_CHARS:
                    issues.append(
                        f"{subtask_id}/{tc_id} mock 描述过长（{len(ms)}>{MAX_MOCK_ITEM_CHARS} 字，请改用紧凑短标签如 none / node_vm_render）"
                    )
                    break
        design_payload.append(
            {
                "id": tc_id,
                "title": str(tc.get("title") or ""),
                "scenario": sc,
                "expected": ex,
                "kind": str(tc.get("kind") or ""),
                "fidelity": str(tc.get("fidelity") or ""),
                "dimension": str(tc.get("dimension") or ""),
                "mocks": list(mocks) if isinstance(mocks, list) else [],
            }
        )
    total_chars = len(json.dumps(design_payload, ensure_ascii=False, separators=(",", ":")))
    if total_chars > MAX_TEST_CASES_TOTAL_CHARS:
        issues.append(
            f"{subtask_id} 用例设计总长度 {total_chars} 超过上限 {MAX_TEST_CASES_TOTAL_CHARS} 字"
            "（请用紧凑断言表达、勿复述 prompt 需求、mocks 用短标签）"
        )
    if issues:
        raise ValueError(
            f"[{stage}] 测试用例精简门禁拦截（{subtask_id}）：" + "；".join(issues[:6])
        )


def validate_plan_conciseness(
    subtasks: list[dict[str, Any]],
    *,
    task_id: str = "",
) -> list[str]:
    """Enforce lean, non-redundant subtask prompts at plan apply; returns soft-warning messages."""
    errors: list[str] = []
    warnings: list[str] = []
    refs_hint = f"tasks/{task_id}/refs/<id>_spec.md" if task_id else "refs/<id>_spec.md"
    for s in subtasks:
        sid = str(s.get("id") or "?")
        prompt = str(s.get("prompt") or "")
        plen = len(prompt)
        if plen > MAX_SUBTASK_PROMPT_CHARS:
            errors.append(
                f"{sid} prompt 长度 {plen} 字超过硬上限 {MAX_SUBTASK_PROMPT_CHARS} 字："
                "(1) 删去函数体伪代码、源码已有常量清单及系统/纲领复述，仅保留目标+契约+不变量+path:symbol指针；"
                "(2) 若含多个独立交付目标请拆为正交子任务；"
                f"(3) 若确有不可压缩的大段 Schema/协议表，请落盘 `{refs_hint}` 并在 prompt 仅留路径指针"
            )
        elif plen > SOFT_SUBTASK_PROMPT_WARN_CHARS:
            warnings.append(
                f"{sid} prompt 偏长（{plen} 字 > 建议值 {SOFT_SUBTASK_PROMPT_WARN_CHARS} 字，上限 {MAX_SUBTASK_PROMPT_CHARS} 字），建议进一步删减伪代码/重复说明"
            )
        scope_summary = str(s.get("scope_summary") or "")
        if len(scope_summary) > MAX_SCOPE_SUMMARY_CHARS:
            errors.append(
                f"{sid} scope_summary 长度 {len(scope_summary)} 字超过上限 {MAX_SCOPE_SUMMARY_CHARS} 字（请浓缩为一句做什么+不做什么）"
            )
        dup = _find_intra_prompt_duplication(prompt)
        if dup:
            sample, cnt = dup
            errors.append(
                f"{sid} prompt 存在同篇内规则复读（片段 '{sample}' 重复 {cnt} 次）；同一规则请提炼到顶部只写一次"
            )
        tcs = s.get("test_cases") or []
        if tcs:
            try:
                validate_test_cases_conciseness(sid, tcs, stage="plan_apply")
            except ValueError as exc:
                errors.append(str(exc))

    for sid1, sid2, n_lines, n_chars in _find_cross_subtask_copy_paste(subtasks):
        errors.append(
            f"子任务 {sid1} 与 {sid2} 存在跨子任务复制粘贴（连续 {n_lines} 行 / {n_chars} 字完全相同）；"
            "公共背景请留给任务上下文或 refs/ 文件指针，严禁在各子任务重复粘贴"
        )

    if errors:
        raise ValueError("Plan 精简门禁拦截：" + " | ".join(errors[:6]))
    return warnings


def apply_plan(
    cfg: FleetConfig,
    db: FleetDB,
    task_id: str,
    plan_data: dict[str, Any],
    *,
    append: bool = False,
) -> list[dict[str, Any]]:
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    raw_subs = plan_data.get("subtasks")
    if not isinstance(raw_subs, list) or not raw_subs:
        raise ValueError("Plan JSON must contain a non-empty 'subtasks' array")

    all_existing = db.list_subtasks()
    existing_global_ids = {s["id"] for s in all_existing if s["task_id"] != task_id}
    existing_same_task = {
        s["id"]: s for s in all_existing if s["task_id"] == task_id and s.get("subtask_kind", "task") == "task"
    }
    has_done_same_task = any(s["status"] == "done" for s in existing_same_task.values())
    protect_existing = bool(append or has_done_same_task)

    # Pre-pass: allocate collision-free subtask IDs so extending a task never overwrites existing/done subtasks
    next_seq = db.next_subtask_seq(task_id)
    reserved_ids = set(existing_same_task.keys())
    id_remap: dict[str, str] = {}
    resolved_sids: list[str] = []
    for idx, item in enumerate(raw_subs, start=1):
        raw_sid = str(item.get("id") or f"s{next_seq if protect_existing else idx}")
        cand_sid = normalize_subtask_id(task_id, raw_sid)
        final_sid = cand_sid
        if protect_existing and (
            final_sid in reserved_ids and (append or (existing_same_task.get(final_sid) or {}).get("status") == "done")
        ):
            while f"{task_id}-s{next_seq}" in reserved_ids:
                next_seq += 1
            final_sid = f"{task_id}-s{next_seq}"
            next_seq += 1
            id_remap[cand_sid] = final_sid
            id_remap[raw_sid] = final_sid
        reserved_ids.add(final_sid)
        resolved_sids.append(final_sid)

    normalized: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_subs, start=1):
        sid = resolved_sids[idx - 1]
        repo_name = str(item.get("repo") or (task["repo"] if task["repo"] != "CROSS" else ""))
        if repo_name not in cfg.repos:
            raise ValueError(
                f"Subtask {sid} references unknown repo '{repo_name}'. Configured repos: {list(cfg.repos)}"
            )
        default_exec = (
            next((k for k, p in cfg.profiles.items() if p.tier == "exec"), None)
            or next(iter(cfg.profiles), "fast-exec")
        )
        profile_name = str(item.get("profile") or default_exec)
        if profile_name not in cfg.profiles:
            raise ValueError(
                f"Subtask {sid} references unknown profile '{profile_name}'. Configured profiles: {list(cfg.profiles)}"
            )
        if not _is_profile_routable(cfg, profile_name):
            active_profs = [k for k in cfg.profiles if _is_profile_routable(cfg, k)]
            raise ValueError(
                f"Subtask {sid} references disabled profile '{profile_name}' (max_concurrent=0). "
                f"Active profiles: {active_profs}"
            )
        deps: list[str] = []
        for raw_d in (item.get("depends_on") or []):
            ds = str(raw_d).strip()
            if ds in existing_global_ids:
                deps.append(ds)
            elif ds in id_remap:
                deps.append(id_remap[ds])
            else:
                norm_d = normalize_subtask_id(task_id, ds)
                deps.append(id_remap.get(norm_d, norm_d))
        write_scope = [str(x) for x in (item.get("write_scope") or [])]
        raw_modules = item.get("modules") or []
        modules = [str(m).strip() for m in raw_modules if str(m).strip()] if isinstance(raw_modules, list) else []
        scope_summary = str(item.get("scope_summary") or item.get("scope") or "").strip()
        test_cases = normalize_test_cases(item.get("test_cases") or [], default_source="planner")
        acceptance_tier = normalize_acceptance_tier(item.get("acceptance_tier"))
        raw_qa_mode = item.get("qa_mode")
        explicit_qa_mode = str(raw_qa_mode).strip().lower() if raw_qa_mode is not None else ""
        if explicit_qa_mode:
            if explicit_qa_mode not in VALID_QA_MODES:
                raise ValueError(
                    f"Subtask {sid} has invalid qa_mode '{raw_qa_mode}'. Expected one of {VALID_QA_MODES}"
                )
            qa_mode = explicit_qa_mode
            qa_status = "pending" if qa_mode == "pre_impl" else ""
        elif not cfg.auto_qa_design:
            qa_mode = "none"
            qa_status = ""
        elif _is_doc_only_write_scope(write_scope):
            qa_mode = "post_design"
            qa_status = ""
        else:
            qa_mode = "pre_impl"
            qa_status = "pending"
        normalized.append(
            {
                "id": sid,
                "title": str(item.get("title") or sid),
                "repo": repo_name,
                "base_branch": str(item.get("base_branch") or cfg.repos[repo_name].default_base),
                "write_scope": write_scope,
                "depends_on": deps,
                "profile": profile_name,
                "prompt": str(item.get("prompt") or item.get("title") or ""),
                "verify_cmd": str(item.get("verify_cmd") or ""),
                "modules": modules,
                "scope_summary": scope_summary,
                "test_cases": test_cases,
                "qa_mode": qa_mode,
                "qa_status": qa_status,
                "acceptance_tier": acceptance_tier,
            }
        )

    allowed_external = existing_global_ids | set(existing_same_task.keys())
    validate_dag(normalized, external_ids=allowed_external)
    for warn_msg in validate_plan_conciseness(normalized, task_id=task_id):
        db.add_event(
            "plan_conciseness_warn",
            warn_msg,
            task_id=task_id,
        )
    for sid1, sid2, repo_n, shared in detect_parallel_write_scope_overlaps(normalized):
        db.add_event(
            "plan_scope_overlap_warn",
            f"Parallel subtasks {sid1} and {sid2} in {repo_n} share write_scope {shared}; dispatch will serialize them.",
            task_id=task_id,
            subtask_id=sid1,
        )

    saved: list[dict[str, Any]] = []
    for s in normalized:
        saved.append(
            db.upsert_subtask(
                s["id"],
                task_id,
                s["title"],
                s["repo"],
                base_branch=s["base_branch"],
                write_scope=s["write_scope"],
                depends_on=s["depends_on"],
                profile=s["profile"],
                prompt=s["prompt"],
                verify_cmd=s["verify_cmd"],
                modules=s["modules"],
                scope_summary=s["scope_summary"],
                test_cases=s["test_cases"],
                qa_mode=s["qa_mode"],
                qa_status=s["qa_status"],
                acceptance_tier=s["acceptance_tier"],
            )
        )
    invalidate_repo_changes_cache(task_id)
    ev_kind = "plan_appended" if (append or existing_same_task) else "plan_applied"
    ev_msg = (
        f"Appended {len(saved)} extended subtask(s) ({', '.join(s['id'] for s in saved)})"
        if (append or existing_same_task)
        else f"Applied plan with {len(saved)} subtasks"
    )
    db.add_event(ev_kind, ev_msg, task_id=task_id)
    db.recompute_task_status(task_id, allow_leave_planning=True)
    new_core_ids = [
        s["id"]
        for s in saved
        if s.get("subtask_kind", "task") == "task" and s.get("status") not in ("done", "dismissed")
    ]
    if new_core_ids:
        _attach_followup_watchers(db, task_id, new_core_ids)
    return saved


def _is_pool_in_cooldown(
    pool_name: str,
    pool_states: dict[str, dict[str, Any]] | None,
) -> bool:
    if not pool_name or not pool_states:
        return False
    st = pool_states.get(pool_name)
    return bool(st and st.get("in_cooldown"))


def _is_quota_or_rate_limit_diag(diag: str) -> bool:
    return bool(diag) and any(label in diag for label in _COOLDOWN_ERROR_LABELS)


def _profile_name_for_model_label(cfg: FleetConfig, label_or_name: str) -> str:
    raw = str(label_or_name or "").strip()
    if not raw:
        return ""
    if raw in cfg.profiles:
        return raw
    for pname, prof in cfg.profiles.items():
        if prof.label == raw:
            return pname
    return ""


def _profile_name_from_agent_name(cfg: FleetConfig, agent_name: str) -> str:
    raw = str(agent_name or "").strip().lower()
    if not raw:
        return ""
    candidates: list[tuple[int, str]] = []
    for pname, prof in cfg.profiles.items():
        slug = sanitize_slug(prof.label, 10)
        if slug and raw.endswith(f"-{slug}"):
            candidates.append((len(slug), pname))
    if not candidates:
        return ""
    candidates.sort(key=lambda x: x[0], reverse=True)
    return candidates[0][1]


def _maybe_trigger_pool_cooldown(
    cfg: FleetConfig,
    db: FleetDB,
    pool_states_cache: dict[str, dict[str, Any]],
    profile_name: str,
    diag: str,
    *,
    task_id: str | None = None,
    subtask_id: str | None = None,
) -> bool:
    """Put the profile's auth_pool into cooldown on rate-limit/quota errors if not already cooling down."""
    if not _is_quota_or_rate_limit_diag(diag):
        return False
    prof = cfg.profiles.get(profile_name)
    if not prof or not prof.auth_pool:
        return False
    pool_name = prof.auth_pool
    if _is_pool_in_cooldown(pool_name, pool_states_cache):
        return False
    pool_cfg = cfg.auth_pools.get(pool_name)
    cooldown_sec = pool_cfg.cooldown_sec if pool_cfg else 900
    state = db.record_pool_cooldown(pool_name, reason=diag, cooldown_sec=cooldown_sec)
    pool_states_cache[pool_name] = state
    db.add_event(
        "auth_pool_cooldown",
        f"Auth pool '{pool_name}' entered cooldown for {cooldown_sec}s (triggered by {profile_name}): {diag}",
        task_id=task_id,
        subtask_id=subtask_id,
    )
    return True


def _profile_available(
    cfg: FleetConfig,
    name: str,
    profile_counts: dict[str, int],
    pool_counts: dict[str, int],
    pool_states: dict[str, dict[str, Any]] | None = None,
) -> bool:
    """Return True if profile exists, is under profile cap, and its auth_pool is healthy and under cap."""
    prof = cfg.profiles.get(name)
    if not prof:
        return False
    if profile_counts.get(name, 0) >= prof.max_concurrent:
        return False
    if prof.auth_pool:
        if _is_pool_in_cooldown(prof.auth_pool, pool_states):
            return False
        pool_cfg = cfg.auth_pools.get(prof.auth_pool)
        if pool_cfg and pool_counts.get(prof.auth_pool, 0) >= pool_cfg.max_concurrent:
            return False
    return True


def _resolve_profile_slot(
    cfg: FleetConfig,
    preferred_profile: str,
    profile_counts: dict[str, int],
    global_cap: int,
    *,
    pool_counts: dict[str, int] | None = None,
    pool_states: dict[str, dict[str, Any]] | None = None,
    profile_usage: dict[str, dict[str, Any]] | None = None,
) -> str | None:
    """Resolve an available profile via balance group -> fallback_profiles -> spillover_from."""
    pref = cfg.profiles.get(preferred_profile)
    if not pref:
        return preferred_profile if profile_counts.get(preferred_profile, 0) < global_cap else None

    p_counts = pool_counts if pool_counts is not None else {}
    usage = profile_usage or {}

    # Step 1: Same-capability balance group [preferred, *balance_with]
    group = list(dict.fromkeys([preferred_profile, *pref.balance_with]))
    available_group = [
        name
        for name in group
        if _profile_available(cfg, name, profile_counts, p_counts, pool_states)
    ]
    if available_group:
        strategy = (pref.balance_strategy or "account_first").strip().lower()
        if strategy == "least_loaded":
            def _least_loaded_key(name: str) -> tuple[float, float, float, int]:
                prof = cfg.profiles[name]
                prof_cap = max(1, prof.max_concurrent)
                active_prof = profile_counts.get(name, 0)
                if prof.auth_pool:
                    pool_cfg = cfg.auth_pools.get(prof.auth_pool)
                    pool_cap = max(1, pool_cfg.max_concurrent) if pool_cfg else prof_cap
                    active_pool = p_counts.get(prof.auth_pool, 0)
                else:
                    pool_cap = prof_cap
                    active_pool = active_prof
                dispatches = int((usage.get(name) or {}).get("dispatch_count", 0))
                weight = max(1, prof.weight)
                return (
                    active_pool / pool_cap,
                    active_prof / prof_cap,
                    dispatches / weight,
                    0 if name == preferred_profile else 1,
                )

            return min(available_group, key=_least_loaded_key)
        if strategy == "round_robin":
            def _round_robin_key(name: str) -> tuple[float, int, int]:
                prof = cfg.profiles[name]
                dispatches = int((usage.get(name) or {}).get("dispatch_count", 0))
                weight = max(1, prof.weight)
                return (
                    dispatches / weight,
                    profile_counts.get(name, 0),
                    0 if name == preferred_profile else 1,
                )

            return min(available_group, key=_round_robin_key)
        # Default / account_first: prefer primary first, then balance_with in order
        return available_group[0]

    # Step 2: Ordered fallback_profiles when entire balance group is full or cooling down
    for fb in pref.fallback_profiles:
        if fb in group:
            continue
        if _profile_available(cfg, fb, profile_counts, p_counts, pool_states):
            return fb

    # Step 3: Work-conserving spillover to higher-tier idle profiles
    for name, prof in cfg.profiles.items():
        if preferred_profile in prof.spillover_from:
            if _profile_available(cfg, name, profile_counts, p_counts, pool_states):
                return name
    return None


def _is_hard_planning_task(task: dict[str, Any]) -> bool:
    repo = str(task.get("repo") or "").strip().upper()
    if repo == "CROSS":
        return True
    if task.get("attachments"):
        return True
    title = str(task.get("title") or "")
    desc = str(task.get("description") or "")
    if len(desc) >= 220:
        return True
    combined = f"{title}\n{desc}".lower()
    if any(kw in combined for kw in _HARD_PLANNER_KEYWORDS):
        return True
    if _HARD_PLANNER_WORD_RE.search(combined):
        return True
    return False


def choose_planner_profile(
    cfg: FleetConfig,
    task: dict[str, Any],
    *,
    explicit_profile: str = "",
    db: FleetDB | None = None,
) -> str:
    """Choose a difficulty-aware, usage-balanced, cooldown-safe Planner profile for a task."""
    exp = str(explicit_profile or "").strip()
    if exp and exp in cfg.profiles:
        preferred = exp
    elif _is_hard_planning_task(task):
        preferred = cfg.planner_profile
    else:
        preferred = (
            cfg.simple_planner_profile
            if cfg.simple_planner_profile in cfg.profiles
            else cfg.planner_profile
        )

    if preferred not in cfg.profiles:
        preferred = (
            cfg.planner_profile
            if cfg.planner_profile in cfg.profiles
            else cfg.coordinator_profile
        )

    profile_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    pool_states: dict[str, dict[str, Any]] | None = None
    profile_usage: dict[str, dict[str, Any]] | None = None
    if db is not None:
        pool_states = db.get_pool_states()
        profile_usage = db.get_profile_usage()
        active_statuses = {"running", "blocked", "verifying"}
        for s in db.list_subtasks():
            if s["status"] in active_statuses:
                p = s.get("assigned_profile") or s["profile"]
                profile_counts[p] = profile_counts.get(p, 0) + 1
                p_cfg = cfg.profiles.get(p)
                if p_cfg and p_cfg.auth_pool:
                    pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    resolved = _resolve_profile_slot(
        cfg,
        preferred,
        profile_counts,
        cfg.max_active_agents,
        pool_counts=pool_counts,
        pool_states=pool_states,
        profile_usage=profile_usage,
    )
    if resolved and resolved in cfg.profiles:
        return resolved
    return preferred


def _is_doc_only_scope_entry(entry: str) -> bool:
    norm = normalize_scope_entry(entry)
    if not norm or norm in ("*", "."):
        return False
    lower = norm.lower()
    if lower == "docs" or lower.startswith("docs/"):
        return True
    if lower == "local" or lower.startswith("local/"):
        return True
    if lower.endswith(".md"):
        return True
    basename = lower.rsplit("/", 1)[-1]
    if basename.startswith("readme"):
        return True
    return False


def _is_doc_only_write_scope(write_scope: list[str] | None) -> bool:
    entries = [normalize_scope_entry(str(x)) for x in (write_scope or []) if str(x).strip()]
    if not entries:
        return False
    return all(_is_doc_only_scope_entry(e) for e in entries)


def _subtask_needs_pool_slot(repo: RepoConfig, sub: dict[str, Any]) -> bool:
    """Return True if a subtask should lease a persistent worktree pool slot instead of an ephemeral worktree."""
    if repo.pool_size <= 0:
        return False
    if sub.get("subtask_kind", "task") != "task":
        return False
    if _is_doc_only_write_scope(sub.get("write_scope") or []):
        return False
    return True


def _is_rust_repo(repo: RepoConfig) -> bool:
    return (repo.path / "Cargo.toml").exists() or ("CARGO_TARGET_DIR" in repo.env)


def _compute_cargo_build_jobs(active_rust_builds: int) -> int:
    return max(2, min(10, 10 // max(1, int(active_rust_builds))))


def _ensure_configured_pool_slots(cfg: FleetConfig, db: FleetDB) -> list[dict[str, Any]]:
    for repo_name, repo_cfg in cfg.repos.items():
        if repo_cfg.pool_size > 0:
            entries = compute_pool_slot_paths(cfg.pool_root, repo_name, repo_cfg.pool_size)
            db.ensure_pool_slots(repo_name, entries)
    return db.list_pool_slots()


def _is_slot_path_for_db(
    cfg: FleetConfig,
    db: FleetDB,
    wt_path: str | Path | None,
) -> tuple[bool, dict[str, Any] | None]:
    if not wt_path:
        return False, None
    slot = db.get_pool_slot_by_path(wt_path)
    if slot is not None:
        return True, slot
    if is_pool_slot_path(wt_path, cfg.pool_root):
        return True, None
    return False, None


def reclaim_worktree(
    cfg: FleetConfig,
    db: FleetDB,
    repo_name: str,
    wt_path: str | Path,
    *,
    force: bool = True,
    last_branch: str = "",
) -> dict[str, Any]:
    """Safely reclaim a subtask worktree: reset & release pool slots, remove ephemeral worktrees.

    Hard invariant: pool slot paths MUST NEVER be passed to `remove_worktree` or `shutil.rmtree`.
    """
    p = Path(wt_path).expanduser()
    is_slot, slot_row = _is_slot_path_for_db(cfg, db, p)
    repo_cfg = cfg.repos.get(repo_name)
    if repo_cfg is None and slot_row is not None:
        repo_cfg = cfg.repos.get(slot_row["repo"])

    if is_slot:
        slot_key: str | Path = slot_row["slot_id"] if slot_row is not None else p
        release_info: dict[str, Any] | None = None
        if p.exists() and repo_cfg is not None:
            try:
                release_info = release_pool_slot(
                    repo_cfg,
                    p,
                    min_free_disk_gb=cfg.guard.min_free_disk_gb,
                )
            except Exception:
                db.mark_slot_broken(slot_key)
                raise
        released_row = db.release_slot(slot_key, last_branch=last_branch)
        return {
            "mode": "pool_released",
            "slot_id": (released_row or slot_row or {}).get("slot_id"),
            "worktree_path": str(p),
            "release": release_info,
        }

    if repo_cfg is not None:
        remove_worktree(
            repo_cfg.path,
            p,
            force=force,
            seed_symlinks=repo_cfg.seed_symlinks,
        )
    return {
        "mode": "removed",
        "slot_id": None,
        "worktree_path": str(p),
        "release": None,
    }


def _rename_same_volume(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.rename(src, dst)
    except OSError as exc:
        if exc.errno == errno.EXDEV:
            shutil.move(str(src), str(dst))
        else:
            raise


def _preserve_pool_slot_large_artifacts(
    *,
    wt_path: Path,
    archive_dir: Path,
    task_id: str,
    subtask_id: str,
    declared_artifacts: list[str],
) -> tuple[list[str], Path]:
    """Move >200MB untracked deliverables out of a pool slot via same-volume os.rename before slot release."""
    dest_root = archive_dir / task_id / subtask_id / "preserved_local"
    moved: list[str] = []

    local_dir = wt_path / "local"
    if local_dir.exists() and not local_dir.is_symlink():
        if not dest_root.exists():
            _rename_same_volume(local_dir, dest_root)
        else:
            for child in list(local_dir.iterdir()):
                child_dst = dest_root / child.name
                if child_dst.exists() or child_dst.is_symlink():
                    if child_dst.is_dir() and not child_dst.is_symlink():
                        shutil.rmtree(child_dst, ignore_errors=True)
                    else:
                        child_dst.unlink(missing_ok=True)
                _rename_same_volume(child, child_dst)
            try:
                local_dir.rmdir()
            except OSError:
                pass
        moved.append("local")

    wt_resolved = wt_path.resolve()
    for raw in declared_artifacts:
        art = str(raw).strip()
        if not art or Path(art).is_absolute():
            continue
        rel = normalize_scope_entry(art.lstrip("/"))
        if not rel or ".." in Path(rel).parts:
            continue
        first_seg = Path(rel).parts[0]
        if first_seg in _SKIP_ARCHIVE_DIRS or first_seg == "local":
            continue
        target = wt_path / rel
        if not target.exists() or target.is_symlink():
            continue
        try:
            target_resolved = target.resolve()
            if target_resolved == wt_resolved or not target_resolved.is_relative_to(wt_resolved):
                continue
        except OSError:
            continue
        if target.is_file() and _is_tracked_in_git(wt_path, rel):
            continue
        dst_item = dest_root / rel
        if dst_item.exists() or dst_item.is_symlink():
            if dst_item.is_dir() and not dst_item.is_symlink():
                shutil.rmtree(dst_item, ignore_errors=True)
            else:
                dst_item.unlink(missing_ok=True)
        _rename_same_volume(target, dst_item)
        moved.append(rel)

    return moved, dest_root


def select_dispatchable_subtasks(
    cfg: FleetConfig,
    all_subtasks: list[dict[str, Any]],
    *,
    task_id: str | None = None,
    max_workers: int | None = None,
    pool_states: dict[str, dict[str, Any]] | None = None,
    profile_usage: dict[str, dict[str, Any]] | None = None,
    paused_task_ids: set[str] | None = None,
    task_priorities: dict[str, tuple[int, str]] | None = None,
    worktree_slots: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Pure work-conserving DAG + concurrency + usage-balancer + cooldown + spillover + write-scope + pool scheduler.

    Scans across ALL tasks (unless filtered by task_id) to maximize active utilization
    without violating dependencies, write-scope isolation, cooldowns, concurrency caps, or worktree pool capacity.
    Each selected subtask dict gets an `_effective_profile` key and optional `_pool_mode` key.
    """
    by_id = {s["id"]: s for s in all_subtasks}
    active_statuses = {"running", "blocked", "verifying"}
    active = [s for s in all_subtasks if s["status"] in active_statuses]

    global_cap = max_workers if max_workers is not None else cfg.max_active_agents
    profile_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    for s in active:
        p = s.get("assigned_profile") or s["profile"]
        profile_counts[p] = profile_counts.get(p, 0) + 1
        p_cfg = cfg.profiles.get(p)
        if p_cfg and p_cfg.auth_pool:
            pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    local_profile_usage: dict[str, dict[str, Any]] = {
        k: dict(v) for k, v in (profile_usage or {}).items()
    }

    running_scopes_by_task_repo: dict[tuple[str, str], list[tuple[str, list[str]]]] = {}
    for s in active:
        # Derived follow-up chats & read-only QA/test-review tabs must not lock whole repos.
        # Write-scope isolation is scoped per (task_id, repo): subtasks inside the SAME task
        # share one integration branch and serialize overlapping writes, while DIFFERENT tasks
        # run in isolated git worktrees & integration branches and execute in parallel.
        if s.get("subtask_kind", "task") != "task":
            continue
        running_scopes_by_task_repo.setdefault((s["task_id"], s["repo"]), []).append((s["id"], s["write_scope"]))

    # Per-repo worktree pool slot accounting
    idle_by_repo: dict[str, int] = {}
    leased_by_repo: dict[str, int] = {}
    pinned_by_repo: dict[str, int] = {}
    pinned_by_subtask: dict[str, dict[str, Any]] = {}
    if worktree_slots is not None:
        for slot in worktree_slots:
            rname = str(slot.get("repo") or "")
            st = str(slot.get("state") or "")
            if st == "idle":
                idle_by_repo[rname] = idle_by_repo.get(rname, 0) + 1
            elif st == "leased":
                leased_by_repo[rname] = leased_by_repo.get(rname, 0) + 1
            elif st == "paused_pinned":
                pinned_by_repo[rname] = pinned_by_repo.get(rname, 0) + 1
                sid = slot.get("subtask_id")
                if sid:
                    pinned_by_subtask[str(sid)] = slot
    else:
        for rname, repo_cfg in cfg.repos.items():
            if repo_cfg.pool_size > 0:
                active_pool_users = sum(
                    1
                    for s in active
                    if s["repo"] == rname and _subtask_needs_pool_slot(repo_cfg, s)
                )
                leased_by_repo[rname] = active_pool_users
                idle_by_repo[rname] = max(0, repo_cfg.pool_size - active_pool_users)

    selected: list[dict[str, Any]] = []
    held: list[tuple[str, str]] = []

    candidates = [
        s
        for s in all_subtasks
        if s["status"] in ("pending", "ready")
        and s.get("subtask_kind", "task") == "task"
        and (task_id is None or s["task_id"] == task_id)
    ]

    # Priority-aware ordering: P0 (0) -> P1 (1) -> P2 (2) -> P3 (3), then older task first (FIFO)
    if task_priorities:
        candidates.sort(
            key=lambda s: (
                task_priorities.get(s["task_id"], (2, ""))[0],
                task_priorities.get(s["task_id"], (2, ""))[1],
                s["id"],
            )
        )

    paused_ids = paused_task_ids or set()
    for cand in candidates:
        if cand["task_id"] in paused_ids:
            held.append((cand["id"], "task paused"))
            continue

        unmet = [d for d in cand["depends_on"] if (by_id.get(d) or {}).get("status") != "done"]
        if unmet:
            held.append((cand["id"], f"waiting deps: {', '.join(unmet)}"))
            continue

        # Pre-implementation QA test design gate (legacy qa_status in ("", "ready", "verified", "skipped") never blocks)
        if cand.get("subtask_kind", "task") == "task":
            qa_st = str(cand.get("qa_status") or "").strip()
            if qa_st == "pending":
                held.append((cand["id"], "waiting QA test design (pending)"))
                continue
            if qa_st == "designing":
                qa_sid = str(cand.get("qa_agent_subtask_id") or "").strip() or "running"
                held.append((cand["id"], f"waiting QA test design ({qa_sid})"))
                continue
            if qa_st == "blocked":
                held.append((cand["id"], "waiting QA resolution (qa blocked)"))
                continue
            if qa_st == "failed":
                held.append((cand["id"], "waiting QA resolution (qa failed)"))
                continue

        if len(active) + len(selected) >= global_cap:
            held.append((cand["id"], f"global cap reached ({global_cap})"))
            continue

        eff_profile = _resolve_profile_slot(
            cfg,
            cand["profile"],
            profile_counts,
            global_cap,
            pool_counts=pool_counts,
            pool_states=pool_states,
            profile_usage=local_profile_usage,
        )
        if not eff_profile:
            prof = cfg.profiles.get(cand["profile"])
            if prof and prof.auth_pool and _is_pool_in_cooldown(prof.auth_pool, pool_states):
                held.append(
                    (
                        cand["id"],
                        f"auth_pool '{prof.auth_pool}' in cooldown (no available fallback for '{cand['profile']}')",
                    )
                )
            elif (
                prof
                and prof.auth_pool
                and prof.auth_pool in cfg.auth_pools
                and pool_counts.get(prof.auth_pool, 0) >= cfg.auth_pools[prof.auth_pool].max_concurrent
            ):
                pool_cap = cfg.auth_pools[prof.auth_pool].max_concurrent
                held.append((cand["id"], f"auth_pool '{prof.auth_pool}' cap reached ({pool_cap})"))
            else:
                prof_cap = prof.max_concurrent if prof else global_cap
                held.append((cand["id"], f"profile '{cand['profile']}' cap reached ({prof_cap})"))
            continue

        conflict_with = None
        for other_id, other_scope in running_scopes_by_task_repo.get((cand["task_id"], cand["repo"]), []):
            if scopes_overlap(cand["write_scope"], other_scope):
                conflict_with = other_id
                break
        if conflict_with:
            held.append((cand["id"], f"write_scope overlaps active {conflict_with}"))
            continue

        pool_mode: str | None = None
        repo_cfg = cfg.repos.get(cand["repo"])
        if repo_cfg is not None and _subtask_needs_pool_slot(repo_cfg, cand):
            rname = repo_cfg.name
            pinned_slot = pinned_by_subtask.get(cand["id"])
            if pinned_slot is not None and pinned_slot.get("repo") == rname:
                pool_mode = "resume_pinned"
            else:
                idle_n = idle_by_repo.get(rname, 0)
                leased_n = leased_by_repo.get(rname, 0)
                pinned_n = pinned_by_repo.get(rname, 0)
                if idle_n > 0:
                    pool_mode = "pool"
                elif pinned_n >= repo_cfg.pool_size or (leased_n == 0 and pinned_n > 0):
                    # All pool slots pinned by paused tasks -> downgrade to L2 ephemeral_cow to prevent deadlock
                    pool_mode = "ephemeral_cow"
                elif repo_cfg.pool_overflow == "ephemeral_cow":
                    pool_mode = "ephemeral_cow"
                else:
                    suffix = f", {pinned_n} paused_pinned" if pinned_n else ""
                    held.append(
                        (
                            cand["id"],
                            f"waiting repo pool slot ({leased_n}/{repo_cfg.pool_size} leased{suffix})",
                        )
                    )
                    continue

        picked = {**cand, "_effective_profile": eff_profile}
        if pool_mode is not None:
            picked["_pool_mode"] = pool_mode
            rname = cand["repo"]
            if pool_mode == "pool":
                idle_by_repo[rname] = max(0, idle_by_repo.get(rname, 0) - 1)
                leased_by_repo[rname] = leased_by_repo.get(rname, 0) + 1
            elif pool_mode == "resume_pinned":
                pinned_by_repo[rname] = max(0, pinned_by_repo.get(rname, 0) - 1)
                leased_by_repo[rname] = leased_by_repo.get(rname, 0) + 1
                pinned_by_subtask.pop(cand["id"], None)

        selected.append(picked)
        profile_counts[eff_profile] = profile_counts.get(eff_profile, 0) + 1
        eff_prof_cfg = cfg.profiles.get(eff_profile)
        if eff_prof_cfg and eff_prof_cfg.auth_pool:
            pool_counts[eff_prof_cfg.auth_pool] = pool_counts.get(eff_prof_cfg.auth_pool, 0) + 1
        usage_entry = local_profile_usage.setdefault(
            eff_profile,
            {
                "profile": eff_profile,
                "auth_pool": eff_prof_cfg.auth_pool if eff_prof_cfg else "",
                "dispatch_count": 0,
            },
        )
        usage_entry["dispatch_count"] = int(usage_entry.get("dispatch_count", 0)) + 1
        running_scopes_by_task_repo.setdefault((cand["task_id"], cand["repo"]), []).append((cand["id"], cand["write_scope"]))

    return selected, held


def sync_with_herdr(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    include_repo_changes: bool = True,
) -> FleetView:
    """Reconcile live Herdr agent snapshot with SQLite task/subtask state."""
    snap: dict[str, Any] = {}
    connected = False
    try:
        snap = herdr.snapshot()
        connected = bool(snap)
    except Exception:
        connected = False

    live_agents = snap.get("agents") or []
    live_panes = {p["pane_id"]: p for p in (snap.get("panes") or []) if p.get("pane_id")}
    live_workspaces = {w["workspace_id"]: w for w in (snap.get("workspaces") or []) if w.get("workspace_id")}

    agent_by_pane: dict[str, dict[str, Any]] = {}
    agent_by_name: dict[str, dict[str, Any]] = {}
    for a in live_agents:
        if a.get("pane_id"):
            agent_by_pane[a["pane_id"]] = a
        if a.get("name"):
            agent_by_name[a["name"]] = a

    all_subtasks = db.list_subtasks()
    all_tasks = db.list_tasks(include_done=True)
    subtask_by_pane: dict[str, dict[str, Any]] = {}
    subtask_by_name: dict[str, dict[str, Any]] = {}
    planner_by_pane: dict[str, dict[str, Any]] = {}
    planner_by_name: dict[str, dict[str, Any]] = {}
    for t in all_tasks:
        if t.get("planner_pane_id"):
            planner_by_pane[t["planner_pane_id"]] = t
        if t.get("planner_agent_name"):
            planner_by_name[t["planner_agent_name"]] = t

    stalled_reasons: dict[str, str] = {}
    blocked_reasons: dict[str, str] = {}
    bg_active_panes: dict[str, str] = {}
    pane_text_cache: dict[str, str] = {}
    pool_states_cache: dict[str, dict[str, Any]] = db.get_pool_states()

    def _get_pane_text(pid: str) -> str:
        if not pid:
            return ""
        if pid not in pane_text_cache:
            pane_text_cache[pid] = _read_pane_text(herdr, pid, lines=30)
        return pane_text_cache[pid]

    if connected:
        for s in all_subtasks:
            live = None
            if s.get("pane_id") and s["pane_id"] in agent_by_pane:
                live = agent_by_pane[s["pane_id"]]
            elif s.get("agent_name") and s["agent_name"] in agent_by_name:
                live = agent_by_name[s["agent_name"]]

            waiting_deps = bool(s.get("waiting_on"))
            is_followup_sub = s.get("subtask_kind") == "followup"
            sub_eff_profile = s.get("assigned_profile") or s["profile"]

            if live:
                h_status = str(live.get("agent_status") or "unknown")
                live_pane_id = str(live.get("pane_id") or s.get("pane_id") or "")
                updates: dict[str, Any] = {}
                if h_status != s.get("herdr_status"):
                    updates["herdr_status"] = h_status
                if live.get("pane_id") != s.get("pane_id"):
                    updates["pane_id"] = live.get("pane_id")
                if live.get("workspace_id") != s.get("workspace_id"):
                    updates["workspace_id"] = live.get("workspace_id")

                if s["status"] == "running" and h_status == "blocked":
                    diag = detect_pane_error(_get_pane_text(live_pane_id))
                    if diag:
                        _maybe_trigger_pool_cooldown(
                            cfg,
                            db,
                            pool_states_cache,
                            sub_eff_profile,
                            diag,
                            task_id=s["task_id"],
                            subtask_id=s["id"],
                        )
                    reason = diag or "等待审批或交互输入"
                    blocked_reasons[s["id"]] = reason
                    updates["status"] = "blocked"
                    if not s.get("summary") or str(s.get("summary")).startswith(STALLED_SUMMARY_PREFIX):
                        updates["summary"] = f"{STALLED_SUMMARY_PREFIX}{reason}"
                    db.add_event(
                        "agent_blocked",
                        f"{s['id']} 阻塞：{reason}",
                        task_id=s["task_id"],
                        subtask_id=s["id"],
                    )
                elif s["status"] == "blocked" and h_status == "blocked" and not waiting_deps:
                    diag = detect_pane_error(_get_pane_text(live_pane_id))
                    if diag:
                        blocked_reasons[s["id"]] = diag
                        _maybe_trigger_pool_cooldown(
                            cfg,
                            db,
                            pool_states_cache,
                            sub_eff_profile,
                            diag,
                            task_id=s["task_id"],
                            subtask_id=s["id"],
                        )
                elif s["status"] in ("running", "blocked") and not waiting_deps and h_status in ("idle", "done"):
                    pane_txt = _get_pane_text(live_pane_id)
                    bg_label = detect_pane_background_activity(pane_txt)
                    if bg_label:
                        # agy/codex has active background task(s) or subagent(s): NOT stalled!
                        bg_active_panes[live_pane_id] = bg_label
                        if s["status"] == "blocked" and str(s.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
                            updates["status"] = "running"
                            updates["summary"] = ""
                    else:
                        # Detect silent interruption (e.g. 429 rate limit / hook popup / forgot to report)
                        # Interactive follow-up agents naturally go idle waiting for the user's next turn,
                        # so only flag them when an explicit error diagnostic is present.
                        diag = detect_pane_error(pane_txt)
                        if diag:
                            _maybe_trigger_pool_cooldown(
                                cfg,
                                db,
                                pool_states_cache,
                                sub_eff_profile,
                                diag,
                                task_id=s["task_id"],
                                subtask_id=s["id"],
                            )
                        elapsed = _seconds_since_iso(s.get("started_at"))
                        raw_summary = str(s.get("summary") or "").strip()
                        has_explicit_block_summary = (
                            s["status"] == "blocked"
                            and bool(raw_summary)
                            and not raw_summary.startswith(STALLED_SUMMARY_PREFIX)
                        )
                        is_stalled = bool(diag) or (
                            not is_followup_sub
                            and not has_explicit_block_summary
                            and elapsed is not None
                            and elapsed >= STALL_GRACE_SECONDS
                        )
                        if is_stalled:
                            reason = diag or "Agent 已进入空闲但尚未上报结果（疑似中断或未执行 herdr-fleet report）"
                            stalled_reasons[s["id"]] = reason
                            if s["status"] == "running":
                                updates["status"] = "blocked"
                                if not raw_summary or raw_summary.startswith(STALLED_SUMMARY_PREFIX):
                                    updates["summary"] = f"{STALLED_SUMMARY_PREFIX}{reason}"
                                db.add_event(
                                    "agent_stalled",
                                    f"{s['id']} 异常中断：{reason}",
                                    task_id=s["task_id"],
                                    subtask_id=s["id"],
                                )
                        elif is_followup_sub and s["status"] == "blocked" and raw_summary.startswith(STALLED_SUMMARY_PREFIX):
                            updates["status"] = "running"
                            updates["summary"] = ""
                elif s["status"] == "blocked" and h_status == "working" and not waiting_deps:
                    raw_summary = str(s.get("summary") or "").strip()
                    explicit_block = bool(raw_summary) and not raw_summary.startswith(STALLED_SUMMARY_PREFIX)
                    since_update = _seconds_since_iso(s.get("updated_at"))
                    # When a worker explicitly reports `blocked`, its terminal may stay `working`
                    # for a few seconds while printing its final response. Do not flip it back to
                    # `running` immediately during that grace window.
                    if not (explicit_block and since_update is not None and since_update < 30.0):
                        updates["status"] = "running"
                        if raw_summary.startswith(STALLED_SUMMARY_PREFIX):
                            updates["summary"] = ""
                        db.add_event(
                            "agent_resumed",
                            f"{s['id']} 已恢复执行",
                            task_id=s["task_id"],
                            subtask_id=s["id"],
                        )

                if updates:
                    db.update_subtask(s["id"], **updates)
                    s.update(updates)
            elif (
                s["status"] in ("running", "blocked")
                and (is_followup_sub or not waiting_deps)
                and s.get("pane_id")
                and s["pane_id"] not in live_panes
            ):
                if is_followup_sub:
                    # User closed the interactive follow-up tab directly in Herdr -> cleanly conclude it
                    db.update_subtask(
                        s["id"],
                        status="done",
                        herdr_status="exited",
                        pane_id=None,
                        tab_id=None,
                        finished_at=utc_now(),
                        waiting_on=[],
                        watch_notified={},
                    )
                    s["status"] = "done"
                    s["herdr_status"] = "exited"
                    s["pane_id"] = None
                    s["tab_id"] = None
                    s["waiting_on"] = []
                    db.add_event(
                        "followup_closed",
                        f"衍生对话 {s['id']} 终端已关闭，自动标记完成（可点击清理已完成回收 worktree）",
                        task_id=s["task_id"],
                        subtask_id=s["id"],
                    )
                else:
                    # Pane closed before explicit report
                    reason = "终端面板已退出但未上报结果"
                    stalled_reasons[s["id"]] = reason
                    updates = {}
                    if s.get("herdr_status") != "exited":
                        updates["herdr_status"] = "exited"
                    if s["status"] == "running":
                        updates["status"] = "blocked"
                        if not s.get("summary") or str(s.get("summary")).startswith(STALLED_SUMMARY_PREFIX):
                            updates["summary"] = f"{STALLED_SUMMARY_PREFIX}{reason}"
                        db.add_event(
                            "agent_stalled",
                            f"{s['id']} {reason}",
                            task_id=s["task_id"],
                            subtask_id=s["id"],
                        )
                    if updates:
                        db.update_subtask(s["id"], **updates)
                        s.update(updates)

            if s.get("pane_id"):
                subtask_by_pane[s["pane_id"]] = s
            if s.get("agent_name"):
                subtask_by_name[s["agent_name"]] = s

        _notify_followup_watchers(cfg, db, herdr)
        all_subtasks = db.list_subtasks()

    # Build unified view
    view = FleetView(
        max_active_agents=cfg.max_active_agents,
        herdr_connected=connected,
        host_resources=probe_host_resources(cfg.guard),
    )

    # Aggregate live Herdr agents: only task-related agents (workers, tagged task panes, coordinator)
    # count toward fleet metrics and default lists; unrelated Herdr sessions go into unmanaged_agents.
    for a in live_agents:
        pane_id = str(a.get("pane_id") or "")
        name = str(a.get("name") or "")
        status = str(a.get("agent_status") or "unknown")
        sub = subtask_by_pane.get(pane_id) or (subtask_by_name.get(name) if name else None)
        plan_task = planner_by_pane.get(pane_id) or (planner_by_name.get(name) if name else None)
        tokens = a.get("tokens") or {}

        if sub:
            eff_prof_name = sub.get("assigned_profile") or sub["profile"]
            prof = cfg.profiles.get(eff_prof_name)
            model_label = prof.label if prof else eff_prof_name
            task_id = sub["task_id"]
            subtask_id = sub["id"]
            branch = sub.get("branch") or ""
            started_at = sub.get("started_at") or ""
            s_kind = sub.get("subtask_kind") or "task"
            if s_kind == "followup":
                role = "followup"
            elif s_kind == "merge_push":
                role = "merge_push"
            elif s_kind == "test_review":
                role = "test_review"
            elif s_kind == "qa_design":
                role = "qa"
            else:
                role = "worker"
        elif plan_task:
            tok_profile = str(tokens.get("profile") or "")
            tok_model = str(tokens.get("model") or "")
            eff_prof_name = (
                tok_profile
                if tok_profile in cfg.profiles
                else _profile_name_for_model_label(cfg, tok_model)
            )
            if not eff_prof_name and name:
                eff_prof_name = _profile_name_from_agent_name(cfg, name)
            if not eff_prof_name:
                eff_prof_name = cfg.planner_profile
            prof = cfg.profiles.get(eff_prof_name)
            if tok_model:
                matched_tok = cfg.profiles.get(tok_model)
                model_label = matched_tok.label if matched_tok else tok_model
            else:
                model_label = prof.label if prof else eff_prof_name
            task_id = plan_task["id"]
            subtask_id = f"{plan_task['id']}-plan"
            branch = ""
            started_at = plan_task.get("created_at") or ""
            role = "planner"
        else:
            tok_profile = str(tokens.get("profile") or "")
            tok_model = str(tokens.get("model") or "")
            model_label = str(tok_model or a.get("agent") or "unknown")
            task_id = str(tokens.get("task") or "")
            subtask_id = str(tokens.get("subtask") or "")
            branch = ""
            started_at = ""
            if name == cfg.coordinator_agent_name or task_id == "COORD":
                role = "coordinator"
            elif subtask_id == "plan" and task_id:
                role = "planner"
            elif str(tokens.get("role") or "").strip().lower() == "qa":
                role = "qa"
            elif task_id:
                role = "worker"
            else:
                role = "unmanaged"
            eff_prof_name = (
                tok_profile
                if tok_profile in cfg.profiles
                else _profile_name_for_model_label(cfg, tok_model)
            )
            if not eff_prof_name and role == "coordinator":
                eff_prof_name = cfg.coordinator_profile
            elif not eff_prof_name and role == "planner":
                eff_prof_name = _profile_name_from_agent_name(cfg, name) or cfg.planner_profile
            prof = cfg.profiles.get(eff_prof_name) if eff_prof_name else None

        auth_pool_name = prof.auth_pool if prof else ""

        is_bg_active = pane_id in bg_active_panes
        is_stalled = False if is_bg_active else bool(sub and sub["id"] in stalled_reasons)
        is_planner_need_input = False
        alert_reason = ""
        if sub and not is_bg_active:
            alert_reason = stalled_reasons.get(sub["id"]) or blocked_reasons.get(sub["id"]) or ""
            if not alert_reason and sub["status"] == "blocked" and str(sub.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
                alert_reason = str(sub["summary"])[len(STALLED_SUMMARY_PREFIX):]
        elif plan_task and plan_task.get("status") == "planning" and status in ("idle", "done", "blocked"):
            pane_txt = _get_pane_text(pane_id)
            bg_label = detect_pane_background_activity(pane_txt)
            if bg_label:
                is_bg_active = True
                bg_active_panes[pane_id] = bg_label
            elif status in ("idle", "done", "blocked"):
                diag = detect_pane_error(pane_txt)
                if diag:
                    _maybe_trigger_pool_cooldown(
                        cfg,
                        db,
                        pool_states_cache,
                        eff_prof_name,
                        diag,
                        task_id=plan_task["id"],
                        subtask_id=f"{plan_task['id']}-plan",
                    )
                if diag or status == "blocked":
                    is_stalled = status in ("idle", "done")
                    alert_reason = diag or "Planner 处于阻塞/等待状态"
                else:
                    # Only mark `need_input` when the Planner explicitly asked the user
                    # for clarification/confirmation (never when it's merely waiting on its own
                    # background subagents or printing a normal status statement).
                    snippet = _detect_planner_need_input(pane_txt)
                    if snippet:
                        is_planner_need_input = True
                        alert_reason = f"Planner 等待你回复确认：{snippet}"

        is_waiting_sub = bool(sub and sub["status"] == "blocked" and (sub.get("waiting_on") or []))
        if is_bg_active:
            display_status = "working"
        elif is_waiting_sub:
            display_status = "waiting"
            alert_reason = ""
            is_stalled = False
        elif is_planner_need_input:
            display_status = "need_input"
        elif is_stalled:
            display_status = "stalled"
        elif sub and sub["status"] == "blocked" and not is_waiting_sub:
            display_status = "blocked"
            if not alert_reason:
                alert_reason = str(sub.get("summary") or "").strip()
        elif sub and sub["status"] == "done" and status in ("idle", "done"):
            display_status = "completed"
        elif role in ("followup", "coordinator") and status == "done":
            # Interactive follow-up / coordinator sessions report Herdr agent_status='done'
            # right after finishing a turn while waiting at the prompt for user input.
            display_status = "idle"
        else:
            display_status = status

        ws_info = live_workspaces.get(str(a.get("workspace_id") or ""), {})
        entry = {
            "name": name or pane_id,
            "pane_id": pane_id,
            "workspace_id": a.get("workspace_id") or "",
            "workspace_label": ws_info.get("label") or "",
            "agent_kind": a.get("agent") or "",
            "model": model_label,
            "profile": eff_prof_name,
            "auth_pool": auth_pool_name,
            "herdr_status": status,
            "display_status": display_status,
            "stalled": is_stalled,
            "alert_reason": alert_reason,
            "task_id": task_id,
            "subtask_id": subtask_id,
            "subtask_status": sub["status"] if sub else "",
            "branch": branch,
            "started_at": started_at,
            "cwd": a.get("cwd") or "",
            "role": role,
        }

        if role == "unmanaged":
            view.unmanaged_agents.append(entry)
            continue

        view.total_agents += 1
        view.task_agents += 1
        if is_bg_active:
            effective_bucket = "working"
        elif display_status == "waiting":
            effective_bucket = "idle"
        elif display_status in ("need_input", "blocked") or is_stalled:
            effective_bucket = "blocked"
        elif display_status == "completed":
            effective_bucket = "done"
        elif display_status == "idle":
            effective_bucket = "idle"
        else:
            effective_bucket = status
        if effective_bucket == "working":
            view.working += 1
        elif effective_bucket == "idle":
            view.idle += 1
        elif effective_bucket == "blocked":
            view.blocked += 1
        elif effective_bucket == "done":
            view.done += 1
        else:
            view.unknown += 1

        m_bucket = view.by_model.setdefault(
            model_label, {"total": 0, "working": 0, "idle": 0, "blocked": 0, "done": 0}
        )
        m_bucket["total"] += 1
        if effective_bucket in m_bucket:
            m_bucket[effective_bucket] += 1

        view.agents.append(entry)

    # Booting-pane safeguard: if a running subtask or active planner already owns a live
    # Herdr pane (e.g. while agy/codex CLI is still initializing before Herdr attaches the
    # agent handle), synthesize an active working entry so task agent counts never flash 0.
    if connected:
        seen_agent_panes = {str(a.get("pane_id") or "") for a in view.agents if a.get("pane_id")}
        for s in all_subtasks:
            pid = str(s.get("pane_id") or "")
            if (
                s.get("status") != "running"
                or (s.get("waiting_on") and s.get("subtask_kind") != "followup")
                or not pid
                or pid not in live_panes
                or pid in seen_agent_panes
            ):
                continue
            eff_prof_name = s.get("assigned_profile") or s["profile"]
            prof = cfg.profiles.get(eff_prof_name)
            model_label = prof.label if prof else eff_prof_name
            s_kind = s.get("subtask_kind") or "task"
            if s_kind == "followup":
                role = "followup"
            elif s_kind == "merge_push":
                role = "merge_push"
            elif s_kind == "test_review":
                role = "test_review"
            elif s_kind == "qa_design":
                role = "qa"
            else:
                role = "worker"
            ws_id_s = str(s.get("workspace_id") or live_panes[pid].get("workspace_id") or "")
            ws_info = live_workspaces.get(ws_id_s, {})
            entry = {
                "name": s.get("agent_name") or pid,
                "pane_id": pid,
                "workspace_id": ws_id_s,
                "workspace_label": ws_info.get("label") or "",
                "agent_kind": s.get("agent_kind") or (prof.kind if prof else ""),
                "model": model_label,
                "profile": eff_prof_name,
                "auth_pool": prof.auth_pool if prof else "",
                "herdr_status": "working",
                "display_status": "working",
                "stalled": False,
                "alert_reason": "",
                "task_id": s["task_id"],
                "subtask_id": s["id"],
                "subtask_status": s["status"],
                "branch": s.get("branch") or "",
                "started_at": s.get("started_at") or "",
                "cwd": s.get("worktree_path") or live_panes[pid].get("cwd") or "",
                "role": role,
            }
            seen_agent_panes.add(pid)
            view.total_agents += 1
            view.task_agents += 1
            view.working += 1
            m_bucket = view.by_model.setdefault(
                model_label, {"total": 0, "working": 0, "idle": 0, "blocked": 0, "done": 0}
            )
            m_bucket["total"] += 1
            m_bucket["working"] += 1
            view.agents.append(entry)

        for t in all_tasks:
            pid = str(t.get("planner_pane_id") or "")
            if (
                t.get("status") != "planning"
                or not pid
                or pid not in live_panes
                or pid in seen_agent_panes
            ):
                continue
            pname = str(t.get("planner_agent_name") or "")
            eff_prof_name = _profile_name_from_agent_name(cfg, pname) or cfg.planner_profile
            prof = cfg.profiles.get(eff_prof_name)
            model_label = prof.label if prof else eff_prof_name
            ws_id_p = str(t.get("planner_workspace_id") or live_panes[pid].get("workspace_id") or "")
            ws_info = live_workspaces.get(ws_id_p, {})
            entry = {
                "name": pname or pid,
                "pane_id": pid,
                "workspace_id": ws_id_p,
                "workspace_label": ws_info.get("label") or "",
                "agent_kind": prof.kind if prof else "",
                "model": model_label,
                "profile": eff_prof_name,
                "auth_pool": prof.auth_pool if prof else "",
                "herdr_status": "working",
                "display_status": "working",
                "stalled": False,
                "alert_reason": "",
                "task_id": t["id"],
                "subtask_id": f"{t['id']}-plan",
                "subtask_status": "planning",
                "branch": "",
                "started_at": t.get("updated_at") or t.get("created_at") or "",
                "cwd": live_panes[pid].get("cwd") or "",
                "role": "planner",
            }
            seen_agent_panes.add(pid)
            view.total_agents += 1
            view.task_agents += 1
            view.working += 1
            m_bucket = view.by_model.setdefault(
                model_label, {"total": 0, "working": 0, "idle": 0, "blocked": 0, "done": 0}
            )
            m_bucket["total"] += 1
            m_bucket["working"] += 1
            view.agents.append(entry)

    # Fold currently-active mounted / standing (non-task) agents into the cluster totals.
    # These are computed straight from SQLite (regardless of Herdr connectivity) and are
    # deliberately kept OUT of view.agents / pool_live_counts / view.auth_pools so they
    # never consume LLM auth-pool quota or block normal DAG dispatch.
    try:
        mounted_proj = project_active_mounted_for_fleet(db)
    except Exception:
        mounted_proj = {"summary": {}, "active_count": 0, "agents": []}
    mounted_entries = mounted_proj.get("agents") or []
    view.mounted_agent_summary = dict(mounted_proj.get("summary") or {}) if mounted_entries else {}
    for m_ag in mounted_entries:
        bucket = str(m_ag.get("fleet_bucket") or "unknown")
        view.mounted_agents += 1
        view.standing_agents += 1
        view.total_agents += 1
        if bucket == "working":
            view.working += 1
        elif bucket == "idle":
            view.idle += 1
        elif bucket == "blocked":
            view.blocked += 1
        else:
            view.unknown += 1
        mounted_kind = str(m_ag.get("mounted_kind") or m_ag.get("kind") or "agent")
        m_bucket = view.by_model.setdefault(
            f"mounted:{mounted_kind}",
            {"total": 0, "working": 0, "idle": 0, "blocked": 0, "done": 0},
        )
        m_bucket["total"] += 1
        if bucket in m_bucket:
            m_bucket[bucket] += 1

    # Sort agents: need_input/stalled/blocked -> working -> done/completed -> idle -> unknown
    priority = {"need_input": 0, "stalled": 0, "blocked": 0, "working": 1, "done": 2, "completed": 3, "waiting": 4, "idle": 4, "unknown": 5}
    view.agents.sort(key=lambda x: (priority.get(x["display_status"], 9), x["task_id"], x["name"]))

    # Aggregate tasks and count assigned agents per task
    tasks = db.list_tasks(include_done=True)
    subs_by_task: dict[str, list[dict[str, Any]]] = {}

    # Inspect latest per-subtask dispatch outcome so repeated dispatch failures surface in alerts
    latest_dispatch_err: dict[str, str] = {}
    seen_dispatch_sub: set[str] = set()
    for ev in db.recent_events(limit=80):
        sid = ev.get("subtask_id")
        if not sid or sid in seen_dispatch_sub:
            continue
        kind = ev.get("kind") or ""
        if kind in ("dispatch_error", "subtask_dispatched", "report_done", "alert_dismissed"):
            seen_dispatch_sub.add(sid)
            if kind == "dispatch_error":
                msg = str(ev.get("message") or "").strip()
                if len(msg) > 200:
                    msg = msg[:197] + "..."
                latest_dispatch_err[sid] = msg

    task_status_by_id = {t["id"]: t["status"] for t in tasks}
    sub_by_id = {s["id"]: s for s in all_subtasks}
    live_agent_names = {a["name"] for a in view.agents if a.get("name")}
    live_agent_panes = {a["pane_id"] for a in view.agents if a.get("pane_id")}

    # Compute non-mutating scheduling hold reasons so waiting subtasks (write-scope overlap,
    # repo pool slots, upstream dependencies, quota) show as "waiting" instead of looking stuck/blocked.
    paused_task_ids = {t["id"] for t in tasks if t["status"] in ("paused", "deleting", "archived", "archiving")}
    task_priorities_map = {
        t["id"]: (int(t.get("priority", 2)), str(t.get("created_at") or ""))
        for t in tasks
    }
    try:
        _, held_pairs = select_dispatchable_subtasks(
            cfg,
            all_subtasks,
            paused_task_ids=paused_task_ids,
            task_priorities=task_priorities_map,
            pool_states=pool_states_cache,
            profile_usage=view.profile_usage,
            worktree_slots=db.list_pool_slots(),
        )
    except Exception:
        held_pairs = []
    held_reason_by_sub: dict[str, str] = {}
    for h_sid, h_raw in held_pairs:
        held_reason_by_sub[h_sid] = _format_waiting_reason_cn(h_raw)

    # Track core subtasks already covered by an active qa_design alert to avoid duplicate alerts
    qa_design_alerted_core_ids: set[str] = set()
    for s in all_subtasks:
        if (
            s.get("subtask_kind") == "qa_design"
            and s["status"] in ("blocked", "failed")
            and not s.get("waiting_on")
            and not _is_stale_aux_alert(s, task_status_by_id, sub_by_id)
        ):
            meta = _parse_qa_design_meta(s)
            qa_design_alerted_core_ids.update(meta.get("covered") or [])
            if meta.get("target") and meta["target"] in sub_by_id:
                qa_design_alerted_core_ids.add(meta["target"])

    for s in all_subtasks:
        reason = stalled_reasons.get(s["id"]) or blocked_reasons.get(s["id"]) or ""
        if not reason and s["status"] == "blocked" and str(s.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
            reason = str(s["summary"])[len(STALLED_SUMMARY_PREFIX):]
        if not reason and s["status"] in ("pending", "ready") and s["id"] in latest_dispatch_err:
            reason = latest_dispatch_err[s["id"]]
        if reason:
            s["alert_reason"] = reason
            s["stalled"] = s["id"] in stalled_reasons
        else:
            s["alert_reason"] = ""
            s["stalled"] = False

        waiting_on_list = list(s.get("waiting_on") or [])
        held_cn = held_reason_by_sub.get(s["id"], "") if s["status"] in ("pending", "ready") else ""
        if s.get("subtask_kind") == "followup" and s["status"] == "running" and waiting_on_list:
            s["waiting_reason"] = f"监听延展子任务 {', '.join(waiting_on_list)}"
            s["display_status"] = s["status"]
        elif s["status"] == "blocked" and waiting_on_list:
            s["waiting_reason"] = f"等待 {', '.join(waiting_on_list)} 完成"
            s["display_status"] = "waiting"
        elif s["status"] in ("pending", "ready") and held_cn:
            s["waiting_reason"] = held_cn
            s["display_status"] = "waiting"
        elif s["stalled"]:
            s["waiting_reason"] = ""
            s["display_status"] = "stalled"
        else:
            s["waiting_reason"] = ""
            s["display_status"] = s["status"]

        subs_by_task.setdefault(s["task_id"], []).append(s)

        # Suppress obsolete auxiliary test_review / qa_design alerts whose parent task or target subtask is already finished
        if _is_stale_aux_alert(s, task_status_by_id, sub_by_id):
            continue

        # Build global alert list for web/TUI visibility
        if s["status"] in ("blocked", "failed") and not s.get("waiting_on"):
            kind = "failed" if s["status"] == "failed" else ("stalled" if s["stalled"] else "blocked")
            sub_kind = s.get("subtask_kind", "task")
            has_live_target = bool(
                (s.get("agent_name") and s["agent_name"] in live_agent_names)
                or (s.get("pane_id") and s["pane_id"] in live_agent_panes)
            )
            can_resume = bool(
                sub_kind != "test_review"
                and s.get("agent_name")
                and s.get("herdr_status") != "exited"
                and (has_live_target or not view.herdr_connected)
            )
            view.alerts.append(
                {
                    "task_id": s["task_id"],
                    "subtask_id": s["id"],
                    "subtask_kind": sub_kind,
                    "title": s["title"],
                    "agent_name": s.get("agent_name") or "",
                    "pane_id": s.get("pane_id") or "",
                    "model": s.get("assigned_profile") or s["profile"],
                    "kind": kind,
                    "reason": s["alert_reason"] or s.get("summary") or ("子任务失败" if kind == "failed" else "子任务阻塞"),
                    "can_resume": can_resume,
                }
            )
        elif (
            s.get("subtask_kind", "task") == "task"
            and s["status"] in ("pending", "ready", "verifying")
            and s.get("qa_status") in ("blocked", "failed")
            and s["id"] not in qa_design_alerted_core_ids
            and task_status_by_id.get(s["task_id"], "")
            not in ("done", "cancelled", "paused", "deleting", "archived", "archiving")
        ):
            qa_kind = "failed" if s["qa_status"] == "failed" else "blocked"
            view.alerts.append(
                {
                    "task_id": s["task_id"],
                    "subtask_id": s["id"],
                    "subtask_kind": "qa_design",
                    "title": f"QA 阻塞: {s['title']}",
                    "agent_name": "",
                    "pane_id": "",
                    "model": s.get("assigned_profile") or s["profile"],
                    "kind": qa_kind,
                    "reason": s.get("qa_summary") or ("QA 异常失败" if qa_kind == "failed" else "QA 阻塞，等待解决"),
                    "can_resume": False,
                }
            )
        elif s["status"] in ("pending", "ready") and s["id"] in latest_dispatch_err:
            view.alerts.append(
                {
                    "task_id": s["task_id"],
                    "subtask_id": s["id"],
                    "subtask_kind": s.get("subtask_kind", "task"),
                    "title": s["title"],
                    "agent_name": "",
                    "pane_id": "",
                    "model": s.get("assigned_profile") or s["profile"],
                    "kind": "dispatch_error",
                    "reason": latest_dispatch_err[s["id"]],
                    "can_resume": False,
                }
            )

    for t in tasks:
        tid = t["id"]
        t_subs = subs_by_task.get(tid, [])
        status_now = db.recompute_task_status(tid)
        t["status"] = status_now

        live_task_agents = [
            a
            for a in view.agents
            if a["task_id"] == tid and a["role"] in ("worker", "planner", "followup", "merge_push", "test_review", "qa")
        ]
        core_subs = [s for s in t_subs if s.get("subtask_kind", "task") == "task"]
        followup_subs = [s for s in t_subs if s.get("subtask_kind") == "followup"]
        merge_push_subs = [s for s in t_subs if s.get("subtask_kind") == "merge_push"]
        qa_subs = [s for s in t_subs if s.get("subtask_kind") == "qa_design"]
        db_active_subs = [s for s in t_subs if s["status"] in ("running", "blocked", "verifying")]

        counts = {
            "total": len(core_subs),
            "done": sum(1 for s in core_subs if s["status"] == "done"),
            "running": sum(1 for s in core_subs if s["status"] == "running"),
            "blocked": sum(1 for s in core_subs if s["status"] == "blocked" and not (s.get("waiting_on") or [])),
            "waiting": sum(1 for s in core_subs if s.get("display_status") == "waiting"),
            "failed": sum(1 for s in core_subs if s["status"] == "failed"),
            "paused": sum(1 for s in core_subs if s["status"] == "paused"),
            "pending": sum(1 for s in core_subs if s["status"] in ("pending", "ready")),
            "followups": len(followup_subs),
            "active_followups": sum(
                1 for a in live_task_agents if a["role"] == "followup" and a["display_status"] != "completed"
            ),
            "merge_pushes": len(merge_push_subs),
            "active_merge_pushes": sum(
                1 for a in live_task_agents if a["role"] == "merge_push" and a["display_status"] != "completed"
            ),
            "qa_agents": len(qa_subs),
            "active_qa": sum(
                1 for a in live_task_agents if a["role"] == "qa" and a["display_status"] != "completed"
            ),
        }

        # Count ready (dependencies met)
        by_id = {s["id"]: s for s in core_subs}
        counts["ready"] = sum(
            1
            for s in core_subs
            if s["status"] in ("pending", "ready")
            and all((by_id.get(d) or {}).get("status") == "done" for d in s["depends_on"])
        )

        # Active assigned agents exclude already-completed tabs lingering before cleanup
        active_task_agents = [a for a in live_task_agents if a["display_status"] != "completed"]
        active_followup_agents = [a for a in active_task_agents if a["role"] == "followup"]
        active_followup = (
            {
                "subtask_id": active_followup_agents[0]["subtask_id"],
                "agent_name": active_followup_agents[0]["name"],
                "pane_id": active_followup_agents[0]["pane_id"],
                "display_status": active_followup_agents[0]["display_status"],
                "model": active_followup_agents[0]["model"],
            }
            if active_followup_agents
            else None
        )

        mp_by_id = {s["id"]: s for s in merge_push_subs}
        active_mp_list = [
            {
                "subtask_id": a["subtask_id"],
                "agent_name": a["name"],
                "pane_id": a["pane_id"],
                "display_status": a["display_status"],
                "model": a["model"],
                "repo": (mp_by_id.get(a["subtask_id"]) or {}).get("repo") or "",
                "target_branch": (mp_by_id.get(a["subtask_id"]) or {}).get("base_branch") or "",
            }
            for a in active_task_agents
            if a["role"] == "merge_push"
        ]
        active_merge_push = active_mp_list[0] if active_mp_list else None
        last_merge_push = None
        if merge_push_subs:
            latest_mp = max(merge_push_subs, key=lambda x: str(x.get("updated_at") or x.get("id") or ""))
            last_merge_push = {
                "subtask_id": latest_mp["id"],
                "repo": latest_mp["repo"],
                "target_branch": latest_mp.get("base_branch") or "",
                "status": latest_mp["status"],
                "summary": latest_mp.get("summary") or "",
                "finished_at": latest_mp.get("finished_at") or "",
            }

        # Fast local git check only for completed tasks to classify delivery state
        changed_repos: list[str] = []
        repo_delivery: dict[str, Any] | None = None
        if status_now == "archived":
            repo_delivery = {"state": "archived"}
        elif include_repo_changes and status_now == "done" and core_subs:
            try:
                repo_delivery = summarize_task_repo_delivery(
                    cfg.repos,
                    tid,
                    t_subs,
                    task_created_at=str(t.get("created_at") or ""),
                )
                changed_repos = list(repo_delivery.get("unpushed_repos") or [])
            except Exception:
                changed_repos = []
                repo_delivery = None
        has_repo_changes = bool(changed_repos)

        assigned_count = len(active_task_agents) if connected else len(db_active_subs)
        working_count = sum(1 for a in active_task_agents if a["display_status"] == "working")
        blocked_count = sum(1 for a in active_task_agents if a["display_status"] in ("blocked", "stalled", "need_input"))
        idle_count = sum(1 for a in active_task_agents if a["display_status"] in ("idle", "done", "waiting"))

        # Detect live Planner waiting for user input or blocked during planning/extending
        planner_alert: dict[str, Any] | None = None
        if status_now == "planning":
            planner_agents = [a for a in active_task_agents if a["role"] == "planner"]
            for pa in planner_agents:
                p_ds = pa.get("display_status") or ""
                if p_ds in ("need_input", "blocked", "stalled"):
                    p_kind = "need_input" if p_ds == "need_input" else ("stalled" if p_ds == "stalled" else "blocked")
                    p_reason = pa.get("alert_reason") or (
                        "Planner 已停下等待你回复确认" if p_kind == "need_input" else "Planner 异常阻塞"
                    )
                    planner_alert = {
                        "task_id": tid,
                        "subtask_id": pa.get("subtask_id") or f"{tid}-plan",
                        "subtask_kind": "planner",
                        "title": f"{tid} 拆解规划: {t['title']}",
                        "agent_name": pa.get("name") or "",
                        "pane_id": pa.get("pane_id") or "",
                        "model": pa.get("profile") or pa.get("model") or "",
                        "kind": p_kind,
                        "reason": p_reason,
                        "can_resume": False,
                        "can_reply": bool(pa.get("name") or pa.get("pane_id")),
                    }
                    view.alerts.append(planner_alert)
                    break

        # Summarize why this task is waiting (cross-task write-scope overlap, pool slots, deps)
        waiting_reasons = [
            str(s.get("waiting_reason") or "").strip()
            for s in core_subs
            if s.get("display_status") == "waiting" and s.get("waiting_reason")
        ]
        task_waiting_reason = " · ".join(list(dict.fromkeys(waiting_reasons))[:2])

        # Update Herdr workspace metadata badge only when values actually change (avoids spawning CLI every poll)
        if connected and t.get("workspace_id") and t["workspace_id"] in live_workspaces:
            ws_id_meta = str(t["workspace_id"])
            meta_tuple = (f"{counts['done']}/{counts['total']}", str(assigned_count))
            if not isinstance(herdr, HerdrClient) or _LAST_WS_META_CACHE.get(ws_id_meta) != meta_tuple:
                herdr.workspace_report_metadata(
                    ws_id_meta,
                    {
                        "progress": meta_tuple[0],
                        "agents": meta_tuple[1],
                    },
                )
                if isinstance(herdr, HerdrClient):
                    _LAST_WS_META_CACHE[ws_id_meta] = meta_tuple

        if status_now in ("deleting", "archiving", "archived"):
            display_status = status_now
        elif status_now == "done":
            if active_merge_push:
                mp_st = active_merge_push.get("display_status")
                display_status = "merge_push_blocked" if mp_st in ("blocked", "stalled") else "merging_push"
            elif active_followup:
                fw_st = active_followup.get("display_status")
                if fw_st == "working":
                    display_status = "followup_working"
                elif fw_st in ("blocked", "stalled"):
                    display_status = "followup_blocked"
                else:
                    display_status = "followup_idle"
            else:
                display_status = "done"
        elif status_now == "planning":
            if planner_alert:
                display_status = (
                    "planning_need_input"
                    if planner_alert["kind"] == "need_input"
                    else "blocked"
                )
            elif counts["total"] > 0:
                display_status = "extending"
            else:
                display_status = "planning"
        elif status_now == "queued" and counts["waiting"] > 0:
            display_status = "waiting"
        else:
            display_status = status_now

        view.tasks.append(
            {
                **t,
                "display_status": display_status,
                "waiting_reason": task_waiting_reason if display_status == "waiting" else "",
                "planner_alert": planner_alert,
                "counts": counts,
                "assigned_agents": assigned_count,
                "working_agents": working_count,
                "idle_agents": idle_count,
                "blocked_agents": blocked_count,
                "active_followup": active_followup,
                "active_merge_push": active_merge_push,
                "active_merge_pushes": active_mp_list,
                "last_merge_push": last_merge_push,
                "has_repo_changes": has_repo_changes,
                "changed_repos": changed_repos,
                "repo_delivery": repo_delivery,
                "subtasks": t_subs,
            }
        )

    # Order tasks for clear visibility: active (by priority asc, newest first) -> paused (by priority) -> done/cancelled (newest first)
    def _task_sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
        st = item.get("status") or ""
        ds = item.get("display_status") or st
        prio = int(item.get("priority", 2))
        if st not in ("done", "cancelled", "paused", "deleting", "archived", "archiving") or ds in (
            "followup_working",
            "followup_idle",
            "followup_blocked",
            "merging_push",
            "merge_push_blocked",
        ):
            bucket = 0
        elif st in ("paused", "deleting", "archiving"):
            bucket = 1
        elif st == "archived":
            bucket = 3
            prio = 2
        else:
            bucket = 2
            prio = 2  # Completed history sorted purely by recency
        # Negate ISO timestamp via reverse char trick? No, sort in 2 stable passes or keep ID descending via separate sort
        return (bucket, prio, "")

    view.tasks.sort(key=lambda x: (str(x.get("created_at") or ""), str(x.get("id") or "")), reverse=True)
    view.tasks.sort(key=_task_sort_key)

    # Aggregate live auth_pool utilization merged with DB usage/cooldown states
    pool_live_counts: dict[str, dict[str, int]] = {}
    if connected:
        for ag in view.agents:
            p_name = str(ag.get("auth_pool") or "")
            if not p_name:
                continue
            ds = str(ag.get("display_status") or "")
            if ds == "completed":
                continue
            bucket = pool_live_counts.setdefault(p_name, {"active": 0, "working": 0, "blocked": 0})
            if ds == "working":
                bucket["active"] += 1
                bucket["working"] += 1
            elif ds in ("blocked", "stalled"):
                bucket["active"] += 1
                bucket["blocked"] += 1
            elif ag.get("subtask_status") in ("running", "blocked", "verifying"):
                bucket["active"] += 1
    else:
        for s in all_subtasks:
            if s["status"] not in ("running", "blocked", "verifying"):
                continue
            eff_p = s.get("assigned_profile") or s["profile"]
            p_cfg = cfg.profiles.get(eff_p)
            if not p_cfg or not p_cfg.auth_pool:
                continue
            bucket = pool_live_counts.setdefault(p_cfg.auth_pool, {"active": 0, "working": 0, "blocked": 0})
            bucket["active"] += 1
            if s["status"] == "blocked":
                bucket["blocked"] += 1
            else:
                bucket["working"] += 1

    latest_pool_states = db.get_pool_states()
    all_pool_names = list(
        dict.fromkeys(
            [
                *cfg.auth_pools.keys(),
                *(p.auth_pool for p in cfg.profiles.values() if p.auth_pool),
                *latest_pool_states.keys(),
                *pool_live_counts.keys(),
            ]
        )
    )
    for pool_name in all_pool_names:
        pool_cfg = cfg.auth_pools.get(pool_name)
        st = latest_pool_states.get(pool_name) or {}
        live_c = pool_live_counts.get(pool_name) or {}
        view.auth_pools[pool_name] = {
            "pool": pool_name,
            "label": pool_cfg.label if pool_cfg else pool_name,
            "max_concurrent": pool_cfg.max_concurrent if pool_cfg else cfg.max_active_agents,
            "cooldown_sec": pool_cfg.cooldown_sec if pool_cfg else 900,
            "priority": pool_cfg.priority if pool_cfg else 10,
            "active": int(live_c.get("active", 0)),
            "working": int(live_c.get("working", 0)),
            "blocked": int(live_c.get("blocked", 0)),
            "dispatch_count": int(st.get("dispatch_count", 0)),
            "error_count": int(st.get("error_count", 0)),
            "in_cooldown": bool(st.get("in_cooldown", False)),
            "cooldown_remaining_sec": int(st.get("cooldown_remaining_sec", 0)),
            "cooldown_until": st.get("cooldown_until"),
            "last_error": str(st.get("last_error") or ""),
            "last_dispatched_at": st.get("last_dispatched_at"),
        }
    view.profile_usage = db.get_profile_usage()

    return view


def ensure_coordinator(
    cfg: FleetConfig,
    herdr: HerdrClient,
    *,
    focus: bool = False,
    restart: bool = False,
) -> dict[str, Any]:
    """Start, focus, or restart the dedicated Coordinator agent pane in Herdr."""
    snap = herdr.snapshot()
    coord_name = cfg.coordinator_agent_name
    for a in snap.get("agents") or []:
        if a.get("name") == coord_name:
            if restart:
                ws_id = a.get("workspace_id")
                if ws_id:
                    herdr.workspace_close(ws_id)
                elif a.get("pane_id"):
                    herdr.pane_close(a["pane_id"])
                break
            if focus:
                herdr.agent_focus(coord_name)
            return {"agent_name": coord_name, "pane_id": a.get("pane_id"), "workspace_id": a.get("workspace_id"), "created": False}

    profile = cfg.profiles.get(cfg.coordinator_profile)
    if not profile:
        raise ValueError(f"Coordinator profile not found: {cfg.coordinator_profile}")

    ws_id, _tab_id, pane_id = herdr.workspace_create(
        cwd=Path.home(),
        label="fleet-coord",
        env={**profile.env, "HERDR_FLEET_ROLE": "coordinator"},
        focus=focus,
    )
    herdr.agent_start(
        name=coord_name,
        kind=profile.kind,
        pane_id=pane_id,
        agent_args=_build_effective_agent_args(cfg, profile, coord_name, Path.home()),
    )
    herdr.pane_report_metadata(
        pane_id,
        title="Fleet Coordinator",
        display_agent=f"{profile.label}",
        tokens={"task": "COORD", "model": profile.label, "profile": profile.name},
    )
    brief_path = _write_brief(cfg, "coordinator-bootstrap.md", build_coordinator_bootstrap_prompt(cfg))
    _deliver_brief(herdr, coord_name, brief_path, "请立即读取并遵循总控引导手册")
    return {"agent_name": coord_name, "pane_id": pane_id, "workspace_id": ws_id, "created": True}


def format_active_scopes(db: FleetDB, *, exclude_task_id: str | None = None) -> str:
    """Summarize all active tasks and their claimed write_scopes for cross-planner soft avoidance."""
    lines: list[str] = []
    tasks = db.list_tasks(include_done=False)
    for t in tasks:
        if t["id"] == exclude_task_id:
            continue
        subs = [s for s in db.list_subtasks(t["id"]) if s["status"] not in ("done", "failed")]
        if subs:
            lines.append(f"- `{t['id']}` ({t['repo']} | {t['status']}) — {t['title']}:")
            for s in subs[:20]:
                sc = ", ".join(s["write_scope"]) if s["write_scope"] else "（未限定）"
                lines.append(f"  - `{s['id']}` [{s['repo']} | {s['status']}]: {sc}")
        else:
            lines.append(f"- `{t['id']}` ({t['repo']} | {t['status']}) — {t['title']}（正在拆解中，尚未落盘子任务）")
    return "\n".join(lines)


def _count_live_planners(db: FleetDB, snap: dict[str, Any]) -> int:
    live_panes = {p["pane_id"] for p in (snap.get("panes") or []) if p.get("pane_id")}
    count = 0
    for t in db.list_tasks(include_done=False):
        if t["status"] == "planning" and t.get("planner_pane_id") in live_panes:
            count += 1
    return count


def spawn_planner(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task: dict[str, Any],
    *,
    planner_profile: str = "",
    resource_probe_fn=None,
    extension_requirement: str = "",
) -> dict[str, Any]:
    """Launch an ephemeral, isolated Planner agent for a single task (initial or extension planning)."""
    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        db.add_event(
            "planner_queued",
            f"Planner for {task['id']} queued by resource guard: {', '.join(host_res.reasons)}",
            task_id=task["id"],
        )
        return {"started": False, "reason": f"host resource guard: {', '.join(host_res.reasons)}"}

    snap = herdr.snapshot()
    active_planners = _count_live_planners(db, snap)
    if active_planners >= cfg.max_planners:
        db.add_event(
            "planner_queued",
            f"Planner for {task['id']} queued (active planners {active_planners}/{cfg.max_planners})",
            task_id=task["id"],
        )
        return {"started": False, "reason": f"max_planners reached ({cfg.max_planners})"}

    eff_profile_name = choose_planner_profile(
        cfg,
        task,
        explicit_profile=planner_profile,
        db=db,
    )
    profile = (
        cfg.profiles.get(eff_profile_name)
        or cfg.profiles.get(cfg.planner_profile)
        or cfg.profiles.get(cfg.coordinator_profile)
    )
    if not profile:
        raise ValueError(f"Planner profile not found: {eff_profile_name or cfg.planner_profile}")
    eff_profile_name = profile.name

    existing_core_subs = [
        s for s in db.list_subtasks(task["id"]) if s.get("subtask_kind", "task") == "task"
    ]
    is_extension = bool(existing_core_subs)
    next_seq = db.next_subtask_seq(task["id"])

    live_names = {str(a.get("name") or "") for a in (snap.get("agents") or [])}
    base_tag = f"ext{next_seq}" if is_extension else "plan"
    agent_name = make_agent_name(task["id"], base_tag, profile.label)
    suffix_n = 2
    while agent_name in live_names:
        agent_name = make_agent_name(task["id"], f"{base_tag}-{suffix_n}", profile.label)
        suffix_n += 1

    planners_ws_id = ""
    for ws in snap.get("workspaces") or []:
        if ws.get("label") == "fleet-planners" and ws.get("workspace_id"):
            planners_ws_id = ws["workspace_id"]
            break

    env = {
        **profile.env,
        "HERDR_FLEET_ROLE": "planner",
        "HERDR_FLEET_TASK": task["id"],
        "HERDR_FLEET_MODEL": profile.label,
    }
    created_ws = False
    if planners_ws_id:
        tab_id, pane_id = herdr.tab_create(
            workspace_id=planners_ws_id,
            cwd=Path.home(),
            label=f"{task['id']}-{base_tag}",
            env=env,
            focus=False,
        )
        ws_id = planners_ws_id
    else:
        ws_id, tab_id, pane_id = herdr.workspace_create(
            cwd=Path.home(),
            label="fleet-planners",
            env=env,
            focus=False,
        )
        created_ws = True

    prev_planner = {
        "planner_agent_name": task.get("planner_agent_name"),
        "planner_pane_id": task.get("planner_pane_id"),
        "planner_tab_id": task.get("planner_tab_id"),
        "planner_workspace_id": task.get("planner_workspace_id"),
    }
    # Persist planner pane/agent binding before slow CLI startup so live polling
    # immediately attributes the booting planner to this task (never flashing 0 agents).
    db.update_task(
        task["id"],
        planner_agent_name=agent_name,
        planner_pane_id=pane_id,
        planner_tab_id=tab_id,
        planner_workspace_id=ws_id,
    )

    try:
        herdr.agent_start(
            name=agent_name,
            kind=profile.kind,
            pane_id=pane_id,
            agent_args=_build_effective_agent_args(cfg, profile, agent_name, Path.home()),
        )
        herdr.pane_report_metadata(
            pane_id,
            title=f"{task['id']} {'ExtendPlan' if is_extension else 'Planner'}",
            display_agent=profile.label,
            tokens={
                "task": task["id"],
                "subtask": base_tag,
                "model": profile.label,
                "profile": eff_profile_name,
            },
        )
        active_summary = format_active_scopes(db, exclude_task_id=task["id"])
        ctx_bundle = build_planner_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            title=task["title"],
            description=f"{task['description']}\n{extension_requirement}".strip(),
        )
        brief_text = build_planner_prompt(
            task,
            cfg,
            active_summary,
            context_block=ctx_bundle["markdown"],
            existing_subtasks=existing_core_subs,
            extension_requirement=extension_requirement,
            next_subtask_seq=next_seq,
        )
        brief_fname = f"{task['id']}-ext-{next_seq}-planner.md" if is_extension else f"{task['id']}-planner.md"
        brief_path = _write_brief(cfg, brief_fname, brief_text)
        deliver_label = (
            f"请立即读取并执行任务 {task['id']} 的延展拆解任务书"
            if is_extension
            else f"请立即读取并执行任务 {task['id']} 的拆解任务书"
        )
        _deliver_brief(herdr, agent_name, brief_path, deliver_label)
    except Exception:
        db.update_task(task["id"], **prev_planner)
        if created_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

    db.record_dispatch(eff_profile_name, profile.auth_pool)
    ctx_ids = [c["id"] for c in (ctx_bundle.get("injected") or [])]
    ctx_note = f" | contexts={','.join(ctx_ids)}" if ctx_ids else ""
    db.add_event(
        "planner_started",
        f"Started {'extension ' if is_extension else 'parallel '}planner {agent_name} ({profile.label}) in {pane_id}{ctx_note}",
        task_id=task["id"],
    )
    return {
        "started": True,
        "agent_name": agent_name,
        "pane_id": pane_id,
        "tab_id": tab_id,
        "workspace_id": ws_id,
        "profile": eff_profile_name,
        "is_extension": is_extension,
    }


def dispatch_planners(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    resource_probe_fn=None,
) -> list[dict[str, Any]]:
    """Launch planners for any queued `planning` tasks that do not have a live planner."""
    snap = herdr.snapshot()
    live_panes = {p["pane_id"] for p in (snap.get("panes") or []) if p.get("pane_id")}
    launched: list[dict[str, Any]] = []
    planning_tasks = [t for t in db.list_tasks(include_done=False) if t["status"] == "planning"]
    # Launch higher-priority (P0 -> P3) planning tasks first, FIFO within same priority
    planning_tasks.sort(key=lambda t: (int(t.get("priority", 2)), str(t.get("created_at") or ""), t["id"]))
    for t in planning_tasks:
        if t.get("planner_pane_id") and t["planner_pane_id"] in live_panes:
            continue
        res = spawn_planner(cfg, db, herdr, t, resource_probe_fn=resource_probe_fn)
        if not res.get("started"):
            break
        launched.append({"task_id": t["id"], **res})
    return launched


def finish_planner(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
) -> dict[str, Any]:
    """Close an ephemeral task planner tab and launch any queued planning tasks."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    closed_tab = task.get("planner_tab_id")
    ws_id = task.get("planner_workspace_id")
    if closed_tab:
        herdr.tab_close(closed_tab)
    db.update_task(
        task_id,
        planner_agent_name=None,
        planner_pane_id=None,
        planner_tab_id=None,
        planner_workspace_id=None,
    )
    db.recompute_task_status(task_id, allow_leave_planning=True)
    db.add_event("planner_finished", f"Closed planner for {task_id}", task_id=task_id)

    # Close shared `fleet-planners` workspace if no other planners are still open in it
    if ws_id:
        still_using = any(
            t.get("planner_workspace_id") == ws_id and t.get("planner_tab_id")
            for t in db.list_tasks(include_done=False)
        )
        if not still_using:
            herdr.workspace_close(ws_id)

    next_planners = dispatch_planners(cfg, db, herdr)
    return {"task_id": task_id, "closed_tab": closed_tab, "next_planners": next_planners}


def extend_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    requirement: str,
    attachments: list[str] | None = None,
    planner_profile: str = "",
    async_planner: bool = False,
) -> dict[str, Any]:
    """Extend an existing (including already-done) task with new requirements and spawn an incremental Planner."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")
    req_text = str(requirement or "").strip()
    if not req_text:
        raise ValueError("Extension requirement cannot be empty")

    prev_status = task["status"]
    prev_desc = str(task.get("description") or "").rstrip()
    ts = utc_now()
    ext_header = f"\n\n---\n### [任务延展需求 · {ts}]\n{req_text}" if prev_desc else req_text
    new_desc = f"{prev_desc}{ext_header}"

    merged_atts = list(task.get("attachments") or [])
    for a in attachments or []:
        sa = str(a or "").strip()
        if sa and sa not in merged_atts:
            merged_atts.append(sa)

    db.update_task(
        task_id,
        description=new_desc,
        attachments=merged_atts,
        status="planning",
        planner_agent_name=None,
        planner_pane_id=None,
        planner_tab_id=None,
        planner_workspace_id=None,
    )
    invalidate_repo_changes_cache(task_id)
    db.add_event(
        "task_extended",
        f"Extended {task_id} (status {prev_status} -> planning): {req_text[:140]}",
        task_id=task_id,
    )

    updated_task = db.get_task(task_id) or task
    planner_res: dict[str, Any] = {"started": False, "reason": "async"}
    if async_planner:
        task_copy = dict(updated_task)

        def _bg_extend() -> None:
            try:
                with FleetDB(cfg.db_path) as bg_db:
                    spawn_planner(
                        cfg,
                        bg_db,
                        herdr,
                        task_copy,
                        planner_profile=planner_profile,
                        extension_requirement=req_text,
                    )
            except Exception as exc:
                try:
                    with FleetDB(cfg.db_path) as bg_db:
                        bg_db.add_event(
                            "planner_error",
                            f"Failed to start extension planner for {task_copy['id']}: {exc}",
                            task_id=task_copy["id"],
                        )
                except Exception:
                    pass

        threading.Thread(target=_bg_extend, daemon=True).start()
    else:
        planner_res = spawn_planner(
            cfg,
            db,
            herdr,
            updated_task,
            planner_profile=planner_profile,
            extension_requirement=req_text,
        )

    return {
        "task": db.get_task(task_id) or updated_task,
        "previous_status": prev_status,
        "planner": planner_res,
    }


_TASK_REF_ID_RE = re.compile(r"(?<![A-Za-z0-9])(T\d{3,})(?![0-9])", re.IGNORECASE)
_LOCAL_PATH_MENTION_RE = re.compile(r"""(?:~|/(?:Users|tmp|var|opt|private))[^\s"'`<>()\[\]{}，。；：、]+""")
_SENSITIVE_PATH_PARTS = {".ssh", ".gnupg", ".aws", ".kube", ".netrc"}
_GENERIC_REF_FILENAMES = {
    "readme.md",
    "agents.md",
    "summary.md",
    "proposal.md",
    "design.md",
    "digest.md",
    "plan.md",
    "changelog.md",
    "todo.md",
    "report.md",
    "overview.md",
    "index.md",
    "notes.md",
    "spec.md",
    "test.md",
}
_REF_DOC_EXTS = {".md", ".txt", ".json", ".yaml", ".yml", ".toml", ".sql", ".csv", ".rst"}
_MAX_REF_FILE_BYTES = 10 * 1024 * 1024  # 10 MB per referenced task artifact
_MAX_OWN_ATTACHMENT_COPY_BYTES = 64 * 1024 * 1024  # 64 MB per user attachment


def _is_safe_mentioned_file(cfg: FleetConfig, path: Path) -> bool:
    try:
        resolved = path.resolve()
    except Exception:
        return False
    if not resolved.is_file():
        return False
    parts_lower = {p.lower() for p in resolved.parts}
    if parts_lower & _SENSITIVE_PATH_PARTS:
        return False
    name_lower = resolved.name.lower()
    if name_lower == ".env" or name_lower.startswith(".env.") or name_lower.endswith(".pem") or name_lower.endswith(".key"):
        return False
    import tempfile as _tempfile

    allowed_roots = [
        Path.home().resolve(),
        Path("/tmp").resolve(),
        Path(_tempfile.gettempdir()).resolve(),
        cfg.state_dir.resolve(),
        cfg.worktree_root.resolve(),
        *(r.path.resolve() for r in cfg.repos.values()),
    ]
    return any(resolved.is_relative_to(root) for root in allowed_roots)


def _extract_mentioned_local_files(cfg: FleetConfig, text: str) -> list[Path]:
    found: list[Path] = []
    seen: set[Path] = set()
    for raw in _LOCAL_PATH_MENTION_RE.findall(text or ""):
        cleaned = raw.rstrip(".,;:!?`'\"）)】")
        if not cleaned:
            continue
        p = Path(cleaned).expanduser()
        if not _is_safe_mentioned_file(cfg, p):
            continue
        try:
            rp = p.resolve()
        except Exception:
            continue
        if rp not in seen:
            seen.add(rp)
            found.append(rp)
    return found


def _unique_dest_path(dest_dir: Path, filename: str) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    safe = Path(filename).name or "file.bin"
    cand = dest_dir / safe
    if not cand.exists():
        return cand
    stem, suffix = cand.stem, cand.suffix
    idx = 2
    while True:
        cand = dest_dir / f"{stem}_{idx}{suffix}"
        if not cand.exists():
            return cand
        idx += 1


def _extract_referenced_task_ids(
    cfg: FleetConfig,
    db: FleetDB,
    *,
    self_task_id: str,
    title: str,
    description: str,
    explicit_refs: list[str] | None = None,
    extra_paths: list[str] | None = None,
) -> list[str]:
    raw_ids: list[str] = []
    for item in explicit_refs or []:
        for m in _TASK_REF_ID_RE.findall(str(item)):
            raw_ids.append(m.upper())
    combined_text = f"{title}\n{description}"
    for m in _TASK_REF_ID_RE.findall(combined_text):
        raw_ids.append(m.upper())
    for p_str in extra_paths or []:
        for m in _TASK_REF_ID_RE.findall(str(p_str)):
            raw_ids.append(m.upper())

    # Match unique predecessor deliverable/report filenames mentioned in title/description
    # and resolve any extra_paths located inside another task's worktree/dir.
    lower_text = combined_text.lower()
    resolved_extras: list[Path] = []
    for p_str in extra_paths or []:
        try:
            rp = Path(p_str).expanduser().resolve()
            resolved_extras.append(rp)
        except Exception:
            continue

    filename_owners: dict[str, set[str]] = {}
    all_subs = db.list_subtasks()
    for s in all_subs:
        tid = str(s.get("task_id") or "")
        if not tid or tid == self_task_id:
            continue
        wt = str(s.get("worktree_path") or "").strip()
        if wt and resolved_extras:
            try:
                wt_res = Path(wt).resolve()
                for rp in resolved_extras:
                    if rp.is_relative_to(wt_res):
                        raw_ids.append(tid)
            except Exception:
                pass
        for art in s.get("artifacts") or []:
            art_s = str(art).strip()
            if not art_s:
                continue
            fname = Path(art_s).name.lower()
            if (
                len(fname) >= 10
                and Path(fname).suffix.lower() in _REF_DOC_EXTS
                and fname not in _GENERIC_REF_FILENAMES
            ):
                filename_owners.setdefault(fname, set()).add(tid)

    if cfg.reports_dir.exists():
        for rep in cfg.reports_dir.iterdir():
            if not rep.is_file():
                continue
            m = _TASK_REF_ID_RE.search(rep.name)
            if not m:
                continue
            tid = m.group(1).upper()
            if tid == self_task_id:
                continue
            fname = rep.name.lower()
            if len(fname) >= 10 and fname not in _GENERIC_REF_FILENAMES:
                filename_owners.setdefault(fname, set()).add(tid)

    for fname, owners in filename_owners.items():
        if len(owners) == 1 and fname in lower_text:
            raw_ids.append(next(iter(owners)))

    seen: list[str] = []
    for tid in raw_ids:
        if tid == self_task_id or tid in seen:
            continue
        if db.get_task(tid):
            seen.append(tid)
    return seen


def snapshot_task_references(
    cfg: FleetConfig,
    db: FleetDB,
    task_id: str,
    *,
    title: str,
    description: str,
    attachments: list[str] | None = None,
    ref_tasks: list[str] | None = None,
) -> dict[str, Any]:
    """Copy user attachments, mentioned local docs, and referenced predecessor task deliverables into this task's own directory.

    Once copied under ``<state_dir>/tasks/<task_id>/refs/``, deleting predecessor tasks will never
    break or delete any document needed by this task.
    """
    refs_root = cfg.tasks_dir / task_id / "refs"
    copied_files: list[str] = []
    final_attachments: list[str] = []
    seen_att: set[str] = set()
    seen_src_files: set[Path] = set()

    def _record_att(p: str) -> None:
        if p and p not in seen_att:
            seen_att.add(p)
            final_attachments.append(p)

    # 1. Snapshot explicit user attachments into task-local refs/attachments/
    own_att_dir = refs_root / "attachments"
    raw_source_paths: list[str] = []
    for raw_p in attachments or []:
        raw_str = str(raw_p).strip()
        if not raw_str:
            continue
        raw_source_paths.append(raw_str)
        src = Path(raw_str).expanduser()
        if src.is_file():
            try:
                resolved = src.resolve()
                seen_src_files.add(resolved)
                if resolved.is_relative_to(refs_root.resolve()):
                    _record_att(str(resolved))
                    continue
            except Exception:
                pass
            try:
                if src.stat().st_size <= _MAX_OWN_ATTACHMENT_COPY_BYTES:
                    dst = _unique_dest_path(own_att_dir, src.name)
                    shutil.copy2(src, dst)
                    copied_files.append(str(dst))
                    _record_att(str(dst))
                    continue
            except Exception:
                pass
        _record_att(raw_str)

    # 1b. Auto-discover and snapshot any existing local file paths mentioned in title/description
    mentioned_dir = refs_root / "mentioned"
    mentioned_files = _extract_mentioned_local_files(cfg, f"{title}\n{description}")
    for mf in mentioned_files:
        raw_source_paths.append(str(mf))
        if mf in seen_src_files:
            continue
        try:
            if mf.is_relative_to(refs_root.resolve()):
                _record_att(str(mf))
                continue
        except Exception:
            pass
        try:
            if mf.stat().st_size <= _MAX_OWN_ATTACHMENT_COPY_BYTES:
                dst = _unique_dest_path(mentioned_dir, mf.name)
                shutil.copy2(mf, dst)
                seen_src_files.add(mf)
                copied_files.append(str(dst))
                _record_att(str(dst))
        except Exception:
            continue

    # 2. Discover and snapshot referenced predecessor tasks (from explicit ref_tasks, text mentions,
    #    mentioned/attached paths, and unique deliverable filenames)
    ref_ids = _extract_referenced_task_ids(
        cfg,
        db,
        self_task_id=task_id,
        title=title,
        description=description,
        explicit_refs=ref_tasks,
        extra_paths=raw_source_paths,
    )
    snapshotted_tasks: list[str] = []
    ref_doc_paths: list[str] = []

    for ref_tid in ref_ids:
        ref_task = db.get_task(ref_tid)
        if not ref_task:
            continue
        ref_subs = db.list_subtasks(ref_tid)
        ref_dir = refs_root / ref_tid
        ref_dir.mkdir(parents=True, exist_ok=True)
        snapshotted_tasks.append(ref_tid)

        # 2a. Export self-contained DIGEST.md summarizing the predecessor task & its subtasks
        digest_lines = [
            f"# 前序任务资料快照：{ref_tid} — {ref_task.get('title') or ''}",
            f"- 仓库范围：`{ref_task.get('repo') or ''}` | 快照时状态：`{ref_task.get('status') or ''}`",
            "",
            "## 原任务需求描述",
            str(ref_task.get("description") or "").strip() or "（无）",
            "",
            "## 子任务执行摘要",
        ]
        for s in ref_subs:
            if s.get("subtask_kind", "task") != "task":
                continue
            digest_lines.append(
                f"- `{s['id']}` ({s['repo']} | {s['status']}): {s.get('summary') or s.get('title') or ''}"
            )
            arts = s.get("artifacts") or []
            if arts:
                digest_lines.append(f"  - 声明产物: {', '.join(str(a) for a in arts[:8])}")
        digest_path = ref_dir / "DIGEST.md"
        digest_path.write_text("\n".join(digest_lines).strip() + "\n", encoding="utf-8")
        copied_files.append(str(digest_path))
        per_ref_docs: list[Path] = [digest_path]

        # 2b. Copy matching report files from state_dir/reports/<ref_tid>* and state_dir/archives/<ref_tid>/
        copied_sources: set[Path] = set()
        ref_archive_dir = cfg.archives_dir / ref_tid
        if ref_archive_dir.exists():
            for arch_file in sorted(ref_archive_dir.rglob("*")):
                if not arch_file.is_file():
                    continue
                try:
                    resolved = arch_file.resolve()
                    if resolved in copied_sources or arch_file.stat().st_size > _MAX_REF_FILE_BYTES:
                        continue
                    rel_arch = arch_file.relative_to(ref_archive_dir)
                    dst = ref_dir / "archived" / rel_arch
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(arch_file, dst)
                    copied_sources.add(resolved)
                    copied_files.append(str(dst))
                    per_ref_docs.append(dst)
                except Exception:
                    continue
        if cfg.reports_dir.exists():
            for rep_file in sorted(cfg.reports_dir.glob(f"{ref_tid}*")):
                if not rep_file.is_file():
                    continue
                try:
                    if rep_file.stat().st_size > _MAX_REF_FILE_BYTES:
                        continue
                    dst = _unique_dest_path(ref_dir / "reports", rep_file.name)
                    shutil.copy2(rep_file, dst)
                    copied_sources.add(rep_file.resolve())
                    copied_files.append(str(dst))
                    per_ref_docs.append(dst)
                except Exception:
                    continue

        # 2c. Copy predecessor subtask declared artifacts (local files or git integration branch docs)
        for s in reversed(ref_subs):
            repo_name = str(s.get("repo") or "")
            integ_branch = str(s.get("integration_branch") or make_integration_branch(ref_tid))
            wt_path = Path(s["worktree_path"]) if s.get("worktree_path") else None
            for raw_art in s.get("artifacts") or []:
                art = str(raw_art).strip()
                if not art or re.fullmatch(r"[0-9a-fA-F]{7,40}", art):
                    continue
                ap = Path(art)
                if ap.is_absolute():
                    if ap.is_file():
                        try:
                            resolved = ap.resolve()
                            if resolved in copied_sources or ap.stat().st_size > _MAX_REF_FILE_BYTES:
                                continue
                            dst = _unique_dest_path(ref_dir / "artifacts", ap.name)
                            shutil.copy2(ap, dst)
                            copied_sources.add(resolved)
                            copied_files.append(str(dst))
                            per_ref_docs.append(dst)
                        except Exception:
                            continue
                else:
                    rel = art.lstrip("/")
                    if ".." in Path(rel).parts or Path(rel).suffix.lower() not in _REF_DOC_EXTS:
                        continue
                    dst_rel = ref_dir / f"repo-{sanitize_slug(repo_name or 'repo', 24)}" / rel
                    if dst_rel.exists():
                        continue
                    local_cand = (wt_path / rel) if wt_path else None
                    if local_cand and local_cand.is_file():
                        try:
                            if local_cand.stat().st_size <= _MAX_REF_FILE_BYTES:
                                dst_rel.parent.mkdir(parents=True, exist_ok=True)
                                shutil.copy2(local_cand, dst_rel)
                                copied_files.append(str(dst_rel))
                                per_ref_docs.append(dst_rel)
                                continue
                        except Exception:
                            pass
                    if repo_name in cfg.repos and cfg.repos[repo_name].path.exists():
                        proc = subprocess.run(
                            ["git", "-C", str(cfg.repos[repo_name].path), "show", f"{integ_branch}:{rel}"],
                            capture_output=True,
                            timeout=5.0,
                        )
                        if proc.returncode == 0 and len(proc.stdout) <= _MAX_REF_FILE_BYTES:
                            dst_rel.parent.mkdir(parents=True, exist_ok=True)
                            dst_rel.write_bytes(proc.stdout)
                            copied_files.append(str(dst_rel))
                            per_ref_docs.append(dst_rel)

        # 2d. Copy predecessor task's own attachments if present
        for raw_pa in ref_task.get("attachments") or []:
            pa = Path(str(raw_pa).strip())
            if pa.is_file():
                try:
                    resolved = pa.resolve()
                    if resolved in copied_sources or pa.stat().st_size > _MAX_REF_FILE_BYTES:
                        continue
                    dst = _unique_dest_path(ref_dir / "attachments", pa.name)
                    shutil.copy2(pa, dst)
                    copied_sources.add(resolved)
                    copied_files.append(str(dst))
                    per_ref_docs.append(dst)
                except Exception:
                    continue

        # Sort so primary proposals/summaries/reports come before DIGEST.md
        def _doc_rank(p: Path) -> tuple[int, str]:
            n = p.name.lower()
            if any(k in n for k in ("proposal", "final", "summary", "synthesis", "overview")):
                return (0, n)
            if p.name == "DIGEST.md":
                return (2, n)
            if n.endswith(".md"):
                return (1, n)
            return (3, n)

        per_ref_docs.sort(key=_doc_rank)
        for p in per_ref_docs[:12]:
            ref_doc_paths.append(str(p))

    for rp in ref_doc_paths[:20]:
        _record_att(rp)

    if final_attachments != list(attachments or []) or snapshotted_tasks:
        db.update_task(task_id, attachments=final_attachments)
    if snapshotted_tasks or copied_files:
        ref_label = f"refs={','.join(snapshotted_tasks)}" if snapshotted_tasks else "attachments"
        db.add_event(
            "ref_snapshot_created",
            f"Snapshotted {len(copied_files)} file(s) ({ref_label}) into {refs_root}",
            task_id=task_id,
        )

    return {
        "refs_dir": str(refs_root) if (snapshotted_tasks or copied_files) else "",
        "ref_tasks": snapshotted_tasks,
        "copied_count": len(copied_files),
        "attachments": final_attachments,
    }


def snapshot_refs_for_task(
    cfg: FleetConfig,
    db: FleetDB,
    task_id: str,
    targets: list[str],
) -> dict[str, Any]:
    """Snapshot additional predecessor task IDs or local file paths into an existing task's refs/ directory."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")
    extra_ref_tasks: list[str] = []
    extra_attachments: list[str] = list(task.get("attachments") or [])
    for raw in targets:
        item = str(raw or "").strip()
        if not item:
            continue
        if re.fullmatch(r"T\d{3,}", item, re.IGNORECASE):
            extra_ref_tasks.append(item.upper())
        else:
            p = Path(item).expanduser()
            if p.is_file():
                extra_attachments.append(str(p))
            else:
                for m in _TASK_REF_ID_RE.findall(item):
                    extra_ref_tasks.append(m.upper())
    return snapshot_task_references(
        cfg,
        db,
        task_id,
        title=str(task.get("title") or ""),
        description=str(task.get("description") or ""),
        attachments=extra_attachments,
        ref_tasks=extra_ref_tasks,
    )


def submit_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    title: str,
    repo: str,
    description: str,
    attachments: list[str] | None = None,
    ref_tasks: list[str] | None = None,
    plan_file: Path | None = None,
    auto_dispatch: bool = False,
    send_to_coordinator: bool = False,
    mode: str | None = None,
    dedup_key: str | None = None,
    dedup_window_sec: int = 120,
    async_planner: bool = False,
    planner_profile: str = "",
    priority: int | str = 2,
) -> dict[str, Any]:
    """Create a task with duplicate-submit protection and dispatch it to a parallel Planner."""
    if repo != "CROSS" and repo not in cfg.repos:
        raise ValueError(f"Unknown repo '{repo}'. Expected CROSS or one of {list(cfg.repos)}")
    prio = normalize_priority(priority)

    with _SUBMIT_LOCK:
        existing = db.find_recent_duplicate_task(
            title=title,
            repo=repo,
            description=description,
            attachments=attachments,
            dedup_key=dedup_key,
            window_sec=dedup_window_sec,
        )
        if existing:
            db.add_event(
                "submit_deduplicated",
                f"Ignored duplicate submit for {existing['id']}: {title}",
                task_id=existing["id"],
            )
            return {**existing, "_deduplicated": True}

        task = db.create_task(
            title=title,
            repo=repo,
            description=description,
            attachments=attachments,
            dedup_key=dedup_key,
            priority=prio,
        )

    # Snapshot attachments and any referenced predecessor task deliverables into this task's own refs/ dir
    # so predecessor tasks can be deleted freely at any time without breaking this task.
    snapshot_task_references(
        cfg,
        db,
        task["id"],
        title=title,
        description=description,
        attachments=attachments,
        ref_tasks=ref_tasks,
    )
    task = db.get_task(task["id"]) or task

    if plan_file:
        with plan_file.open("r", encoding="utf-8") as fh:
            plan_data = json.load(fh)
        apply_plan(cfg, db, task["id"], plan_data)
        if auto_dispatch:
            dispatch_ready(cfg, db, herdr, task_id=task["id"])
        return db.get_task(task["id"]) or task

    effective_mode = mode or ("coordinator" if send_to_coordinator else "planner")

    if effective_mode == "planner":
        if async_planner:
            task_copy = dict(task)

            def _bg_spawn() -> None:
                try:
                    with FleetDB(cfg.db_path) as bg_db:
                        spawn_planner(cfg, bg_db, herdr, task_copy, planner_profile=planner_profile)
                except Exception as exc:
                    try:
                        with FleetDB(cfg.db_path) as bg_db:
                            bg_db.add_event(
                                "planner_error",
                                f"Failed to start planner for {task_copy['id']}: {exc}",
                                task_id=task_copy["id"],
                            )
                    except Exception:
                        pass

            threading.Thread(target=_bg_spawn, daemon=True).start()
        else:
            spawn_planner(cfg, db, herdr, task, planner_profile=planner_profile)
    elif effective_mode == "coordinator":
        coord = ensure_coordinator(cfg, herdr, focus=False)
        ctx_bundle = build_planner_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            title=task["title"],
            description=task["description"],
        )
        brief_path = _write_brief(
            cfg,
            f"{task['id']}-intake.md",
            build_task_intake_prompt(task, cfg, context_block=ctx_bundle["markdown"]),
        )
        _deliver_brief(herdr, coord["agent_name"], brief_path, f"请读取并拆解新任务 {task['id']}", settle_sec=0.0)
        db.add_event("sent_to_coordinator", f"Prompted {coord['agent_name']} to decompose {task['id']}", task_id=task["id"])

    return db.get_task(task["id"]) or task


def dispatch_mounted_repair_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    agent_id: str,
    note: str = "",
    repo: str = "",
    priority: int | str = 1,
    profile_name: str = "",
    async_launch: bool = False,
    focus: bool = False,
) -> dict[str, Any]:
    """Create a lightweight single-agent direct-repair task for a mounted agent anomaly."""
    spec = build_mounted_repair_task_spec(
        db,
        agent_id,
        note=note,
        repo=repo,
        priority=priority,
        available_repos=list(cfg.repos.keys()),
    )
    aid = spec["agent_id"]
    agent = spec["agent"]
    agent_name = str(agent.get("name") or aid)
    agent_source = str(agent.get("source") or "external")

    chosen_repo = str(spec["repo"] or "CROSS").strip()
    repo_cfg = cfg.repos.get(chosen_repo)
    if repo_cfg is None and agent_source == "builtin":
        for cand_repo in ("D-fleet", "herdr-fleet"):
            if cand_repo in cfg.repos:
                chosen_repo = cand_repo
                repo_cfg = cfg.repos[cand_repo]
                break

    preferred_profile = str(profile_name or "").strip()
    if not preferred_profile or preferred_profile not in cfg.profiles:
        for cand_prof in (
            cfg.simple_planner_profile,
            cfg.coordinator_profile,
            cfg.planner_profile,
            cfg.reviewer_profile,
        ):
            if cand_prof and cand_prof in cfg.profiles:
                preferred_profile = cand_prof
                break
    if not preferred_profile or preferred_profile not in cfg.profiles:
        preferred_profile = next(iter(cfg.profiles.keys()))

    active_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    for s in db.list_subtasks():
        if s["status"] in ("running", "blocked", "verifying"):
            ap = s.get("assigned_profile") or s["profile"]
            active_counts[ap] = active_counts.get(ap, 0) + 1
            p_cfg = cfg.profiles.get(ap)
            if p_cfg and p_cfg.auth_pool:
                pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    resolved_profile = _resolve_profile_slot(
        cfg,
        preferred_profile,
        active_counts,
        cfg.max_active_agents,
        pool_counts=pool_counts,
        pool_states=db.get_pool_states(),
        profile_usage=db.get_profile_usage(),
    )
    eff_profile_name = resolved_profile or preferred_profile
    profile = cfg.profiles[eff_profile_name]

    task = db.create_task(
        spec["title"],
        chosen_repo,
        description=spec["description"],
        priority=spec["priority"],
    )
    task_id = task["id"]
    sid = f"{task_id}-s1"
    short_sid = "s1"
    branch = f"fleet/{task_id.lower()}-{short_sid}"
    integ_branch = make_integration_branch(task_id)
    agent_handle = make_agent_name(task_id, short_sid, profile.label)

    db.upsert_subtask(
        sid,
        task_id,
        f"直修挂载异常：{agent_name}",
        chosen_repo,
        base_branch=repo_cfg.default_base if repo_cfg else "main",
        write_scope=["*"],
        depends_on=[],
        profile=eff_profile_name,
        prompt=spec["description"],
        subtask_kind="task",
        qa_status="skipped",
    )
    db.update_subtask(
        sid,
        status="running",
        herdr_status="working",
        assigned_profile=eff_profile_name,
        agent_name=agent_handle,
        agent_kind=profile.kind,
        started_at=utc_now(),
    )
    db.update_task(task_id, status="running")
    db.add_event(
        "mounted_repair_dispatched",
        f"已为异常挂载 Agent {aid} 派发 AI 直修任务 {task_id}（跳过拆解与 QA）",
        task_id=task_id,
        subtask_id=sid,
    )

    def _spawn_direct_worker(spawn_db: FleetDB) -> dict[str, Any]:
        use_worktree = bool(repo_cfg and repo_cfg.path.exists() and (repo_cfg.path / ".git").exists())
        if use_worktree and repo_cfg is not None:
            wt_path = cfg.worktree_root / task_id / short_sid
            repair_sync = sync_base_branch(repo_cfg.path, repo_cfg.default_base)
            create_worktree(
                repo_path=repo_cfg.path,
                worktree_path=wt_path,
                branch=branch,
                base_ref=str(repair_sync.get("base_ref") or repo_cfg.default_base),
            )
        elif repo_cfg and repo_cfg.path.exists():
            wt_path = repo_cfg.path
        elif agent_source == "builtin":
            wt_path = Path(__file__).resolve().parent.parent
        else:
            wt_path = Path.home()

        env = {
            **(repo_cfg.env if repo_cfg else {}),
            **profile.env,
            "HERDR_FLEET_ROLE": "mounted_repair",
            "HERDR_FLEET_TASK": task_id,
            "HERDR_FLEET_SUBTASK": sid,
            "HERDR_FLEET_MODEL": profile.label,
            "HERDR_FLEET_REPO": chosen_repo,
        }
        ws_label = f"{task_id}-fix-{sanitize_slug(aid, 12)}"
        ws_id, tab_id, pane_id = herdr.workspace_create(
            cwd=wt_path,
            label=ws_label,
            env=env,
            focus=focus,
        )
        spawn_db.update_task(task_id, workspace_id=ws_id)
        spawn_db.update_subtask(
            sid,
            branch=branch if use_worktree else None,
            worktree_path=str(wt_path) if use_worktree else None,
            integration_branch=integ_branch if use_worktree else None,
            pane_id=pane_id,
            tab_id=tab_id,
            workspace_id=ws_id,
            herdr_status="working",
            status="running",
            started_at=utc_now(),
        )
        brief_md = f"# 直修挂载异常：{agent_name}\n\n{spec['description']}\n"
        brief_path = _write_brief(cfg, f"{sid}.md", brief_md)
        try:
            herdr.agent_start(
                name=agent_handle,
                kind=profile.kind,
                pane_id=pane_id,
                agent_args=_build_effective_agent_args(cfg, profile, agent_handle, wt_path),
            )
            herdr.pane_report_metadata(
                pane_id,
                title=f"fix:{aid[:20]}",
                display_agent=profile.label,
                tokens={
                    "task": task_id,
                    "subtask": short_sid,
                    "model": profile.label,
                    "profile": eff_profile_name,
                },
            )
            _deliver_brief(
                herdr,
                agent_handle,
                brief_path,
                f"请立即读取直修简报 {brief_path} 并直接排查修复挂载 Agent {aid}",
            )
            spawn_db.record_dispatch(eff_profile_name, profile.auth_pool)
            spawn_db.add_event(
                "subtask_dispatched",
                f"直修 Agent {agent_handle} ({eff_profile_name}) 已启动处理 {aid}",
                task_id=task_id,
                subtask_id=sid,
            )
            return {
                "workspace_id": ws_id,
                "tab_id": tab_id,
                "pane_id": pane_id,
                "agent_name": agent_handle,
                "profile": eff_profile_name,
            }
        except Exception as exc:
            try:
                herdr.workspace_close(ws_id)
            except Exception:
                pass
            spawn_db.update_subtask(
                sid,
                status="blocked",
                herdr_status="exited",
                pane_id=None,
                tab_id=None,
                summary=f"{STALLED_SUMMARY_PREFIX}直修 Agent 启动失败：{exc}",
            )
            spawn_db.recompute_task_status(task_id)
            spawn_db.add_event(
                "dispatch_error",
                f"直修 Agent {sid} 启动失败：{exc}",
                task_id=task_id,
                subtask_id=sid,
            )
            raise

    spawn_info: dict[str, Any] = {
        "agent_name": agent_handle,
        "profile": eff_profile_name,
        "async": bool(async_launch),
    }
    if async_launch:
        def _bg_launch() -> None:
            try:
                with FleetDB(cfg.db_path) as bg_db:
                    _spawn_direct_worker(bg_db)
            except Exception:
                pass

        threading.Thread(target=_bg_launch, daemon=True).start()
    else:
        spawn_info = _spawn_direct_worker(db)

    fresh_task = db.get_task(task_id) or task
    return {
        "task": fresh_task,
        "task_id": task_id,
        "subtask_id": sid,
        "agent": agent,
        "agent_id": aid,
        "direct_repair": True,
        "planner_skipped": True,
        "qa_skipped": True,
        **spawn_info,
    }


def delete_task_and_resources(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    force: bool = True,
) -> dict[str, Any]:
    """Close a task's Planner/Worker panes & workspaces, remove its worktrees, and delete it from DB."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    subs = db.list_subtasks(task_id)
    closed_tabs: list[str] = []
    closed_workspaces: list[str] = []
    removed_worktrees: list[str] = []
    warnings: list[str] = []

    planner_tab = task.get("planner_tab_id")
    planner_ws = task.get("planner_workspace_id")
    if planner_tab:
        try:
            herdr.tab_close(planner_tab)
            closed_tabs.append(planner_tab)
        except Exception as exc:
            warnings.append(f"close planner tab {planner_tab}: {exc}")

    exec_ws = task.get("workspace_id")
    if exec_ws:
        try:
            herdr.workspace_close(exec_ws)
            closed_workspaces.append(exec_ws)
        except Exception as exc:
            warnings.append(f"close workspace {exec_ws}: {exc}")
        for s in subs:
            if s.get("tab_id") and s.get("workspace_id") and s.get("workspace_id") != exec_ws:
                try:
                    herdr.tab_close(s["tab_id"])
                    closed_tabs.append(s["tab_id"])
                except Exception as exc:
                    warnings.append(f"close tab {s['tab_id']}: {exc}")
    else:
        for s in subs:
            if s.get("tab_id"):
                try:
                    herdr.tab_close(s["tab_id"])
                    closed_tabs.append(s["tab_id"])
                except Exception as exc:
                    warnings.append(f"close tab {s['tab_id']}: {exc}")

    for s in subs:
        wt = s.get("worktree_path")
        if wt and (s["repo"] in cfg.repos or _is_slot_path_for_db(cfg, db, wt)[0]):
            try:
                reclaim_worktree(
                    cfg,
                    db,
                    s["repo"],
                    wt,
                    force=force,
                    last_branch=s.get("branch") or "",
                )
                removed_worktrees.append(wt)
            except Exception as exc:
                warnings.append(f"reclaim worktree {wt}: {exc}")
        # Ensure no DB pool slot remains pinned/leased to a deleted subtask
        orphan_slot = db.get_pool_slot_by_subtask(s["id"])
        if orphan_slot is not None:
            try:
                reclaim_worktree(
                    cfg,
                    db,
                    orphan_slot["repo"],
                    orphan_slot["slot_path"],
                    force=force,
                    last_branch=s.get("branch") or "",
                )
            except Exception as exc:
                warnings.append(f"release pool slot {orphan_slot['slot_id']}: {exc}")
                try:
                    db.mark_slot_broken(orphan_slot["slot_id"])
                except Exception:
                    pass

    # Also remove any temporary _integration merge worktrees for this task (git branches remain intact)
    removed_worktrees.extend(_cleanup_task_integration_worktrees(cfg, task_id, subs))

    # Detach satisfied cross-task dependencies on other tasks pointing to this task's done subtasks
    # so deleting a completed predecessor task never strands downstream tasks in `waiting deps`.
    done_sub_ids = {s["id"] for s in subs if s.get("status") == "done"}
    detached_deps: list[str] = []
    if done_sub_ids:
        for other in db.list_subtasks():
            if other["task_id"] == task_id:
                continue
            orig_deps = list(other.get("depends_on") or [])
            orig_wait = list(other.get("waiting_on") or [])
            new_deps = [d for d in orig_deps if d not in done_sub_ids]
            new_wait = [w for w in orig_wait if w not in done_sub_ids]
            if new_deps != orig_deps or new_wait != orig_wait:
                upd: dict[str, Any] = {"depends_on": new_deps, "waiting_on": new_wait}
                if other.get("status") == "blocked" and orig_wait and not new_wait:
                    upd["status"] = "ready"
                db.update_subtask(other["id"], **upd)
                detached_deps.append(other["id"])

    # Remove only THIS task's own snapshot & archive directories (never touch downstream tasks' copies)
    for own_dir in (cfg.tasks_dir / task_id, cfg.archives_dir / task_id):
        if own_dir.exists():
            try:
                shutil.rmtree(own_dir, ignore_errors=True)
            except Exception:
                pass

    db.delete_task(task_id)

    if planner_ws:
        still_using = any(
            t.get("planner_workspace_id") == planner_ws and t.get("planner_tab_id")
            for t in db.list_tasks(include_done=False)
        )
        if not still_using:
            try:
                herdr.workspace_close(planner_ws)
                closed_workspaces.append(planner_ws)
            except Exception:
                pass

    return {
        "deleted_task": task_id,
        "title": task["title"],
        "closed_tabs": closed_tabs,
        "closed_workspaces": closed_workspaces,
        "removed_worktrees": removed_worktrees,
        "warnings": warnings,
    }


_ARCHIVE_DOC_EXTS = {
    ".md",
    ".txt",
    ".pdf",
    ".rst",
    ".json",
    ".yaml",
    ".yml",
    ".toml",
    ".csv",
    ".html",
    ".svg",
    ".png",
    ".jpg",
    ".jpeg",
    ".webp",
}


def _path_size_bytes(path: Path) -> int:
    try:
        if path.is_symlink():
            return 0
        if path.is_file():
            return path.stat().st_size
        if path.is_dir():
            total = 0
            for root, _dirs, files in os.walk(path, followlinks=False):
                for fn in files:
                    fp = Path(root) / fn
                    try:
                        if not fp.is_symlink():
                            total += fp.stat().st_size
                    except OSError:
                        pass
            return total
    except OSError:
        pass
    return 0


def _format_bytes_human(num_bytes: int) -> str:
    n = max(0, int(num_bytes))
    if n < 1024:
        return f"{n} B"
    for unit in ("KB", "MB", "GB", "TB"):
        n_f = n / 1024.0
        if n_f < 1024.0 or unit == "TB":
            return f"{n_f:.1f} {unit}" if n_f >= 10 else f"{n_f:.2f} {unit}"
        n = int(n_f)
    return f"{num_bytes} B"


def _is_task_prefixed_name(name: str, task_id: str) -> bool:
    low = name.lower()
    tid_low = task_id.lower()
    if low == tid_low:
        return True
    if low.startswith(tid_low):
        nxt = low[len(tid_low)]
        return nxt in ("-", "_", ".")
    return False


def archive_task_and_release_space(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    force: bool = False,
) -> dict[str, Any]:
    """Archive a no-code-change task: keep ONLY its document deliverables under archives/<task_id>/
    and release all Herdr terminals, worktrees, temporary git branches, ~/.local state clutter,
    and repo-local temporary files for this task.
    """
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    subs = db.list_subtasks(task_id)
    archive_dir = cfg.archives_dir / task_id
    if task.get("status") == "archived":
        kept_existing = [str(p) for p in sorted(archive_dir.rglob("*")) if p.is_file()] if archive_dir.exists() else []
        return {
            "archived_task": task_id,
            "title": task["title"],
            "already_archived": True,
            "archive_dir": str(archive_dir),
            "kept_docs": kept_existing,
            "kept_count": len(kept_existing),
            "freed_bytes": 0,
            "freed_human": "0 B",
            "closed_tabs": [],
            "closed_workspaces": [],
            "removed_worktrees": [],
            "removed_branches": [],
            "removed_local_paths": [],
            "warnings": [],
        }

    if not force:
        if task.get("status") not in ("done", "archiving"):
            raise ValueError(f"仅支持归档已完成的无代码改动任务（当前状态：{task.get('status')}）")
        core_subs = [s for s in subs if s.get("subtask_kind", "task") == "task"]
        if core_subs:
            delivery = summarize_task_repo_delivery(
                cfg.repos,
                task_id,
                subs,
                task_created_at=str(task.get("created_at") or ""),
            )
            unpushed = list(delivery.get("unpushed_repos") or [])
            if unpushed:
                raise ValueError(
                    f"任务 {task_id} 在仓库 {', '.join(unpushed)} 仍有未合入代码改动，暂不支持归档（如需强制归档请传 --force）"
                )

    archive_dir.mkdir(parents=True, exist_ok=True)
    kept_docs: list[str] = []
    seen_src: set[Path] = set()
    seen_dest_names: set[str] = set()
    warnings: list[str] = []

    def _copy_doc_file(src: Path, subdir: str = "docs") -> str | None:
        if not src.is_file():
            return None
        if src.suffix.lower() not in _ARCHIVE_DOC_EXTS:
            return None
        try:
            res = src.resolve()
            if res in seen_src:
                return None
            if src.stat().st_size > _MAX_REF_FILE_BYTES:
                return None
            dst = _unique_dest_path(archive_dir / subdir, src.name)
            shutil.copy2(src, dst)
            seen_src.add(res)
            kept_docs.append(str(dst))
            seen_dest_names.add(dst.name.lower())
            return str(dst)
        except Exception as exc:
            warnings.append(f"copy doc {src}: {exc}")
            return None

    # 1. Preserve SUMMARY.md synthesizing the task & all subtask conclusions
    summary_lines = [
        f"# 归档任务文档摘要：{task_id} — {task.get('title') or ''}",
        f"- 仓库范围：`{task.get('repo') or ''}` | 创建时间：`{task.get('created_at') or ''}` | 归档时间：`{utc_now()}`",
        "",
        "## 原始需求与背景",
        str(task.get("description") or "").strip() or "（无）",
        "",
        "## 子任务与对话结论",
    ]
    for s in subs:
        kind = s.get("subtask_kind", "task")
        kind_tag = "" if kind == "task" else f" [{kind}]"
        summary_lines.append(
            f"- `{s['id']}`{kind_tag} ({s['repo']} | {s['status']}): {s.get('summary') or s.get('title') or ''}"
        )
    summary_path = archive_dir / "SUMMARY.md"
    summary_path.write_text("\n".join(summary_lines).strip() + "\n", encoding="utf-8")
    kept_docs.append(str(summary_path))
    seen_src.add(summary_path.resolve())

    # 2. Preserve matching reports from state_dir/reports/<task_id>*
    if cfg.reports_dir.exists():
        for rep_file in sorted(cfg.reports_dir.glob(f"{task_id}*")):
            if rep_file.is_file() and _is_task_prefixed_name(rep_file.name, task_id):
                _copy_doc_file(rep_file, subdir="reports")

    # 3. Preserve subtask declared document artifacts & remap their DB artifact paths to archive_dir
    remapped_sub_artifacts: dict[str, list[str]] = {}
    tid_integ_branches: set[tuple[str, str]] = set()
    for s in subs:
        repo_name = str(s.get("repo") or "")
        integ_branch = str(s.get("integration_branch") or make_integration_branch(task_id))
        if repo_name in cfg.repos:
            tid_integ_branches.add((repo_name, integ_branch))
        wt_path = Path(s["worktree_path"]) if s.get("worktree_path") else None
        kept_for_sub: list[str] = []
        for raw_art in s.get("artifacts") or []:
            art = str(raw_art).strip()
            if not art or re.fullmatch(r"[0-9a-fA-F]{7,40}", art):
                continue
            ap = Path(art)
            if ap.is_absolute():
                copied = _copy_doc_file(ap, subdir="docs")
                if copied:
                    kept_for_sub.append(copied)
            else:
                rel = art.lstrip("/")
                if ".." in Path(rel).parts or Path(rel).suffix.lower() not in _ARCHIVE_DOC_EXTS:
                    continue
                local_cand = (wt_path / rel) if wt_path else None
                if local_cand and local_cand.is_file():
                    copied = _copy_doc_file(local_cand, subdir="docs")
                    if copied:
                        kept_for_sub.append(copied)
                        continue
                if repo_name in cfg.repos and cfg.repos[repo_name].path.exists():
                    proc = subprocess.run(
                        ["git", "-C", str(cfg.repos[repo_name].path), "show", f"{integ_branch}:{rel}"],
                        capture_output=True,
                        timeout=5.0,
                    )
                    if proc.returncode == 0 and len(proc.stdout) <= _MAX_REF_FILE_BYTES:
                        dst = _unique_dest_path(archive_dir / "docs", Path(rel).name)
                        dst.write_bytes(proc.stdout)
                        kept_docs.append(str(dst))
                        kept_for_sub.append(str(dst))
        remapped_sub_artifacts[s["id"]] = kept_for_sub

    # 4. Also extract any doc files committed on the task's integration branch before removing branches
    for repo_name, integ_branch in sorted(tid_integ_branches):
        repo_cfg = cfg.repos.get(repo_name)
        if not repo_cfg or not repo_cfg.path.exists():
            continue
        chk = subprocess.run(
            ["git", "-C", str(repo_cfg.path), "rev-parse", "--verify", "--quiet", integ_branch],
            capture_output=True,
            timeout=5.0,
        )
        if chk.returncode != 0:
            continue
        base_ref = repo_cfg.default_base
        diff_proc = subprocess.run(
            ["git", "-C", str(repo_cfg.path), "diff", "--name-only", f"{base_ref}..{integ_branch}"],
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        if diff_proc.returncode == 0:
            for ln in (diff_proc.stdout or "").splitlines():
                rel = ln.strip()
                if not rel or Path(rel).suffix.lower() not in _ARCHIVE_DOC_EXTS:
                    continue
                if Path(rel).name.lower() in seen_dest_names:
                    continue
                show_p = subprocess.run(
                    ["git", "-C", str(repo_cfg.path), "show", f"{integ_branch}:{rel}"],
                    capture_output=True,
                    timeout=5.0,
                )
                if show_p.returncode == 0 and len(show_p.stdout) <= _MAX_REF_FILE_BYTES:
                    dst = _unique_dest_path(archive_dir / "docs", Path(rel).name)
                    dst.write_bytes(show_p.stdout)
                    kept_docs.append(str(dst))
                    seen_dest_names.add(dst.name.lower())

    # 5. Close Herdr tabs & workspaces belonging to this task
    closed_tabs: list[str] = []
    closed_workspaces: list[str] = []
    planner_tab = task.get("planner_tab_id")
    planner_ws = task.get("planner_workspace_id")
    if planner_tab:
        try:
            herdr.tab_close(planner_tab)
            closed_tabs.append(planner_tab)
        except Exception as exc:
            warnings.append(f"close planner tab {planner_tab}: {exc}")

    exec_ws = task.get("workspace_id")
    if exec_ws:
        try:
            herdr.workspace_close(exec_ws)
            closed_workspaces.append(exec_ws)
        except Exception as exc:
            warnings.append(f"close workspace {exec_ws}: {exc}")
        for s in subs:
            if s.get("tab_id") and s.get("workspace_id") and s.get("workspace_id") != exec_ws:
                try:
                    herdr.tab_close(s["tab_id"])
                    closed_tabs.append(s["tab_id"])
                except Exception as exc:
                    warnings.append(f"close tab {s['tab_id']}: {exc}")
    else:
        for s in subs:
            if s.get("tab_id"):
                try:
                    herdr.tab_close(s["tab_id"])
                    closed_tabs.append(s["tab_id"])
                except Exception as exc:
                    warnings.append(f"close tab {s['tab_id']}: {exc}")

    # 6. Reclaim worktrees, pool slots, task worktree root, and _integration worktrees
    freed_bytes = 0
    removed_worktrees: list[str] = []
    for s in subs:
        wt = s.get("worktree_path")
        if wt and (s["repo"] in cfg.repos or _is_slot_path_for_db(cfg, db, wt)[0]):
            wt_p = Path(wt)
            is_pool = _is_slot_path_for_db(cfg, db, wt)[0]
            if not is_pool and wt_p.exists():
                freed_bytes += _path_size_bytes(wt_p)
            try:
                reclaim_worktree(
                    cfg,
                    db,
                    s["repo"],
                    wt,
                    force=True,
                    last_branch=s.get("branch") or "",
                )
                removed_worktrees.append(wt)
            except Exception as exc:
                warnings.append(f"reclaim worktree {wt}: {exc}")
        orphan_slot = db.get_pool_slot_by_subtask(s["id"])
        if orphan_slot is not None:
            try:
                reclaim_worktree(
                    cfg,
                    db,
                    orphan_slot["repo"],
                    orphan_slot["slot_path"],
                    force=True,
                    last_branch=s.get("branch") or "",
                )
            except Exception as exc:
                warnings.append(f"release pool slot {orphan_slot['slot_id']}: {exc}")

    # Remove entire <worktree_root>/<task_id> directory if anything remains
    task_wt_root = cfg.worktree_root / task_id
    if task_wt_root.exists():
        freed_bytes += _path_size_bytes(task_wt_root)
        try:
            shutil.rmtree(task_wt_root, ignore_errors=True)
            removed_worktrees.append(str(task_wt_root))
        except Exception as exc:
            warnings.append(f"remove task worktree root {task_wt_root}: {exc}")

    # Remove any _integration worktrees for this task (measure before cleanup)
    integ_base = cfg.worktree_root / "_integration"
    if integ_base.exists():
        tid_slug = sanitize_slug(make_integration_branch(task_id), 32)
        for repo_dir in integ_base.iterdir():
            if not repo_dir.is_dir():
                continue
            cand = repo_dir / tid_slug
            if cand.exists():
                freed_bytes += _path_size_bytes(cand)
    removed_worktrees.extend(_cleanup_task_integration_worktrees(cfg, task_id, subs))

    # 7. Delete temporary local git branches (fleet/<tid>-*) across repos
    removed_branches: list[str] = []
    branch_prefix = f"fleet/{task_id.lower()}-"
    touched_repos = {s["repo"] for s in subs if s.get("repo") in cfg.repos}
    if task.get("repo") in cfg.repos:
        touched_repos.add(task["repo"])
    for rname in sorted(touched_repos):
        rpath = cfg.repos[rname].path
        if not rpath.exists():
            continue
        br_proc = subprocess.run(
            ["git", "-C", str(rpath), "for-each-ref", "--format=%(refname:short)", "refs/heads"],
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        if br_proc.returncode == 0:
            for br in (br_proc.stdout or "").splitlines():
                br = br.strip()
                if not br.startswith(branch_prefix):
                    continue
                del_p = subprocess.run(
                    ["git", "-C", str(rpath), "branch", "-D", br],
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                )
                if del_p.returncode == 0:
                    removed_branches.append(f"{rname}:{br}")

    # 8. Release ~/.local/state/herdr-fleet/ & repo-local temporary files for this task
    removed_local_paths: list[str] = []

    def _remove_local_target(p: Path) -> None:
        nonlocal freed_bytes
        if not p.exists():
            return
        try:
            if p.resolve().is_relative_to(archive_dir.resolve()):
                return
        except Exception:
            pass
        sz = _path_size_bytes(p)
        try:
            if p.is_dir() and not p.is_symlink():
                shutil.rmtree(p, ignore_errors=True)
            else:
                p.unlink(missing_ok=True)
            freed_bytes += sz
            removed_local_paths.append(str(p))
        except Exception as exc:
            warnings.append(f"remove {p}: {exc}")

    # 8a. Task snapshot directory (~/.local/state/herdr-fleet/tasks/<task_id>)
    _remove_local_target(cfg.tasks_dir / task_id)

    # 8b. Task-prefixed files/dirs in briefs, plans, reports, artifacts, exports
    for bucket_dir in (
        cfg.briefs_dir,
        cfg.plans_dir,
        cfg.reports_dir,
        cfg.artifacts_dir,
        cfg.state_dir / "exports",
    ):
        if not bucket_dir.exists():
            continue
        for entry in list(bucket_dir.iterdir()):
            if _is_task_prefixed_name(entry.name, task_id):
                _remove_local_target(entry)

    # 8c. Any stray task-prefixed scratch dirs directly under state_dir (e.g. t037_verify)
    if cfg.state_dir.exists():
        for entry in list(cfg.state_dir.iterdir()):
            if entry.name in ("archives", "tasks", "briefs", "plans", "reports", "artifacts", "attachments", "backups", "locks", "exports"):
                continue
            if _is_task_prefixed_name(entry.name, task_id):
                _remove_local_target(entry)

    # 8d. Unshared uploaded attachments under state_dir/attachments/ owned only by this task
    other_att_paths: set[str] = set()
    for ot in db.list_tasks(include_done=True):
        if ot["id"] == task_id:
            continue
        for oa in ot.get("attachments") or []:
            other_att_paths.add(str(oa))
    att_root = cfg.state_dir / "attachments"
    for raw_a in task.get("attachments") or []:
        ap = Path(str(raw_a).strip())
        if str(ap) in other_att_paths:
            continue
        try:
            if att_root.exists() and ap.exists() and ap.resolve().is_relative_to(att_root.resolve()):
                _remove_local_target(ap)
                if ap.parent != att_root and ap.parent.exists() and not any(ap.parent.iterdir()):
                    ap.parent.rmdir()
        except Exception:
            pass

    # 8e. Task-prefixed temporary files/dirs under <repo>/local/
    for repo_cfg in cfg.repos.values():
        local_dir = repo_cfg.path / "local"
        if not local_dir.is_dir():
            continue
        for entry in list(local_dir.iterdir()):
            if _is_task_prefixed_name(entry.name, task_id):
                _remove_local_target(entry)

    # 9. Update DB records cleanly to archived state
    for s in subs:
        db.update_subtask(
            s["id"],
            worktree_path=None,
            branch=None,
            integration_branch=None,
            pane_id=None,
            tab_id=None,
            agent_name=None,
            workspace_id=None,
            herdr_status="archived",
            artifacts=remapped_sub_artifacts.get(s["id"], []),
            status="done" if s.get("status") not in ("done", "dismissed") else s.get("status"),
        )
    db.update_task(
        task_id,
        status="archived",
        workspace_id=None,
        planner_agent_name=None,
        planner_pane_id=None,
        planner_tab_id=None,
        planner_workspace_id=None,
        attachments=[],
    )

    if planner_ws:
        still_using = any(
            t.get("planner_workspace_id") == planner_ws and t.get("planner_tab_id")
            for t in db.list_tasks(include_done=False)
        )
        if not still_using:
            try:
                herdr.workspace_close(planner_ws)
                closed_workspaces.append(planner_ws)
            except Exception:
                pass

    freed_human = _format_bytes_human(freed_bytes)
    db.add_event(
        "task_archived",
        f"Archived {task_id}: kept {len(kept_docs)} doc(s) in {archive_dir}, freed {freed_human}",
        task_id=task_id,
    )
    invalidate_repo_changes_cache(task_id)

    return {
        "archived_task": task_id,
        "title": task["title"],
        "already_archived": False,
        "archive_dir": str(archive_dir),
        "kept_docs": kept_docs,
        "kept_count": len(kept_docs),
        "freed_bytes": freed_bytes,
        "freed_human": freed_human,
        "closed_tabs": closed_tabs,
        "closed_workspaces": closed_workspaces,
        "removed_worktrees": removed_worktrees,
        "removed_branches": removed_branches,
        "removed_local_paths": removed_local_paths,
        "warnings": warnings,
    }


def pause_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
) -> dict[str, Any]:
    """Pause an in-progress task: close running agents/planner tabs while preserving all worktrees & edits."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")
    if task["status"] in ("done", "cancelled"):
        raise ValueError(f"Task {task_id} is already {task['status']} and cannot be paused")
    if task["status"] == "paused":
        return {
            "task_id": task_id,
            "status": "paused",
            "already_paused": True,
            "paused_subtasks": [],
            "closed_tabs": [],
            "closed_planner": False,
        }

    # Mark paused first so background auto-dispatch skips this task immediately
    db.update_task(task_id, status="paused")

    closed_tabs: list[str] = []
    paused_subtasks: list[str] = []
    closed_planner = False
    warnings: list[str] = []

    planner_tab = task.get("planner_tab_id")
    planner_ws = task.get("planner_workspace_id")
    if planner_tab:
        try:
            herdr.tab_close(planner_tab)
            closed_tabs.append(planner_tab)
            closed_planner = True
        except Exception as exc:
            warnings.append(f"close planner tab {planner_tab}: {exc}")
        db.update_task(
            task_id,
            planner_agent_name=None,
            planner_pane_id=None,
            planner_tab_id=None,
            planner_workspace_id=None,
        )
        if planner_ws:
            still_using = any(
                t.get("planner_workspace_id") == planner_ws and t.get("planner_tab_id")
                for t in db.list_tasks(include_done=False)
            )
            if not still_using:
                try:
                    herdr.workspace_close(planner_ws)
                except Exception:
                    pass

    subs = db.list_subtasks(task_id)
    for s in subs:
        if s.get("subtask_kind", "task") != "task":
            continue
        if s["status"] not in ("running", "blocked", "verifying"):
            continue
        tab_id = s.get("tab_id")
        if tab_id:
            try:
                herdr.tab_close(tab_id)
                closed_tabs.append(tab_id)
            except Exception as exc:
                warnings.append(f"close tab {tab_id} ({s['id']}): {exc}")
        pinned_slot = db.pin_paused_slot(s["id"])
        if pinned_slot is not None:
            db.add_event(
                "pool_slot_pinned",
                f"Pinned pool slot {pinned_slot['slot_id']} for paused {s['id']} ({pinned_slot['slot_path']})",
                task_id=task_id,
                subtask_id=s["id"],
            )
        db.update_subtask(
            s["id"],
            status="paused",
            herdr_status="paused",
            pane_id=None,
            tab_id=None,
            agent_name=None,
            agent_kind=None,
            waiting_on=[],
        )
        paused_subtasks.append(s["id"])

    db.add_event(
        "task_paused",
        f"Paused task {task_id} (paused_subtasks={len(paused_subtasks)}, closed_planner={closed_planner}; worktrees preserved)",
        task_id=task_id,
    )
    return {
        "task_id": task_id,
        "status": "paused",
        "already_paused": False,
        "paused_subtasks": paused_subtasks,
        "closed_tabs": closed_tabs,
        "closed_planner": closed_planner,
        "warnings": warnings,
    }


def resume_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    auto_dispatch: bool = True,
    async_dispatch: bool = False,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Resume a paused task, restoring paused subtasks into their preserved worktrees and re-dispatching."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")
    if task["status"] in ("done", "cancelled"):
        raise ValueError(f"Task {task_id} is already {task['status']} and cannot be resumed")
    if task["status"] != "paused":
        return {
            "task_id": task_id,
            "status": task["status"],
            "already_running": True,
            "resumed_subtasks": [],
        }

    subs = db.list_subtasks(task_id)
    core_subs = [s for s in subs if s.get("subtask_kind", "task") == "task"]
    resumed_subtasks: list[str] = []

    resume_marker = "## [任务已从暂停恢复]"
    for s in core_subs:
        if s["status"] != "paused":
            continue
        wt = s.get("worktree_path") or ""
        new_prompt = s.get("prompt") or ""
        if wt and Path(wt).exists() and resume_marker not in new_prompt:
            new_prompt = (
                new_prompt
                + f"\n\n{resume_marker}\n"
                + f"- 本子任务此前被用户手动暂停，现已恢复执行。\n"
                + f"- 你的隔离 worktree（`{wt}`）已完整保留暂停前的全部提交与未提交改动，请先运行 `git status` 和 `git log --oneline -n 5` 核查现有进度，复用已有成果继续完成剩余工作、验收测试、`git commit` 并执行 `herdr-fleet report {s['id']} --status done ...`。\n"
            )
        upd: dict[str, Any] = {
            "status": "pending",
            "herdr_status": "unassigned",
            "pane_id": None,
            "tab_id": None,
            "agent_name": None,
            "agent_kind": None,
            "prompt": new_prompt,
        }
        if str(s.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
            upd["summary"] = ""
        db.update_subtask(s["id"], **upd)
        resumed_subtasks.append(s["id"])

    if not core_subs:
        db.update_task(task_id, status="planning")
        new_status = "planning"
    else:
        db.update_task(task_id, status="queued")
        new_status = db.recompute_task_status(task_id)

    db.add_event(
        "task_resumed",
        f"Resumed task {task_id} -> {new_status} (resumed_subtasks={len(resumed_subtasks)})",
        task_id=task_id,
    )

    dispatched: Any = None
    if auto_dispatch:
        if async_dispatch:
            tid_copy = task_id
            status_copy = new_status

            def _bg_resume() -> None:
                try:
                    with FleetDB(cfg.db_path) as bg_db:
                        if status_copy == "planning":
                            t_now = bg_db.get_task(tid_copy)
                            if t_now and t_now["status"] == "planning":
                                spawn_planner(cfg, bg_db, herdr, t_now, resource_probe_fn=resource_probe_fn)
                        else:
                            dispatch_ready(cfg, bg_db, herdr, task_id=tid_copy, resource_probe_fn=resource_probe_fn)
                except Exception as exc:
                    try:
                        with FleetDB(cfg.db_path) as bg_db:
                            bg_db.add_event(
                                "resume_dispatch_error",
                                f"Failed to auto-dispatch resumed {tid_copy}: {exc}",
                                task_id=tid_copy,
                            )
                    except Exception:
                        pass

            threading.Thread(target=_bg_resume, daemon=True).start()
        else:
            if new_status == "planning":
                t_now = db.get_task(task_id)
                if t_now:
                    dispatched = spawn_planner(cfg, db, herdr, t_now, resource_probe_fn=resource_probe_fn)
            else:
                dispatched = dispatch_ready(
                    cfg, db, herdr, task_id=task_id, resource_probe_fn=resource_probe_fn
                )

    return {
        "task_id": task_id,
        "status": (db.get_task(task_id) or {}).get("status") or new_status,
        "already_running": False,
        "resumed_subtasks": resumed_subtasks,
        "dispatched": dispatched,
    }


def set_task_priority(
    db: FleetDB,
    task_id: str,
    priority: int | str,
) -> dict[str, Any]:
    """Update a task's scheduling priority (P0..P3, lower number = higher priority)."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")
    old_prio = int(task.get("priority", 2))
    new_prio = normalize_priority(priority)
    if new_prio != old_prio:
        db.update_task(task_id, priority=new_prio)
        db.add_event(
            "task_priority_changed",
            f"Changed priority of {task_id} from P{old_prio} to P{new_prio}",
            task_id=task_id,
        )
    updated = db.get_task(task_id) or task
    return {
        "task_id": task_id,
        "old_priority": old_prio,
        "priority": new_prio,
        "priority_label": f"P{new_prio}",
        "task": updated,
    }


def resolve_live_target(
    db: FleetDB,
    herdr: HerdrClient,
    raw_target: str,
) -> tuple[str, str]:
    """Resolve an agent name, pane_id, subtask_id, or task_id into (target_name_or_pane, pane_id)."""
    ref = str(raw_target or "").strip()
    if not ref:
        raise ValueError("Target is required (agent name, pane_id, subtask_id, or task_id)")

    snap = herdr.snapshot()
    live_agents = snap.get("agents") or []
    live_by_name = {str(a.get("name") or ""): str(a.get("pane_id") or "") for a in live_agents if a.get("name")}
    live_by_pane = {str(a.get("pane_id") or ""): str(a.get("name") or a.get("pane_id") or "") for a in live_agents if a.get("pane_id")}

    # 1. Direct agent name or pane_id match
    if ref in live_by_name:
        return ref, live_by_name[ref]
    if ref in live_by_pane:
        return live_by_pane[ref], ref

    # 2. Subtask ID match
    sub = db.get_subtask(ref)
    if sub:
        aname = str(sub.get("agent_name") or "")
        pid = str(sub.get("pane_id") or "")
        if aname and aname in live_by_name:
            return aname, live_by_name[aname]
        if pid and pid in live_by_pane:
            return live_by_pane[pid], pid
        raise ValueError(f"Subtask {ref} has no live Herdr agent right now")

    # 3. Task ID match -> prefer active derived followup chat, else sole live agent of that task
    task = db.get_task(ref)
    if task:
        t_subs = db.list_subtasks(ref)
        live_followups = [
            s for s in t_subs
            if s.get("subtask_kind") == "followup"
            and s.get("status") not in ("done", "failed")
            and ((s.get("agent_name") in live_by_name) or (s.get("pane_id") in live_by_pane))
        ]
        if live_followups:
            fw = live_followups[0]
            aname = str(fw.get("agent_name") or "")
            pid = str(fw.get("pane_id") or "")
            return (aname or pid), (live_by_name.get(aname) or pid)

        live_subs = [
            s for s in t_subs
            if (s.get("agent_name") in live_by_name) or (s.get("pane_id") in live_by_pane)
        ]
        if len(live_subs) == 1:
            s0 = live_subs[0]
            aname = str(s0.get("agent_name") or "")
            pid = str(s0.get("pane_id") or "")
            return (aname or pid), (live_by_name.get(aname) or pid)
        if len(live_subs) > 1:
            opts = ", ".join(f"{s['id']}({s.get('agent_name') or s.get('pane_id')})" for s in live_subs)
            raise ValueError(f"Task {ref} has multiple live agents; specify one explicitly: {opts}")

        p_name = str(task.get("planner_agent_name") or "")
        p_pane = str(task.get("planner_pane_id") or "")
        if p_name and p_name in live_by_name:
            return p_name, live_by_name[p_name]
        if p_pane and p_pane in live_by_pane:
            return live_by_pane[p_pane], p_pane
        raise ValueError(f"Task {ref} has no live agent right now (start a derived chat first with `herdr-fleet followup {ref}`)")

    # Fallback: pass through to Herdr directly (e.g. unmanaged agent name)
    return ref, ""


def read_agent_output(
    db: FleetDB,
    herdr: HerdrClient,
    raw_target: str,
    *,
    lines: int = 60,
) -> dict[str, Any]:
    """Read recent terminal output from a live agent/subtask/task pane."""
    target_name, pane_id = resolve_live_target(db, herdr, raw_target)
    if not pane_id:
        raise ValueError(f"Could not resolve live pane_id for target '{raw_target}'")
    clamped_lines = max(5, min(int(lines or 60), 300))
    text = herdr.pane_read(pane_id, lines=clamped_lines)
    return {
        "target": target_name,
        "pane_id": pane_id,
        "lines": clamped_lines,
        "output": text,
    }


def spawn_followup_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    deliverable_path: str = "",
    deliverable_name: str = "",
    repo_name: str = "",
    git_ref: str = "",
    profile_name: str = "",
    question: str = "",
    attachments: list[str] | None = None,
    focus: bool = True,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Spawn an interactive derived follow-up subagent anchored to a task deliverable."""
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        raise RuntimeError(f"Host resource guard throttled: {', '.join(host_res.reasons)}")

    existing_subs = db.list_subtasks(task_id)
    core_subs = [s for s in existing_subs if s.get("subtask_kind", "task") == "task"]

    # Enforce at most ONE active derived conversation per task: reuse & focus if already live
    snap = herdr.snapshot()
    live_panes = {p["pane_id"] for p in (snap.get("panes") or []) if p.get("pane_id")}
    for s in existing_subs:
        if (
            s.get("subtask_kind") == "followup"
            and s["status"] not in ("done", "failed")
            and s.get("pane_id") in live_panes
            and s.get("agent_name")
        ):
            if focus:
                herdr.agent_focus(s["agent_name"])
            return {
                "subtask_id": s["id"],
                "task_id": task_id,
                "agent_name": s["agent_name"],
                "pane_id": s["pane_id"],
                "tab_id": s.get("tab_id") or "",
                "workspace_id": s.get("workspace_id") or "",
                "profile": s.get("assigned_profile") or s["profile"],
                "deliverable": s["title"],
                "worktree": s.get("worktree_path") or "",
                "reused": True,
            }

    # Resolve target repo: explicit > first subtask's repo > task.repo
    resolved_repo_name = repo_name.strip()
    if not resolved_repo_name or resolved_repo_name not in cfg.repos:
        if task["repo"] in cfg.repos:
            resolved_repo_name = task["repo"]
        else:
            for s in reversed(core_subs):
                if s["repo"] in cfg.repos:
                    resolved_repo_name = s["repo"]
                    break
    repo_cfg = cfg.repos.get(resolved_repo_name) if resolved_repo_name else None

    preferred_profile = profile_name.strip() or cfg.coordinator_profile
    if preferred_profile not in cfg.profiles:
        preferred_profile = cfg.coordinator_profile
    if preferred_profile not in cfg.profiles:
        raise ValueError(f"Unknown model profile: {profile_name.strip() or cfg.coordinator_profile}")

    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    active_statuses = {"running", "blocked", "verifying"}
    profile_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    for s in db.list_subtasks():
        if s["status"] in active_statuses:
            p = s.get("assigned_profile") or s["profile"]
            profile_counts[p] = profile_counts.get(p, 0) + 1
            p_cfg = cfg.profiles.get(p)
            if p_cfg and p_cfg.auth_pool:
                pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    resolved_profile = _resolve_profile_slot(
        cfg,
        preferred_profile,
        profile_counts,
        cfg.max_active_agents,
        pool_counts=pool_counts,
        pool_states=pool_states,
        profile_usage=profile_usage,
    )
    eff_profile_name = resolved_profile or preferred_profile
    profile = cfg.profiles[eff_profile_name]

    sid = db.next_followup_id(task_id)
    short_sid = sid.replace(f"{task_id}-", "", 1)
    is_task_wide = not str(deliverable_path or "").strip()
    doc_label = (
        deliverable_name.strip()
        or (Path(deliverable_path).name if deliverable_path.strip() else task["title"])
    )
    sub_title = f"任务对话: {task['title']}" if is_task_wide else f"衍生对话: {doc_label}"
    branch = f"fleet/{task_id.lower()}-{short_sid}"
    integ_branch = make_integration_branch(task_id)
    agent_name = make_agent_name(task_id, short_sid, profile.label)

    db.upsert_subtask(
        sid,
        task_id,
        sub_title,
        resolved_repo_name or task["repo"],
        base_branch=git_ref or (repo_cfg.default_base if repo_cfg else "main"),
        write_scope=[],
        depends_on=[],
        profile=preferred_profile,
        prompt=question,
        subtask_kind="followup",
    )

    # Prepare isolated worktree inheriting the task's integration branch (if repo exists)
    wt_path: Path
    base_ref = git_ref or (repo_cfg.default_base if repo_cfg else "main")
    resolved_doc_path = deliverable_path
    if repo_cfg and repo_cfg.path.exists():
        wt_path = cfg.worktree_root / task_id / sanitize_slug(short_sid, 24)
        followup_sync = sync_base_branch(repo_cfg.path, repo_cfg.default_base)
        # Prefer task integration branch so all task deliverables exist on disk in the worktree
        integ_check = subprocess.run(
            ["git", "-C", str(repo_cfg.path), "rev-parse", "--verify", "--quiet", integ_branch],
            capture_output=True,
        )
        if integ_check.returncode == 0:
            base_ref = integ_branch
        elif not git_ref:
            base_ref = str(followup_sync.get("base_ref") or base_ref)
        create_worktree(
            repo_path=repo_cfg.path,
            worktree_path=wt_path,
            branch=branch,
            base_ref=base_ref,
        )
        if deliverable_path and not Path(deliverable_path).is_absolute():
            candidate = wt_path / deliverable_path.lstrip("/")
            if candidate.exists():
                resolved_doc_path = str(candidate)
    else:
        wt_path = Path.home()

    env = {
        **(repo_cfg.env if repo_cfg else {}),
        **profile.env,
        "HERDR_FLEET_ROLE": "followup",
        "HERDR_FLEET_TASK": task_id,
        "HERDR_FLEET_SUBTASK": sid,
        "HERDR_FLEET_MODEL": profile.label,
    }

    live_ws_ids = {w["workspace_id"] for w in (snap.get("workspaces") or []) if w.get("workspace_id")}
    ws_id = task.get("workspace_id")
    created_new_ws = False
    tab_label = f"{short_sid}-task" if is_task_wide else f"{short_sid}-{sanitize_slug(doc_label, 10)}"
    if ws_id and ws_id in live_ws_ids:
        tab_id, pane_id = herdr.tab_create(
            workspace_id=ws_id,
            cwd=wt_path,
            label=tab_label,
            env=env,
            focus=focus,
        )
    else:
        ws_label = f"{task_id}-{sanitize_slug(task['title'], 14)}"
        ws_id, tab_id, pane_id = herdr.workspace_create(
            cwd=wt_path,
            label=ws_label,
            env=env,
            focus=focus,
        )
        created_new_ws = True

    prev_task_ws = task.get("workspace_id")
    if created_new_ws:
        db.update_task(task_id, workspace_id=ws_id)
    # Persist live pane/agent binding before slow CLI startup so live polling never shows 0 agents.
    db.update_subtask(
        sid,
        branch=branch if repo_cfg else None,
        worktree_path=str(wt_path) if repo_cfg else None,
        integration_branch=integ_branch if repo_cfg else None,
        assigned_profile=eff_profile_name,
        agent_name=agent_name,
        agent_kind=profile.kind,
        pane_id=pane_id,
        tab_id=tab_id,
        workspace_id=ws_id,
        herdr_status="working",
        status="running",
        summary=f"围绕整个任务 {task_id} 展开对话" if is_task_wide else f"基于 {doc_label} 展开衍生对话",
        started_at=utc_now(),
    )

    try:
        herdr.agent_start(
            name=agent_name,
            kind=profile.kind,
            pane_id=pane_id,
            agent_args=_build_effective_agent_args(cfg, profile, agent_name, wt_path),
        )
        herdr.pane_report_metadata(
            pane_id,
            title=f"{short_sid}: {doc_label[:24]}",
            display_agent=profile.label,
            tokens={
                "task": task_id,
                "subtask": short_sid,
                "model": profile.label,
                "profile": eff_profile_name,
            },
        )
        parent_summaries = []
        for s in core_subs:
            arts = ", ".join((s.get("artifacts") or [])[:5])
            art_note = f" | 产物: {arts}" if arts else ""
            parent_summaries.append(
                f"`{s['id']}` ({s['repo']} | {s['status']}): {s['summary'] or s['title']}{art_note}"
            )

        involved_repos: list[dict[str, str]] = []
        seen_repos: set[str] = set()
        for rname in [*(s["repo"] for s in core_subs), task["repo"], resolved_repo_name]:
            if rname and rname in cfg.repos and rname not in seen_repos:
                seen_repos.add(rname)
                rc = cfg.repos[rname]
                involved_repos.append(
                    {
                        "name": rname,
                        "path": str(rc.path),
                        "integration_branch": integ_branch,
                        "agents_md": rc.agents_md or "",
                    }
                )

        ctx_bundle = build_planner_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            title=task["title"],
            description=task.get("description") or "",
        )
        brief_text = build_followup_prompt(
            task,
            {"id": sid, "branch": branch, "worktree_path": str(wt_path)},
            deliverable_name="" if is_task_wide else doc_label,
            deliverable_path="" if is_task_wide else resolved_doc_path,
            question=question,
            attachments=attachments,
            parent_summaries=parent_summaries,
            repo=repo_cfg,
            task_description=task.get("description") or "",
            task_attachments=task.get("attachments") or [],
            involved_repos=involved_repos,
            cfg=cfg,
            context_block=ctx_bundle["markdown"],
            next_subtask_seq=db.next_subtask_seq(task_id),
        )
        brief_path = _write_brief(cfg, f"{sid}.md", brief_text)
        brief_instruction = (
            f"请读取任务 {task_id} 的全量衍生对话简报并展开讨论"
            if is_task_wide
            else f"请读取并展开任务 {task_id} 的衍生对话简报"
        )
        _deliver_brief(herdr, agent_name, brief_path, brief_instruction)
    except Exception:
        if created_new_ws:
            db.update_task(task_id, workspace_id=prev_task_ws)
        db.update_subtask(
            sid,
            status="failed",
            herdr_status="exited",
            pane_id=None,
            tab_id=None,
            summary="衍生对话 Agent 启动失败",
            finished_at=utc_now(),
        )
        if created_new_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

    if focus:
        try:
            herdr.agent_focus(agent_name)
        except Exception:
            pass

    db.record_dispatch(eff_profile_name, profile.auth_pool)
    db.add_event(
        "followup_started",
        f"Started derived chat {agent_name} ({profile.label}) on {doc_label} in {pane_id}",
        task_id=task_id,
        subtask_id=sid,
    )

    return {
        "subtask_id": sid,
        "task_id": task_id,
        "agent_name": agent_name,
        "pane_id": pane_id,
        "tab_id": tab_id,
        "workspace_id": ws_id,
        "profile": profile.label,
        "deliverable": doc_label,
        "worktree": str(wt_path),
    }


_TEST_REVIEW_SUFFIX_RE = re.compile(r"-tr\d+$")
_QA_DESIGN_SUFFIX_RE = re.compile(r"-qa\d+$")


_PLANNER_NEED_INPUT_RE = re.compile(
    r"(?:请直接回复|请回复|请确认|请补充|请提供|请说明|请拍板|请告知|请选择|缺失上下文|"
    r"需要.{0,8}(?:确认|回复|补充|澄清|决策)|等待.{0,8}(?:回复|确认|用户输入|批准)|"
    r"please\s+(?:reply|confirm|clarify|specify|provide)|which\s+option|need\s+your\s+(?:input|confirmation)|[？?]\s*$)",
    re.IGNORECASE,
)
_PLANNER_SELF_WAIT_RE = re.compile(
    r"(?:正在等待|等待).{0,24}(?:子代理|子\s*agent|subagent|后台|审计返回|调研|并发|结果返回|完成)",
    re.IGNORECASE,
)


def _extract_planner_clean_lines(pane_txt: str) -> list[str]:
    """Return meaningful non-UI lines from the Planner pane output."""
    if not pane_txt:
        return []
    ignore_prefixes = (
        "?",
        "auto ·",
        "shift+tab",
        "ctrl+",
        "esc ",
        "antigravity cli",
        "codex ",
        "claude ",
        "● agent(",
        "● spawned ",
        "● explored ",
        "● ran ",
        "○ thought ",
        "▸ thought ",
        "⎿",
    )
    cleaned_lines: list[str] = []
    for raw_ln in pane_txt.splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        if re.fullmatch(r"[-─═━_~=*·•>❯$%#\s▀▄█▌▐░▒▓]+", ln):
            continue
        if ln.startswith(">") and len(ln) <= 3:
            continue
        lower = ln.lower()
        if any(lower.startswith(p) for p in ignore_prefixes):
            continue
        if "for shortcuts" in lower and "·" in ln:
            continue
        if "subagent(s)" in lower and "·" in ln:
            continue
        if ln.endswith("%") and "@" in ln:
            continue
        if "请立即读取并执行" in ln or ("T0" in ln and "planner.md" in ln):
            continue
        cleaned_lines.append(ln)
    return cleaned_lines


def _detect_planner_need_input(pane_txt: str, max_len: int = 120) -> str:
    """Return a concise prompt snippet ONLY if the Planner explicitly asked the user for input."""
    cleaned = _extract_planner_clean_lines(pane_txt)
    if not cleaned:
        return ""
    recent = cleaned[-10:]
    tail_line = recent[-1]
    # If the trailing statement explicitly says it is waiting on its own subagents/background work,
    # never treat it as waiting for the human user.
    if _PLANNER_SELF_WAIT_RE.search(tail_line):
        return ""
    if not any(_PLANNER_NEED_INPUT_RE.search(ln) for ln in recent):
        return ""
    snippet = tail_line
    if len(snippet) < 28 and len(recent) >= 2:
        snippet = f"{recent[-2]} {snippet}"
    snippet = re.sub(r"\s+", " ", snippet).strip()
    if len(snippet) > max_len:
        snippet = snippet[: max_len - 1] + "…"
    return snippet


def _format_waiting_reason_cn(raw: str) -> str:
    """Translate internal scheduler hold reasons into concise Chinese waiting explanations."""
    txt = str(raw or "").strip()
    if not txt:
        return ""
    if txt == "task paused":
        return ""
    if txt.startswith("write_scope overlaps active "):
        other = txt[len("write_scope overlaps active "):].strip()
        return f"等待 {other} 释放写集"
    if txt.startswith("waiting deps: "):
        deps = txt[len("waiting deps: "):].strip()
        return f"等待 {deps} 完成"
    if txt.startswith("waiting QA test design"):
        if "(" in txt and txt.endswith(")"):
            detail = txt.split("(", 1)[1][:-1].strip()
            if detail and detail not in ("pending", "running"):
                return f"等待独立 QA 设计测试用例（{detail}）"
        return "等待独立 QA 设计测试用例"
    if txt.startswith("waiting QA resolution"):
        if "qa failed" in txt:
            return "等待解决 QA 异常失败"
        return "等待解决 QA 阻塞"
    if txt.startswith("waiting repo pool slot "):
        detail = txt[len("waiting repo pool slot "):].strip()
        return f"等待仓库槽位 {detail}"
    if txt.startswith("auth_pool ") and "in cooldown" in txt:
        return f"等待凭证池冷却恢复（{txt}）"
    if "cap reached" in txt:
        return f"等待并发槽位（{txt}）"
    return f"等待中（{txt}）"


def _resolve_test_review_target_id(sub: dict[str, Any]) -> str:
    prompt = str(sub.get("prompt") or "").strip()
    if prompt.startswith("target="):
        target = prompt.split("target=", 1)[1].splitlines()[0].strip()
        if target:
            return target
    sid = str(sub.get("id") or "")
    stripped = _TEST_REVIEW_SUFFIX_RE.sub("", sid)
    return stripped if stripped != sid else ""


def _parse_qa_design_meta(sub: dict[str, Any]) -> dict[str, Any]:
    """Parse structured mode/target/covered metadata stored on a qa_design auxiliary subtask."""
    mode = str(sub.get("qa_mode") or "").strip()
    target = ""
    covered: list[str] = []
    prompt = str(sub.get("prompt") or "")
    for raw_ln in prompt.splitlines():
        ln = raw_ln.strip()
        if ln.startswith("mode="):
            val = ln.split("=", 1)[1].strip()
            if val:
                mode = val
        elif ln.startswith("target="):
            val = ln.split("=", 1)[1].strip()
            if val:
                target = val
        elif ln.startswith("covered="):
            raw_cov = ln.split("=", 1)[1].strip()
            if raw_cov:
                covered = [x.strip() for x in raw_cov.split(",") if x.strip()]
    if not target:
        sid = str(sub.get("id") or "")
        stripped = _QA_DESIGN_SUFFIX_RE.sub("", sid)
        target = stripped if stripped != sid else str(sub.get("task_id") or "")
    return {"mode": mode, "target": target, "covered": covered}


def _is_stale_aux_alert(
    sub: dict[str, Any],
    task_status_by_id: dict[str, str],
    sub_by_id: dict[str, dict[str, Any]],
) -> bool:
    """Return True if an auxiliary test_review / qa_design alert belongs to an already-finished task/subtask."""
    sub_kind = sub.get("subtask_kind", "task")
    if sub_kind not in ("test_review", "qa_design"):
        return False
    parent_task_status = task_status_by_id.get(sub.get("task_id", ""), "")
    if parent_task_status in ("done", "cancelled", "paused", "deleting", "archived", "archiving"):
        return True
    if sub_kind == "test_review":
        target_id = _resolve_test_review_target_id(sub)
        if target_id:
            target_sub = sub_by_id.get(target_id)
            if target_sub and target_sub.get("status") in ("done", "cancelled", "dismissed"):
                return True
        return False
    # sub_kind == "qa_design"
    meta = _parse_qa_design_meta(sub)
    covered_ids = list(meta.get("covered") or [])
    if not covered_ids:
        target_id = str(meta.get("target") or "")
        if target_id and target_id in sub_by_id:
            covered_ids = [target_id]
    if covered_ids:
        covered_subs = [sub_by_id[cid] for cid in covered_ids if cid in sub_by_id]
        if covered_subs and all(
            cs.get("status") in ("done", "cancelled", "dismissed")
            or cs.get("qa_status") in ("ready", "verified", "skipped")
            for cs in covered_subs
        ):
            return True
    return False


def dismiss_subtask_alert(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    subtask_id: str,
    *,
    reason: str = "",
) -> dict[str, Any]:
    """Dismiss a failed/blocked/dispatch-error subtask alert and safely clean up unshared resources."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    task_id = sub["task_id"]
    prev_status = str(sub.get("status") or "")
    sub_kind = str(sub.get("subtask_kind") or "task")
    note = reason.strip() or "已手动忽略告警"

    # For queued/ready dispatch-error alerts, only clear the alert event without cancelling the subtask
    if prev_status in ("pending", "ready"):
        db.add_event(
            "alert_dismissed",
            f"Dismissed dispatch alert for {subtask_id}: {note}",
            task_id=task_id,
            subtask_id=subtask_id,
        )
        return {
            "subtask_id": subtask_id,
            "task_id": task_id,
            "previous_status": prev_status,
            "status": prev_status,
            "cleared_dispatch_alert": True,
        }

    # Check if tab_id / pane_id is shared with any other non-terminal subtask before closing
    other_subs = [s for s in db.list_subtasks(task_id) if s["id"] != subtask_id]
    active_tabs = {
        s.get("tab_id")
        for s in other_subs
        if s.get("tab_id") and s.get("status") not in ("done", "dismissed", "cancelled")
    }
    active_panes = {
        s.get("pane_id")
        for s in other_subs
        if s.get("pane_id") and s.get("status") not in ("done", "dismissed", "cancelled")
    }

    closed_tab = False
    tab_id = sub.get("tab_id")
    pane_id = sub.get("pane_id")
    if tab_id and tab_id not in active_tabs and (not pane_id or pane_id not in active_panes):
        try:
            herdr.tab_close(tab_id)
            closed_tab = True
        except Exception:
            pass

    wt = sub.get("worktree_path")
    if wt and sub_kind not in ("test_review", "qa_design") and (sub["repo"] in cfg.repos or _is_slot_path_for_db(cfg, db, wt)[0]):
        try:
            reclaim_worktree(
                cfg,
                db,
                sub["repo"],
                wt,
                force=True,
                last_branch=sub.get("branch") or "",
            )
        except Exception:
            pass

    old_summary = str(sub.get("summary") or "").strip()
    new_summary = f"{old_summary} | [{note}]" if old_summary else note
    db.update_subtask(
        subtask_id,
        status="dismissed",
        herdr_status="dismissed",
        pane_id=None,
        tab_id=None,
        worktree_path=None,
        summary=new_summary[:400],
        finished_at=sub.get("finished_at") or utc_now(),
    )
    db.add_event(
        "alert_dismissed",
        f"Dismissed alert for {subtask_id} (kind={sub_kind}, prev={prev_status}): {note}",
        task_id=task_id,
        subtask_id=subtask_id,
    )
    woken = _notify_followup_watchers(cfg, db, herdr, task_id=task_id)
    task_status = db.recompute_task_status(task_id)
    return {
        "subtask_id": subtask_id,
        "task_id": task_id,
        "previous_status": prev_status,
        "status": "dismissed",
        "task_status": task_status,
        "closed_tab": closed_tab,
        "woken": woken,
    }


def close_followup_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    subtask_id: str,
    *,
    summary: str = "",
) -> dict[str, Any]:
    """Conclude and close a derived follow-up conversation subagent cleanly."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")
    if sub.get("tab_id"):
        try:
            herdr.tab_close(sub["tab_id"])
        except Exception:
            pass
    wt = sub.get("worktree_path")
    if wt and (sub["repo"] in cfg.repos or _is_slot_path_for_db(cfg, db, wt)[0]):
        try:
            reclaim_worktree(
                cfg,
                db,
                sub["repo"],
                wt,
                force=True,
                last_branch=sub.get("branch") or "",
            )
        except Exception:
            pass
    final_summary = summary.strip() or sub.get("summary") or "衍生对话已结束"
    db.update_subtask(
        subtask_id,
        status="done",
        summary=final_summary,
        pane_id=None,
        tab_id=None,
        worktree_path=None,
        herdr_status="cleaned",
        finished_at=utc_now(),
        waiting_on=[],
        watch_notified={},
    )
    db.add_event("followup_closed", f"Closed derived chat {subtask_id}", task_id=sub["task_id"], subtask_id=subtask_id)
    return {"subtask_id": subtask_id, "task_id": sub["task_id"], "status": "done"}


_INVALID_GIT_BRANCH_RE = re.compile(r"[\x00-\x20~^:?*\[\\]|\.\.|@\{|//$")


def _validate_target_branch(branch: str) -> str:
    b = str(branch or "").strip()
    if not b or b.startswith("-") or b.startswith("/") or b.endswith("/") or b.endswith(".") or b.endswith(".lock"):
        raise ValueError(f"Invalid target branch name: '{branch}'")
    if _INVALID_GIT_BRANCH_RE.search(b):
        raise ValueError(f"Invalid target branch name: '{branch}'")
    return b


def spawn_merge_push_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    task_id: str,
    *,
    targets: list[dict[str, Any]] | None = None,
    repo_name: str = "",
    target_branch: str = "",
    remote: str = "",
    source_branch: str = "",
    profile_name: str = "",
    note: str = "",
    focus: bool = True,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Launch automated Merge / Conflict-Resolution / Commit / Push subagent(s) for a task's changed repos.

    Each target repo gets an isolated temporary merge worktree so merging into `main` (or any chosen branch)
    never clashes with the user's active main repository checkout.
    """
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        raise RuntimeError(f"Host resource guard throttled: {', '.join(host_res.reasons)}")

    existing_subs = db.list_subtasks(task_id)
    core_subs = [s for s in existing_subs if s.get("subtask_kind", "task") == "task"]
    repo_infos = inspect_task_repo_changes(cfg.repos, task_id, existing_subs, include_branches=True)
    info_by_repo = {r["repo"]: r for r in repo_infos}

    # Normalize requested targets: auto-exclude temporary/scratch files AND test files by default
    def _default_excludes(info_obj: dict[str, Any]) -> list[str]:
        return [
            str(fi["path"])
            for fi in (info_obj.get("file_items") or [])
            if fi.get("path") and (fi.get("auto_excluded") or is_test_file(str(fi["path"])))
        ]

    resolved_targets: list[dict[str, Any]] = []
    if targets:
        for item in targets:
            rname = str(item.get("repo") or "").strip()
            if not rname or rname not in cfg.repos:
                raise ValueError(f"Unknown repository: '{rname}'")
            info = info_by_repo.get(rname) or {}
            repo_cfg = cfg.repos[rname]
            t_br = _validate_target_branch(
                str(item.get("target_branch") or info.get("default_target_branch") or repo_cfg.default_base or "main")
            )
            rem = str(item.get("remote") if item.get("remote") is not None else info.get("default_remote", "")).strip()
            src_br = str(item.get("source_branch") or info.get("source_branch") or make_integration_branch(task_id)).strip()
            if "exclude_files" in item and isinstance(item.get("exclude_files"), list):
                excl_files = [str(x).strip() for x in item["exclude_files"] if str(x).strip()]
            else:
                excl_files = _default_excludes(info)
            resolved_targets.append(
                {
                    "repo": rname,
                    "target_branch": t_br,
                    "remote": rem,
                    "source_branch": src_br,
                    "extra_branches": list(info.get("extra_branches") or []),
                    "exclude_files": excl_files,
                }
            )
    elif repo_name.strip():
        rname = repo_name.strip()
        if rname not in cfg.repos:
            raise ValueError(f"Unknown repository: '{rname}'")
        info = info_by_repo.get(rname) or {}
        repo_cfg = cfg.repos[rname]
        t_br = _validate_target_branch(
            target_branch or info.get("default_target_branch") or repo_cfg.default_base or "main"
        )
        rem = remote.strip() if remote else str(info.get("default_remote") or "")
        src_br = source_branch.strip() or str(info.get("source_branch") or make_integration_branch(task_id))
        resolved_targets.append(
            {
                "repo": rname,
                "target_branch": t_br,
                "remote": rem,
                "source_branch": src_br,
                "extra_branches": list(info.get("extra_branches") or []),
                "exclude_files": _default_excludes(info),
            }
        )
    else:
        for info in repo_infos:
            if not info.get("source_branch"):
                continue
            rname = info["repo"]
            t_br = _validate_target_branch(
                target_branch or info.get("default_target_branch") or cfg.repos[rname].default_base or "main"
            )
            rem = remote.strip() if remote else str(info.get("default_remote") or "")
            resolved_targets.append(
                {
                    "repo": rname,
                    "target_branch": t_br,
                    "remote": rem,
                    "source_branch": info["source_branch"],
                    "extra_branches": list(info.get("extra_branches") or []),
                    "exclude_files": _default_excludes(info),
                }
            )

    if not resolved_targets:
        raise ValueError(f"Task {task_id} has no repository branches with changes to merge & push")

    preferred_profile = profile_name.strip() or cfg.coordinator_profile
    if preferred_profile not in cfg.profiles:
        preferred_profile = cfg.coordinator_profile
    if preferred_profile not in cfg.profiles:
        raise ValueError(f"Unknown model profile: {profile_name.strip() or cfg.coordinator_profile}")

    snap = herdr.snapshot()
    live_panes = {p["pane_id"] for p in (snap.get("panes") or []) if p.get("pane_id")}
    live_ws_ids = {w["workspace_id"] for w in (snap.get("workspaces") or []) if w.get("workspace_id")}

    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    active_statuses = {"running", "blocked", "verifying"}
    profile_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    for s in db.list_subtasks():
        if s["status"] in active_statuses:
            p = s.get("assigned_profile") or s["profile"]
            profile_counts[p] = profile_counts.get(p, 0) + 1
            p_cfg = cfg.profiles.get(p)
            if p_cfg and p_cfg.auth_pool:
                pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    launched: list[dict[str, Any]] = []
    reused: list[dict[str, Any]] = []
    focused_once = False

    parent_summaries = [
        f"`{s['id']}` ({s['repo']} | {s['status']}): {s['summary'] or s['title']}"
        for s in core_subs
    ]

    for tgt in resolved_targets:
        rname = tgt["repo"]
        repo_cfg = cfg.repos[rname]
        if not repo_cfg.path.exists():
            raise ValueError(f"Repository path does not exist: {repo_cfg.path}")
        t_br = tgt["target_branch"]
        rem = tgt["remote"]
        src_br = tgt["source_branch"]
        extra_brs = tgt["extra_branches"]

        # Verify source branch exists locally
        src_ok = subprocess.run(
            ["git", "-C", str(repo_cfg.path), "rev-parse", "--verify", "--quiet", src_br],
            capture_output=True,
        ).returncode == 0
        if not src_ok:
            raise ValueError(f"Source branch '{src_br}' not found in repository '{rname}'")

        # Reuse active merge_push agent for same (task_id, repo) if still live
        existing_live = None
        for s in existing_subs:
            if (
                s.get("subtask_kind") == "merge_push"
                and s["repo"] == rname
                and s["status"] not in ("done", "failed")
                and s.get("pane_id") in live_panes
                and s.get("agent_name")
            ):
                existing_live = s
                break

        if existing_live:
            if focus and not focused_once:
                herdr.agent_focus(existing_live["agent_name"])
                focused_once = True
            reused.append(
                {
                    "subtask_id": existing_live["id"],
                    "task_id": task_id,
                    "repo": rname,
                    "target_branch": existing_live.get("base_branch") or t_br,
                    "source_branch": existing_live.get("integration_branch") or src_br,
                    "agent_name": existing_live["agent_name"],
                    "pane_id": existing_live["pane_id"],
                    "profile": existing_live.get("assigned_profile") or existing_live["profile"],
                    "reused": True,
                }
            )
            continue

        resolved_profile = _resolve_profile_slot(
            cfg,
            preferred_profile,
            profile_counts,
            cfg.max_active_agents,
            pool_counts=pool_counts,
            pool_states=pool_states,
            profile_usage=profile_usage,
        )
        eff_profile_name = resolved_profile or preferred_profile
        profile = cfg.profiles[eff_profile_name]

        sid = db.next_merge_push_id(task_id)
        short_sid = sid.replace(f"{task_id}-", "", 1)
        sub_title = f"合并推送 {rname} → {t_br}"
        staging_branch = f"fleet/{task_id.lower()}-{short_sid}-{sanitize_slug(t_br, 16)}"
        wt_path = cfg.worktree_root / task_id / sanitize_slug(short_sid, 24)
        agent_name = make_agent_name(task_id, short_sid, profile.label)

        # Pick cleanest existing starting ref for the isolated staging worktree:
        # prefer <remote>/<target_branch> -> local <target_branch> -> repo.default_base -> HEAD
        merge_sync = sync_base_branch(repo_cfg.path, t_br, remote=rem)
        merge_sync_ref = str(merge_sync.get("base_ref") or "")
        start_ref = "HEAD"
        for cand in (
            merge_sync_ref,
            f"{rem}/{t_br}" if rem else "",
            t_br,
            repo_cfg.default_base,
        ):
            if cand and subprocess.run(
                ["git", "-C", str(repo_cfg.path), "rev-parse", "--verify", "--quiet", cand],
                capture_output=True,
            ).returncode == 0:
                start_ref = cand
                break

        create_worktree(
            repo_path=repo_cfg.path,
            worktree_path=wt_path,
            branch=staging_branch,
            base_ref=start_ref,
        )

        env = {
            **repo_cfg.env,
            **profile.env,
            "HERDR_FLEET_ROLE": "merge_push",
            "HERDR_FLEET_TASK": task_id,
            "HERDR_FLEET_SUBTASK": sid,
            "HERDR_FLEET_MODEL": profile.label,
            "HERDR_FLEET_REPO": rname,
        }

        ws_id = task.get("workspace_id")
        created_new_ws = False
        should_focus = bool(focus and not focused_once)
        if ws_id and ws_id in live_ws_ids:
            tab_id, pane_id = herdr.tab_create(
                workspace_id=ws_id,
                cwd=wt_path,
                label=f"{short_sid}-{sanitize_slug(t_br, 10)}",
                env=env,
                focus=should_focus,
            )
        else:
            ws_label = f"{task_id}-{sanitize_slug(task['title'], 14)}"
            ws_id, tab_id, pane_id = herdr.workspace_create(
                cwd=wt_path,
                label=ws_label,
                env=env,
                focus=should_focus,
            )
            created_new_ws = True

        prev_mp_ws = task.get("workspace_id")
        if created_new_ws:
            db.update_task(task_id, workspace_id=ws_id)
        db.upsert_subtask(
            sid,
            task_id,
            sub_title,
            rname,
            base_branch=t_br,
            write_scope=[],
            depends_on=[],
            profile=preferred_profile,
            prompt=note,
            subtask_kind="merge_push",
        )
        db.update_subtask(
            sid,
            branch=staging_branch,
            worktree_path=str(wt_path),
            integration_branch=src_br,
            assigned_profile=eff_profile_name,
            agent_name=agent_name,
            agent_kind=profile.kind,
            pane_id=pane_id,
            tab_id=tab_id,
            workspace_id=ws_id,
            herdr_status="working",
            status="running",
            summary=f"正在将 {src_br} 合并提交并推送至 {rem + '/' if rem else ''}{t_br}",
            started_at=utc_now(),
        )

        try:
            herdr.agent_start(
                name=agent_name,
                kind=profile.kind,
                pane_id=pane_id,
                agent_args=_build_effective_agent_args(cfg, profile, agent_name, wt_path),
            )
            herdr.pane_report_metadata(
                pane_id,
                title=f"{short_sid}: 合并推送→{t_br[:16]}",
                display_agent=profile.label,
                tokens={
                    "task": task_id,
                    "subtask": short_sid,
                    "model": profile.label,
                    "profile": eff_profile_name,
                },
            )
            brief_text = build_merge_push_prompt(
                task,
                {"id": sid, "branch": staging_branch, "worktree_path": str(wt_path)},
                repo_cfg,
                source_branch=src_br,
                target_branch=t_br,
                remote=rem,
                extra_branches=extra_brs,
                exclude_files=tgt.get("exclude_files") or [],
                parent_summaries=parent_summaries,
                note=note,
            )
            brief_path = _write_brief(cfg, f"{sid}.md", brief_text)
            _deliver_brief(
                herdr,
                agent_name,
                brief_path,
                f"请立即读取并执行任务 {task_id} 的自动合并提交推送任务书（目标分支：{t_br}）",
            )
        except Exception:
            if created_new_ws:
                db.update_task(task_id, workspace_id=prev_mp_ws)
            db.update_subtask(
                sid,
                status="failed",
                herdr_status="exited",
                pane_id=None,
                tab_id=None,
                summary="合并推送 Agent 启动失败",
                finished_at=utc_now(),
            )
            if created_new_ws:
                herdr.workspace_close(ws_id)
            elif tab_id:
                herdr.tab_close(tab_id)
            raise

        if should_focus:
            try:
                herdr.agent_focus(agent_name)
                focused_once = True
            except Exception:
                pass

        if created_new_ws:
            live_ws_ids.add(ws_id)
            task["workspace_id"] = ws_id

        db.record_dispatch(eff_profile_name, profile.auth_pool)
        profile_counts[eff_profile_name] = profile_counts.get(eff_profile_name, 0) + 1
        if profile.auth_pool:
            pool_counts[profile.auth_pool] = pool_counts.get(profile.auth_pool, 0) + 1
        db.add_event(
            "merge_push_started",
            f"Started merge-push agent {agent_name} ({profile.label}) for {rname}: {src_br} -> {rem + '/' if rem else ''}{t_br}",
            task_id=task_id,
            subtask_id=sid,
        )
        launched.append(
            {
                "subtask_id": sid,
                "task_id": task_id,
                "repo": rname,
                "source_branch": src_br,
                "target_branch": t_br,
                "remote": rem,
                "staging_branch": staging_branch,
                "agent_name": agent_name,
                "pane_id": pane_id,
                "tab_id": tab_id,
                "workspace_id": ws_id,
                "profile": profile.label,
                "worktree": str(wt_path),
                "reused": False,
            }
        )

    all_items = [*launched, *reused]
    invalidate_repo_changes_cache(task_id)
    return {
        "task_id": task_id,
        "launched": launched,
        "reused": reused,
        "agents": all_items,
        "primary": all_items[0] if all_items else None,
    }


def send_message_to_agent(
    herdr: HerdrClient,
    *,
    target: str,
    message: str = "",
    attachments: list[str] | None = None,
) -> dict[str, Any]:
    """Send text and/or local file attachments directly to a live Herdr agent."""
    prompt_text = build_agent_attachment_prompt(message, attachments)
    if not prompt_text:
        raise ValueError("Provide a message or at least one file attachment")
    herdr.agent_prompt(target, prompt_text)
    return {"target": target, "sent_chars": len(prompt_text), "attachments": attachments or []}


def _expand_brace_path(raw: str) -> list[str]:
    """Expand a single-level shell brace pattern like `foo.{h,cpp}` or `dir/{A,B}.md`."""
    m = re.search(r"\{([^{}]+)\}", raw)
    if not m:
        return [raw]
    prefix = raw[: m.start()]
    suffix = raw[m.end() :]
    alts = [a.strip() for a in m.group(1).split(",") if a.strip()]
    if not alts:
        return [raw]
    out: list[str] = []
    for alt in alts:
        out.extend(_expand_brace_path(f"{prefix}{alt}{suffix}"))
    return out


def _split_scope_path_list(raw: str) -> list[str]:
    """Split a comma/ideographic-comma-separated file list while preserving `{a,b}` brace groups."""
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    for ch in raw:
        if ch == "{":
            depth += 1
            buf.append(ch)
        elif ch == "}":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif depth == 0 and ch in (",", "，", "、", ";", "；"):
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _extract_scope_override_paths(
    summary: str,
    scope_violations: list[str] | None = None,
) -> list[str]:
    """Extract out-of-scope file/dir paths from scope_violations and `范围越界：需改 ...` summary."""
    result: list[str] = []
    seen: set[str] = set()

    def _add(p: str) -> None:
        cleaned = str(p or "").strip().strip("`\"'“”‘’()（）").strip()
        cleaned = re.sub(r"[（(][^）)]*[）)]$", "", cleaned).strip().strip("`\"'")
        cleaned = cleaned.lstrip("./") if cleaned.startswith("./") else cleaned
        if not cleaned or cleaned in seen or any(ws in cleaned for ws in (" ", "\t", "\n")):
            return
        seen.add(cleaned)
        result.append(cleaned)

    for v in scope_violations or []:
        _add(v)

    txt = str(summary or "").strip()
    m = re.match(
        r"^范围越界[:：]\s*(?:需改|需修改|需要修改|涉及)?\s*([^；;—\n]+)",
        txt,
    )
    if m:
        files_part = m.group(1).strip()
        # Strip inline "原因：..." if user/agent forgot semicolon separator
        files_part = re.split(r"\s*原因[:：]", files_part, maxsplit=1)[0].strip()
        for token in _split_scope_path_list(files_part):
            cleaned_tok = token.strip().strip("`\"'“”‘’")
            if not cleaned_tok:
                continue
            for expanded in _expand_brace_path(cleaned_tok):
                _add(expanded)

    return result


def resume_stalled_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    message: str = "",
    grant_full_permission: bool = True,
) -> dict[str, Any]:
    """Resume a stalled/blocked subtask by prompting its live agent and resetting status.

    When `grant_full_permission=True` (default for manual one-click resume via Web/CLI/API),
    resuming a blocked/stalled subtask explicitly authorizes out-of-scope edits and full
    execution authority, unlocks `write_scope` in the database, clears `scope_violations`,
    and records the authorization in `corrections`. Automated background self-healing passes
    `grant_full_permission=False`.
    """
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")
    target = str(sub.get("agent_name") or "").strip()
    if not target:
        raise ValueError(f"Subtask {subtask_id} has no live agent assigned")

    brief_path = cfg.state_dir / "briefs" / f"{sub['id']}.md"
    brief_hint = f"（子任务书：{brief_path}）" if brief_path.exists() else ""

    raw_summary = str(sub.get("summary") or "").strip()
    is_stalled_auto = raw_summary.startswith(STALLED_SUMMARY_PREFIX)
    is_explicit_block = sub.get("status") == "blocked" and bool(raw_summary) and not is_stalled_auto
    existing_viols = [str(x).strip() for x in (sub.get("scope_violations") or []) if str(x).strip()]
    is_scope_block = bool(existing_viols) or ("范围越界" in raw_summary) or ("write_scope" in raw_summary)
    is_merge_push = sub.get("subtask_kind") == "merge_push"
    is_qa_design = sub.get("subtask_kind") == "qa_design"
    requested_paths = (
        _extract_scope_override_paths(raw_summary, existing_viols)
        if grant_full_permission
        else []
    )

    custom_msg = message.strip()
    if custom_msg:
        prompt_text = custom_msg
    elif is_qa_design:
        prompt_text = (
            f"检测到上次执行中断，请继续完成独立 QA 任务 {sub['id']}{brief_hint}："
            f"通过 `herdr-fleet qa-publish` 发布测试用例或审计结论（若缺失上下文请执行 `herdr-fleet qa-block`）。"
        )
    elif grant_full_permission:
        if is_scope_block:
            paths_note = f"（含 `{'`, `'.join(requested_paths[:10])}`）" if requested_paths else ""
            reason_line = f"\n原阻塞原因：{raw_summary}" if raw_summary else ""
            prompt_text = (
                f"[用户已一键授权续跑 — 允许越界修改并赋予完整权限]{reason_line}\n"
                f"用户已确认放行并赋予完整权限：允许你修改上述越界文件{paths_note}及完成子任务 {sub['id']} 所需的全部关联文件"
                f"（原 `write_scope` 限制已解除，无需再因范围越界报 `blocked` 或停等确认）。\n"
                f"请直接继续完成编码修改、验收测试与 `git commit`{brief_hint}，"
                f"并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
            )
        elif is_merge_push:
            reason_line = f"\n原阻塞原因：{raw_summary}" if (raw_summary and not is_stalled_auto) else ""
            prompt_text = (
                f"[用户已一键授权续跑 — 赋予完整权限放行处理]{reason_line}\n"
                f"用户已确认放行并赋予完整权限：请按最优工程方案自行决策并直接修改/同步所需文件（含必要的冲突或测试修复）、"
                f"完成校验并执行提交推送，无需再次停等确认。\n"
                f"请继续完成合并推送子任务 {sub['id']}{brief_hint}，"
                f"并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
            )
        elif is_explicit_block:
            prompt_text = (
                f"[用户已一键授权续跑 — 赋予完整修改与执行权限]\n"
                f"原阻塞原因：{raw_summary}\n"
                f"用户已确认放行并赋予完整权限：允许你直接修改完成任务所需的全部关联文件（原 `write_scope` 限制已解除）"
                f"并按最优方案自行决策推进，无需再次询问或停等确认。\n"
                f"请继续完成子任务 {sub['id']}{brief_hint}：完成编码、验收测试与 `git commit`，"
                f"并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
            )
        else:
            prompt_text = (
                f"[用户已一键授权续跑 — 赋予完整修改与执行权限]\n"
                f"用户已确认续跑并赋予完整权限：若此前因执行中断、等待确认或 `write_scope` 范围限制停下，"
                f"现已全部放行，允许你直接修改完成任务所需的全部关联文件并自行决策推进，无需再次停等确认。\n"
                f"请继续完成子任务 {sub['id']}{brief_hint}：完成编码、验收测试与 `git commit`，"
                f"并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
            )
    else:
        prompt_text = (
            f"检测到上次执行中断，请继续完成子任务 {sub['id']}{brief_hint}："
            f"完成编码、验收测试、git commit，并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
        )
    herdr.agent_prompt(target, prompt_text)

    updates: dict[str, Any] = {
        "status": "running",
        "herdr_status": "working",
        "started_at": utc_now(),
    }
    if sub.get("status") in ("blocked", "failed") or raw_summary.startswith(STALLED_SUMMARY_PREFIX):
        updates["summary"] = ""

    scope_unlocked = False
    if grant_full_permission:
        if existing_viols:
            updates["scope_violations"] = []
        orig_ws = [str(x).strip() for x in (sub.get("write_scope") or []) if str(x).strip()]
        if orig_ws:
            merged_ws = list(orig_ws)
            for p in requested_paths:
                if p and p not in merged_ws:
                    merged_ws.append(p)
            if "*" not in merged_ws:
                merged_ws.append("*")
            if merged_ws != orig_ws:
                updates["write_scope"] = merged_ws
                scope_unlocked = True
            else:
                scope_unlocked = "*" in orig_ws
        else:
            scope_unlocked = True

        corrections = list(sub.get("corrections") or [])
        perm_note = (
            f"一键续跑放行：允许越界修改（{', '.join(requested_paths[:6])}）并赋予完整权限"
            if requested_paths
            else "一键续跑放行：已解除范围限制并赋予完整修改与执行权限"
        )
        corrections.append(
            {
                "ts": utc_now(),
                "author": "user",
                "message": perm_note,
                "added_tests": [],
            }
        )
        updates["corrections"] = corrections

    db.update_subtask(sub["id"], **updates)
    db.recompute_task_status(sub["task_id"])

    if grant_full_permission:
        path_suffix = f"（放行：{', '.join(requested_paths[:6])}）" if requested_paths else "（已赋予完整权限）"
        event_msg = f"手动触发续跑 {sub['id']} -> {target}{path_suffix}"
    else:
        event_msg = f"自动触发续跑 {sub['id']} -> {target}"
    db.add_event(
        "agent_resumed",
        event_msg,
        task_id=sub["task_id"],
        subtask_id=sub["id"],
    )
    return {
        "subtask_id": sub["id"],
        "target": target,
        "status": "running",
        "granted_full_permission": bool(grant_full_permission),
        "scope_unlocked": scope_unlocked,
        "authorized_paths": requested_paths,
    }


def dispatch_ready(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    task_id: str | None = None,
    max_workers: int | None = None,
    dry_run: bool = False,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Dispatch all dependency-free, non-conflicting subtasks while macOS resource guard admits them."""
    if dry_run:
        return _dispatch_ready_unlocked(
            cfg,
            db,
            herdr,
            task_id=task_id,
            max_workers=max_workers,
            dry_run=True,
            resource_probe_fn=resource_probe_fn,
        )
    with _dispatch_file_lock(cfg, blocking=True):
        return _dispatch_ready_unlocked(
            cfg,
            db,
            herdr,
            task_id=task_id,
            max_workers=max_workers,
            dry_run=False,
            resource_probe_fn=resource_probe_fn,
        )


def _dispatch_ready_unlocked(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    task_id: str | None = None,
    max_workers: int | None = None,
    dry_run: bool = False,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Internal dispatch body executed under `_dispatch_file_lock`."""
    qa_launched: list[dict[str, Any]] = []
    qa_pending: list[dict[str, Any]] = []
    if not dry_run:
        sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
        qa_launched = dispatch_qa_agents(
            cfg,
            db,
            herdr,
            task_id=task_id,
            resource_probe_fn=resource_probe_fn,
        )
    else:
        qa_pending = [
            {"task_id": tid, "subtask_ids": sids}
            for tid, sids in _collect_pending_qa_batches(db, task_id=task_id)
        ]

    all_subtasks = db.list_subtasks()
    by_id = {s["id"]: s for s in all_subtasks}
    all_tasks = db.list_tasks(include_done=True)
    paused_task_ids = {t["id"] for t in all_tasks if t.get("status") in ("paused", "deleting", "archived", "archiving")}
    task_priorities = {
        t["id"]: (int(t.get("priority", 2)), str(t.get("created_at") or ""))
        for t in all_tasks
    }
    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    worktree_slots = _ensure_configured_pool_slots(cfg, db)
    selected, held = select_dispatchable_subtasks(
        cfg,
        all_subtasks,
        task_id=task_id,
        max_workers=max_workers,
        pool_states=pool_states,
        profile_usage=profile_usage,
        paused_task_ids=paused_task_ids,
        task_priorities=task_priorities,
        worktree_slots=worktree_slots,
    )

    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        for s in selected:
            held.append((s["id"], f"host resource guard: {', '.join(host_res.reasons)}"))
        res_throttled: dict[str, Any] = {
            "launched": [],
            "qa_launched": qa_launched,
            "held": held,
            "errors": [],
            "dry_run": dry_run,
            "throttled": True,
            "resource_guard": host_res.summary_line(),
        }
        if dry_run:
            res_throttled["qa_pending"] = qa_pending
        return res_throttled

    launched: list[dict[str, Any]] = []
    errors: list[tuple[str, str]] = []

    if dry_run:
        return {
            "launched": [
                {
                    "subtask_id": s["id"],
                    "profile": s["_effective_profile"],
                    "pool_mode": s.get("_pool_mode"),
                }
                for s in selected
            ],
            "qa_launched": [],
            "qa_pending": qa_pending,
            "held": held,
            "errors": errors,
            "dry_run": True,
            "throttled": False,
            "resource_guard": host_res.summary_line(),
        }

    # Count active + newly selected Rust build subtasks for dynamic CARGO_BUILD_JOBS
    active_rust_ids: set[str] = set()
    for s in all_subtasks:
        if s["status"] in ("running", "blocked", "verifying") and s.get("subtask_kind", "task") == "task":
            r_cfg = cfg.repos.get(s["repo"])
            if r_cfg is not None and _is_rust_repo(r_cfg) and not _is_doc_only_write_scope(s.get("write_scope") or []):
                active_rust_ids.add(s["id"])
    for s in selected:
        if s.get("subtask_kind", "task") == "task":
            r_cfg = cfg.repos.get(s["repo"])
            if r_cfg is not None and _is_rust_repo(r_cfg) and not _is_doc_only_write_scope(s.get("write_scope") or []):
                active_rust_ids.add(s["id"])
    active_rust_builds = max(1, len(active_rust_ids))

    snap = herdr.snapshot()
    live_ws_ids = {w["workspace_id"] for w in (snap.get("workspaces") or []) if w.get("workspace_id")}

    base_sync_cache: dict[tuple[str, str], dict[str, Any]] = {}
    trivial_sync_statuses = {"up_to_date", "ahead", "no_remote", "no_remote_ref"}

    for idx, sub in enumerate(selected):
        # Dynamic admission re-check before spawning each subsequent agent
        if idx > 0:
            host_res = probe_fn()
            if not host_res.admitted:
                for rem in selected[idx:]:
                    held.append((rem["id"], f"host resource guard: {', '.join(host_res.reasons)}"))
                break

        task = db.get_task(sub["task_id"])
        if not task:
            continue
        repo: RepoConfig = cfg.repos[sub["repo"]]
        eff_profile_name = sub.get("_effective_profile") or sub["profile"]
        profile: ProfileConfig = cfg.profiles[eff_profile_name]
        pool_mode = sub.get("_pool_mode")

        short_sid = sub["id"].replace(f"{task['id']}-", "", 1)
        if pool_mode == "resume_pinned" and sub.get("branch"):
            branch = str(sub["branch"])
        else:
            branch = f"fleet/{task['id'].lower()}-{sanitize_slug(short_sid, 20)}"
        integration_branch = make_integration_branch(task["id"])
        wt_path = cfg.worktree_root / task["id"] / sanitize_slug(short_sid, 24)
        agent_name = make_agent_name(task["id"], short_sid, profile.label)
        report_file = cfg.reports_dir / f"{sub['id']}.md"
        cfg.reports_dir.mkdir(parents=True, exist_ok=True)

        # Build upstream handoff context and sibling write-scope boundaries
        upstream_handoffs = [by_id[d] for d in sub["depends_on"] if d in by_id]
        same_repo_deps = [up for up in upstream_handoffs if up["repo"] == sub["repo"]]
        sibling_scopes = [
            (other["id"], other["repo"], other["write_scope"])
            for other in all_subtasks
            if other["task_id"] == task["id"]
            and other["id"] != sub["id"]
            and other["status"] not in ("done", "failed")
        ]

        env = {
            **repo.env,
            **profile.env,
            "HERDR_FLEET_TASK": task["id"],
            "HERDR_FLEET_SUBTASK": sub["id"],
            "HERDR_FLEET_MODEL": profile.label,
            "HERDR_FLEET_REPO": repo.name,
        }

        leased_slot: dict[str, Any] | None = None
        slot_acquired_on_disk = False
        slot_marked_broken = False

        def _rollback_pool_slot() -> None:
            if leased_slot is None or slot_marked_broken:
                return
            if pool_mode == "resume_pinned":
                try:
                    db.pin_paused_slot(sub["id"])
                except Exception:
                    pass
            elif pool_mode == "pool":
                try:
                    if slot_acquired_on_disk and wt_path.exists():
                        release_pool_slot(repo, wt_path, min_free_disk_gb=cfg.guard.min_free_disk_gb)
                    db.release_slot(leased_slot["slot_id"])
                except Exception:
                    try:
                        db.mark_slot_broken(leased_slot["slot_id"])
                    except Exception:
                        pass

        try:
            # Inherit upstream code from task integration branch if same-repo deps exist OR task already has done subtasks in this repo
            has_done_in_repo = any(
                other["task_id"] == task["id"]
                and other["repo"] == sub["repo"]
                and other["status"] == "done"
                and other.get("subtask_kind", "task") == "task"
                for other in all_subtasks
            )
            base_branch = str(sub["base_branch"])
            sync_key = (repo.name, base_branch)
            sync_info = base_sync_cache.get(sync_key)
            if sync_info is None:
                sync_info = sync_base_branch(repo.path, base_branch)
                base_sync_cache[sync_key] = sync_info
                if str(sync_info.get("status")) not in trivial_sync_statuses:
                    db.add_event(
                        "base_branch_synced",
                        f"Synced base {base_branch} ({sync_info.get('status')}) -> {sync_info.get('base_ref')}",
                        task_id=task["id"],
                        subtask_id=sub["id"],
                    )
            base_ref = str(sync_info.get("base_ref") or base_branch)
            if cfg.auto_merge_integration and (same_repo_deps or has_done_in_repo):
                base_ref = ensure_integration_branch(repo.path, integration_branch, base_ref)
            elif cfg.auto_merge_integration:
                ensure_integration_branch(repo.path, integration_branch, base_ref)

            if pool_mode == "resume_pinned":
                leased_slot = db.resume_pinned_slot(sub["id"], branch=branch)
                if leased_slot is None:
                    raise RuntimeError(f"Pinned pool slot not found for resumed subtask {sub['id']}")
                wt_path = Path(leased_slot["slot_path"])
                db.add_event(
                    "pool_slot_resumed",
                    f"Resumed pinned pool slot {leased_slot['slot_id']} for {sub['id']} ({wt_path})",
                    task_id=task["id"],
                    subtask_id=sub["id"],
                )
            elif pool_mode == "pool":
                leased_slot = db.lease_idle_slot(
                    repo.name,
                    subtask_id=sub["id"],
                    task_id=task["id"],
                    branch=branch,
                )
                if leased_slot is None:
                    held.append((sub["id"], f"waiting repo pool slot (0/{repo.pool_size} idle)"))
                    continue
                wt_path = Path(leased_slot["slot_path"])
                try:
                    acquire_pool_slot(
                        repo,
                        wt_path,
                        branch=branch,
                        base_ref=base_ref,
                        locks_dir=cfg.locks_dir,
                    )
                    slot_acquired_on_disk = True
                except Exception as acq_exc:
                    db.mark_slot_broken(leased_slot["slot_id"])
                    slot_marked_broken = True
                    db.add_event(
                        "pool_slot_broken",
                        f"Marked pool slot {leased_slot['slot_id']} broken after acquire error: {acq_exc}",
                        task_id=task["id"],
                        subtask_id=sub["id"],
                    )
                    raise
                db.add_event(
                    "pool_slot_leased",
                    f"Leased pool slot {leased_slot['slot_id']} for {sub['id']} ({wt_path})",
                    task_id=task["id"],
                    subtask_id=sub["id"],
                )
            else:
                create_worktree(
                    repo_path=repo.path,
                    worktree_path=wt_path,
                    branch=branch,
                    base_ref=base_ref,
                )
                if pool_mode == "ephemeral_cow":
                    db.add_event(
                        "pool_slot_downgraded",
                        f"Downgraded {sub['id']} to L2 ephemeral_cow worktree ({wt_path})",
                        task_id=task["id"],
                        subtask_id=sub["id"],
                    )

                if sub.get("subtask_kind", "task") == "task":
                    if repo.init_submodules:
                        inited_subs = init_worktree_submodules(repo.path, wt_path)
                        if inited_subs:
                            db.add_event(
                                "submodules_initialized",
                                f"Initialized {len(inited_subs)} submodule(s) for {sub['id']}: {', '.join(inited_subs)}",
                                task_id=task["id"],
                                subtask_id=sub["id"],
                            )
                    if repo.seed_copy_cow or repo.seed_symlinks:
                        try:
                            seed_res = seed_worktree_caches(repo, wt_path, cfg.locks_dir)
                            seed_warns = seed_res.get("warnings") or []
                            if seed_warns:
                                db.add_event(
                                    "worktree_seed_warning",
                                    f"Seed warnings for {sub['id']}: {'; '.join(seed_warns[:5])}",
                                    task_id=task["id"],
                                    subtask_id=sub["id"],
                                )
                            elif seed_res.get("copied") or seed_res.get("symlinked"):
                                db.add_event(
                                    "worktree_seeded",
                                    (
                                        f"Seeded worktree for {sub['id']} "
                                        f"(cow={len(seed_res.get('copied') or [])}, "
                                        f"symlink={len(seed_res.get('symlinked') or [])})"
                                    ),
                                    task_id=task["id"],
                                    subtask_id=sub["id"],
                                )
                        except Exception as seed_exc:
                            db.add_event(
                                "worktree_seed_warning",
                                f"Non-fatal worktree seed error for {sub['id']}: {seed_exc}",
                                task_id=task["id"],
                                subtask_id=sub["id"],
                            )

            # Inject pool slot key and Rust independent target/ + dynamic CARGO_BUILD_JOBS
            if leased_slot is not None:
                env["HERDR_FLEET_POOL_SLOT"] = leased_slot["slot_id"]
            if _is_rust_repo(repo) and pool_mode in ("pool", "resume_pinned", "ephemeral_cow"):
                env["CARGO_TARGET_DIR"] = str(wt_path / "target")
                env["CARGO_BUILD_JOBS"] = str(_compute_cargo_build_jobs(active_rust_builds))

            ws_id = task.get("workspace_id")
            created_new_ws = False
            tab_id = ""
            pane_id = ""
            if ws_id and ws_id in live_ws_ids:
                tab_id, pane_id = herdr.tab_create(
                    workspace_id=ws_id,
                    cwd=wt_path,
                    label=f"{short_sid}-{sanitize_slug(profile.label, 8)}",
                    env=env,
                    focus=False,
                )
            else:
                ws_label = f"{task['id']}-{sanitize_slug(task['title'], 14)}"
                ws_id, tab_id, pane_id = herdr.workspace_create(
                    cwd=wt_path,
                    label=ws_label,
                    env=env,
                    focus=False,
                )
                created_new_ws = True

            prev_w_ws = task.get("workspace_id")
            if created_new_ws:
                db.update_task(task["id"], workspace_id=ws_id)
            db.update_subtask(
                sub["id"],
                branch=branch,
                worktree_path=str(wt_path),
                integration_branch=integration_branch,
                assigned_profile=eff_profile_name,
                agent_name=agent_name,
                agent_kind=profile.kind,
                pane_id=pane_id,
                tab_id=tab_id,
                workspace_id=ws_id,
                herdr_status="working",
                status="running",
                started_at=utc_now(),
            )

            try:
                herdr.agent_start(
                    name=agent_name,
                    kind=profile.kind,
                    pane_id=pane_id,
                    agent_args=_build_effective_agent_args(cfg, profile, agent_name, wt_path),
                )
                herdr.pane_report_metadata(
                    pane_id,
                    title=f"{short_sid}: {sub['title'][:28]}",
                    display_agent=profile.label,
                    tokens={
                        "task": task["id"],
                        "subtask": short_sid,
                        "model": profile.label,
                        "profile": eff_profile_name,
                    },
                )

                sub_snapshot = {**sub, "branch": branch, "worktree_path": str(wt_path)}
                worker_ctx = build_worker_context_bundle(
                    cfg.contexts_dir,
                    repo=repo.name,
                    write_scope=sub["write_scope"],
                    declared_modules=sub.get("modules") or [],
                    title=sub["title"],
                    prompt_text=sub["prompt"],
                )
                prompt_text = build_worker_prompt(
                    task,
                    sub_snapshot,
                    repo,
                    report_file,
                    upstream_handoffs=upstream_handoffs,
                    sibling_scopes=sibling_scopes,
                    context_block=worker_ctx["markdown"],
                )
                brief_path = _write_brief(cfg, f"{sub['id']}.md", prompt_text)
                _deliver_brief(herdr, agent_name, brief_path, f"请立即读取并严格执行子任务书 {sub['id']}")
            except Exception:
                # Never leave ghost blocked tabs/workspaces on failed startup
                if created_new_ws:
                    db.update_task(task["id"], workspace_id=prev_w_ws)
                rollback_fields: dict[str, Any] = {
                    "agent_name": None,
                    "pane_id": None,
                    "tab_id": None,
                    "herdr_status": "none",
                    "status": "pending",
                }
                if pool_mode == "pool":
                    rollback_fields["worktree_path"] = None
                db.update_subtask(sub["id"], **rollback_fields)
                if created_new_ws:
                    herdr.workspace_close(ws_id)
                elif tab_id:
                    herdr.tab_close(tab_id)
                raise

            if created_new_ws:
                live_ws_ids.add(ws_id)
                task["workspace_id"] = ws_id

            db.update_subtask(
                sub["id"],
                injected_contexts=worker_ctx["injected"],
            )
            db.record_dispatch(eff_profile_name, profile.auth_pool)
            route_note = ""
            if eff_profile_name != sub["profile"]:
                orig_prof = cfg.profiles.get(sub["profile"])
                if orig_prof and eff_profile_name in orig_prof.balance_with:
                    route_note = f" (balanced from {sub['profile']})"
                elif orig_prof and eff_profile_name in orig_prof.fallback_profiles:
                    route_note = f" (fallback from {sub['profile']})"
                else:
                    route_note = f" (spillover from {sub['profile']})"
            db.add_event(
                "subtask_dispatched",
                f"Started {agent_name} ({profile.label}{route_note}) in {pane_id} from {base_ref}",
                task_id=task["id"],
                subtask_id=sub["id"],
            )
            db.recompute_task_status(task["id"])
            launched.append(
                {
                    "subtask_id": sub["id"],
                    "agent_name": agent_name,
                    "pane_id": pane_id,
                    "profile": profile.label,
                    "base_ref": base_ref,
                    "worktree": str(wt_path),
                    "pool_mode": pool_mode,
                    "slot_id": leased_slot["slot_id"] if leased_slot else None,
                }
            )
        except Exception as exc:
            _rollback_pool_slot()
            errors.append((sub["id"], str(exc)))
            db.add_event("dispatch_error", f"Failed to dispatch {sub['id']}: {exc}", task_id=task["id"], subtask_id=sub["id"])

    sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
    return {
        "launched": launched,
        "qa_launched": qa_launched,
        "held": held,
        "errors": errors,
        "dry_run": False,
        "throttled": not host_res.admitted,
        "resource_guard": host_res.summary_line(),
    }


def _attach_followup_watchers(db: FleetDB, task_id: str, watched_ids: list[str]) -> list[str]:
    """Make active derived followup chats watch the given extension subtasks without changing their status."""
    new_ids = list(dict.fromkeys(str(w).strip() for w in watched_ids if str(w).strip()))
    if not new_ids:
        return []
    attached: list[str] = []
    for fw in db.list_subtasks(task_id):
        if fw.get("subtask_kind") != "followup":
            continue
        if fw["status"] in ("done", "failed") or not fw.get("agent_name"):
            continue
        current = list(fw.get("waiting_on") or [])
        merged = list(dict.fromkeys([*current, *new_ids]))
        if merged == current:
            continue
        db.update_subtask(fw["id"], waiting_on=merged)
        db.add_event(
            "followup_watching",
            f"Followup {fw['id']} now watching {', '.join(new_ids)}",
            task_id=task_id,
            subtask_id=fw["id"],
        )
        attached.append(fw["id"])
    return attached


def _notify_followup_watchers(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    task_id: str | None = None,
) -> list[str]:
    """Wake or de-duplicatedly alert active followup chats watching extension subtasks."""
    all_subs = db.list_subtasks()
    by_id = {s["id"]: s for s in all_subs}
    inactive_task_ids = {
        t["id"]
        for t in db.list_tasks(include_done=True)
        if t.get("status") in ("paused", "deleting", "archived", "archiving")
    }
    woken: list[str] = []

    for sub in all_subs:
        if sub.get("subtask_kind") != "followup":
            continue
        if sub["status"] in ("done", "failed") or not sub.get("agent_name"):
            continue
        if task_id and sub["task_id"] != task_id:
            continue
        if sub["task_id"] in inactive_task_ids:
            continue
        waiting = list(sub.get("waiting_on") or [])
        if not waiting:
            continue

        valid_waiting = [wid for wid in waiting if wid in by_id]
        if valid_waiting != waiting:
            db.update_subtask(sub["id"], waiting_on=valid_waiting)
        if not valid_waiting:
            db.update_subtask(sub["id"], waiting_on=[], watch_notified={})
            continue

        watched = [by_id[wid] for wid in valid_waiting]
        if all(w["status"] in ("done", "dismissed") for w in watched):
            integration_branches: list[str] = []
            for w in watched:
                if w.get("repo") != sub.get("repo"):
                    continue
                branch = str(w.get("integration_branch") or make_integration_branch(w["task_id"])).strip()
                if branch and branch not in integration_branches:
                    integration_branches.append(branch)
            msg = build_followup_extension_wakeup_prompt(
                sub,
                watched,
                outcome="done",
                integration_branches=integration_branches,
            )
            try:
                herdr.agent_prompt(sub["agent_name"], msg)
            except Exception as exc:
                db.add_event(
                    "followup_wakeup_error",
                    f"Failed to wake followup {sub['id']}: {exc}",
                    task_id=sub["task_id"],
                    subtask_id=sub["id"],
                )
                continue
            db.update_subtask(sub["id"], waiting_on=[], watch_notified={})
            db.add_event(
                "followup_woken",
                f"Woke followup {sub['id']} after {', '.join(valid_waiting)} completed",
                task_id=sub["task_id"],
                subtask_id=sub["id"],
            )
            woken.append(sub["id"])
            continue

        notified = dict(sub.get("watch_notified") or {})
        cleanup_changed = False
        for w in watched:
            if w["id"] in notified and w["status"] in (
                "pending",
                "ready",
                "running",
                "verifying",
                "done",
                "dismissed",
            ):
                notified.pop(w["id"], None)
                cleanup_changed = True

        newly_alerted: list[tuple[dict[str, Any], str]] = []
        for w in watched:
            is_attention = w["status"] == "failed" or (
                w["status"] == "blocked" and not (w.get("waiting_on") or [])
            )
            if not is_attention:
                continue
            sig = f"{w['status']}:{str(w.get('summary') or '').strip()[:120]}"
            if notified.get(w["id"]) != sig:
                newly_alerted.append((w, sig))

        prompted = False
        if newly_alerted:
            msg = build_followup_extension_wakeup_prompt(
                sub,
                watched,
                outcome="attention",
                alerted_subtasks=[w for w, _sig in newly_alerted],
            )
            try:
                herdr.agent_prompt(sub["agent_name"], msg)
                prompted = True
            except Exception as exc:
                db.add_event(
                    "followup_wakeup_error",
                    f"Failed to alert followup {sub['id']}: {exc}",
                    task_id=sub["task_id"],
                    subtask_id=sub["id"],
                )
        if prompted:
            for w, sig in newly_alerted:
                notified[w["id"]] = sig
            db.update_subtask(sub["id"], watch_notified=notified)
            db.add_event(
                "followup_notified",
                f"Alerted followup {sub['id']} about {', '.join(w['id'] for w, _sig in newly_alerted)}",
                task_id=sub["task_id"],
                subtask_id=sub["id"],
            )
            woken.append(sub["id"])
        elif cleanup_changed:
            db.update_subtask(sub["id"], watch_notified=notified)
    return woken


def wait_for_dependencies(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    dep_ids: list[str],
    reason: str = "",
) -> dict[str, Any]:
    """Pause an already-running subtask until specified upstream subtasks report done."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    # Validate targets exist and don't create a cycle
    task_subs = db.list_subtasks(sub["task_id"])
    all_subs_map = {s["id"]: s for s in db.list_subtasks()}
    norm_deps = [
        d.strip() if d.strip() in all_subs_map else normalize_subtask_id(sub["task_id"], d)
        for d in dep_ids
        if d.strip()
    ]
    if not norm_deps:
        raise ValueError("Specify at least one dependency subtask ID")
    for d in norm_deps:
        if d not in all_subs_map:
            raise ValueError(f"Dependency subtask not found: {d}")

    merged_deps = list(dict.fromkeys([*sub["depends_on"], *norm_deps]))
    merged_waiting = list(dict.fromkeys([*sub.get("waiting_on", []), *norm_deps]))

    if sub.get("subtask_kind") == "followup":
        db.update_subtask(subtask_id, waiting_on=merged_waiting)
        db.add_event(
            "followup_watching",
            f"Followup {subtask_id} now watching {', '.join(merged_waiting)}"
            + (f": {reason}" if reason else ""),
            task_id=sub["task_id"],
            subtask_id=subtask_id,
        )
        return db.get_subtask(subtask_id) or sub

    # Cycle check within same task
    sim_nodes = []
    for s in task_subs:
        sim_nodes.append(
            {"id": s["id"], "depends_on": merged_deps if s["id"] == subtask_id else s["depends_on"]}
        )
    validate_dag([n for n in sim_nodes if all(d in {x["id"] for x in sim_nodes} for d in n["depends_on"])])

    summary = f"Waiting for {', '.join(merged_waiting)}" + (f": {reason}" if reason else "")
    db.update_subtask(
        subtask_id,
        depends_on=merged_deps,
        waiting_on=merged_waiting,
        status="blocked",
        summary=summary,
    )
    db.add_event("wait_for_deps", summary, task_id=sub["task_id"], subtask_id=subtask_id)
    db.recompute_task_status(sub["task_id"])

    if sub.get("pane_id"):
        try:
            herdr.pane_report_metadata(sub["pane_id"], tokens={"wait": ",".join(merged_waiting)})
        except Exception:
            pass

    return db.get_subtask(subtask_id) or sub


def _wake_ready_waiters(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
) -> list[str]:
    """Wake up any running/blocked agent whose dynamic `waiting_on` deps are now all done."""
    all_subs = db.list_subtasks()
    by_id = {s["id"]: s for s in all_subs}
    paused_task_ids = {
        t["id"]
        for t in db.list_tasks(include_done=False)
        if t.get("status") in ("paused", "deleting", "archived", "archiving")
    }
    woken: list[str] = []

    for sub in all_subs:
        if sub["task_id"] in paused_task_ids:
            continue
        waiting = sub.get("waiting_on") or []
        if not waiting or sub["status"] != "blocked" or not sub.get("agent_name"):
            continue
        if all((by_id.get(d) or {}).get("status") == "done" for d in waiting):
            completed_deps = [by_id[d] for d in waiting if d in by_id]
            same_repo = any(dep["repo"] == sub["repo"] for dep in completed_deps)
            integ_branch = sub.get("integration_branch") or (
                make_integration_branch(sub["task_id"]) if same_repo else None
            )
            msg = build_dependency_wakeup_prompt(
                sub, completed_deps, integration_branch=integ_branch if same_repo else None
            )
            try:
                herdr.agent_prompt(sub["agent_name"], msg)
                db.update_subtask(sub["id"], waiting_on=[], status="running")
                db.add_event(
                    "agent_woken",
                    f"Woke {sub['agent_name']} after {', '.join(waiting)} completed",
                    task_id=sub["task_id"],
                    subtask_id=sub["id"],
                )
                db.recompute_task_status(sub["task_id"])
                woken.append(sub["id"])
            except Exception as exc:
                db.add_event(
                    "wakeup_error",
                    f"Failed to wake {sub['agent_name']}: {exc}",
                    task_id=sub["task_id"],
                    subtask_id=sub["id"],
                )
    woken.extend(_notify_followup_watchers(cfg, db, herdr))
    return woken


def _detect_subtask_changed_files(
    repo_path: Path,
    base_ref: str,
    head_ref: str = "HEAD",
    *,
    include_working_tree: bool = False,
) -> list[str]:
    """Return relative paths modified between base_ref and head_ref (optionally plus dirty working tree)."""
    changed: list[str] = []
    seen: set[str] = set()
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_path), "diff", "--name-only", f"{base_ref}...{head_ref}"],
            capture_output=True,
            text=True,
            timeout=8.0,
        )
        if proc.returncode != 0:
            proc = subprocess.run(
                ["git", "-C", str(repo_path), "diff", "--name-only", f"{base_ref}..{head_ref}"],
                capture_output=True,
                text=True,
                timeout=8.0,
            )
        if proc.returncode == 0:
            for ln in (proc.stdout or "").splitlines():
                p = ln.strip()
                if p and p not in seen:
                    seen.add(p)
                    changed.append(p)
        if include_working_tree:
            st = subprocess.run(
                ["git", "-C", str(repo_path), "status", "--porcelain"],
                capture_output=True,
                text=True,
                timeout=8.0,
            )
            if st.returncode == 0:
                for ln in (st.stdout or "").splitlines():
                    if len(ln) < 4:
                        continue
                    raw_p = ln[3:].strip()
                    if " -> " in raw_p:
                        raw_p = raw_p.split(" -> ", 1)[1].strip()
                    raw_p = raw_p.strip('"')
                    if raw_p and not raw_p.startswith("local/") and raw_p not in seen:
                        seen.add(raw_p)
                        changed.append(raw_p)
    except Exception:
        pass
    return changed


def _collect_pending_qa_batches(
    db: FleetDB,
    *,
    task_id: str | None = None,
) -> list[tuple[str, list[str]]]:
    """Return priority-ordered (task_id, pending_pre_impl_subtask_ids) batches needing independent QA."""
    all_tasks = db.list_tasks(include_done=False)
    eligible_tasks = [
        t
        for t in all_tasks
        if (task_id is None or t["id"] == task_id)
        and t.get("status") not in ("paused", "done", "cancelled", "archived", "deleting", "archiving")
    ]
    eligible_tasks.sort(key=lambda t: (int(t.get("priority", 2)), str(t.get("created_at") or ""), t["id"]))

    batches: list[tuple[str, list[str]]] = []
    for t in eligible_tasks:
        tid = t["id"]
        t_subs = db.list_subtasks(tid)
        active_qa_subs = [
            s
            for s in t_subs
            if s.get("subtask_kind") == "qa_design"
            and s.get("status") in ("running", "blocked", "verifying")
        ]
        active_covered: set[str] = set()
        has_task_level_qa = False
        for qa_s in active_qa_subs:
            meta = _parse_qa_design_meta(qa_s)
            if meta["mode"] in ("pre_impl", ""):
                if meta["target"] == tid and not meta["covered"]:
                    has_task_level_qa = True
                active_covered.update(meta["covered"])
        if has_task_level_qa:
            continue
        pending_sids = [
            s["id"]
            for s in t_subs
            if s.get("subtask_kind", "task") == "task"
            and s.get("status") in ("pending", "ready")
            and s.get("qa_mode") == "pre_impl"
            and s.get("qa_status") == "pending"
            and s["id"] not in active_covered
        ]
        if pending_sids:
            batches.append((tid, pending_sids))
    return batches


def _find_qa_covered_subtasks(
    db: FleetDB,
    qa_sub: dict[str, Any],
) -> list[dict[str, Any]]:
    """Resolve core subtasks covered by a qa_design auxiliary subtask."""
    meta = _parse_qa_design_meta(qa_sub)
    t_subs = db.list_subtasks(qa_sub["task_id"])
    by_id = {s["id"]: s for s in t_subs if s.get("subtask_kind", "task") == "task"}
    covered_ids: list[str] = []
    seen: set[str] = set()

    for cid in meta.get("covered") or []:
        if cid in by_id and cid not in seen:
            seen.add(cid)
            covered_ids.append(cid)
    for s in t_subs:
        if (
            s.get("subtask_kind", "task") == "task"
            and s.get("qa_agent_subtask_id") == qa_sub["id"]
            and s["id"] not in seen
        ):
            seen.add(s["id"])
            covered_ids.append(s["id"])
    target_id = str(meta.get("target") or "")
    if not covered_ids and target_id in by_id and target_id not in seen:
        covered_ids.append(target_id)
    return [by_id[cid] for cid in covered_ids]


def _collect_qa_deliverable_paths(
    cfg: FleetConfig,
    task_id: str,
    target_subtasks: list[dict[str, Any]],
) -> list[str]:
    """Collect concrete deliverable document paths (artifacts, worktree docs, archived docs) for post_design QA."""
    paths: list[str] = []
    seen: set[str] = set()

    def _add(p: str) -> None:
        s = str(p or "").strip()
        if s and s not in seen:
            seen.add(s)
            paths.append(s)

    for sub in target_subtasks:
        wt_path = Path(sub["worktree_path"]) if sub.get("worktree_path") else None
        arch_dir = cfg.artifacts_dir / task_id / sub["id"]
        for raw_art in sub.get("artifacts") or []:
            art = str(raw_art).strip()
            if not art or re.fullmatch(r"[0-9a-fA-F]{7,40}", art):
                continue
            ap = Path(art)
            if ap.is_absolute():
                _add(str(ap))
            else:
                rel = art.lstrip("/")
                if wt_path and (wt_path / rel).exists():
                    _add(str(wt_path / rel))
                elif arch_dir.exists() and (arch_dir / rel).exists():
                    _add(str(arch_dir / rel))
                else:
                    _add(art)

        if wt_path and wt_path.exists():
            for raw_sc in sub.get("write_scope") or []:
                norm_sc = normalize_scope_entry(str(raw_sc))
                if not norm_sc or norm_sc in ("*", "."):
                    continue
                cand = wt_path / norm_sc
                if cand.is_file():
                    _add(str(cand))
                elif cand.is_dir():
                    added_dir = 0
                    for child in sorted(cand.rglob("*")):
                        if child.is_file() and child.suffix.lower() in _REF_DOC_EXTS:
                            _add(str(child))
                            added_dir += 1
                            if added_dir >= 10:
                                break

        if arch_dir.exists():
            for child in sorted(arch_dir.rglob("*")):
                if child.is_file() and child.suffix.lower() in _REF_DOC_EXTS:
                    _add(str(child))

    return paths


def _finalize_verified_subtask_done(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    sub: dict[str, Any],
    *,
    auto_dispatch: bool = False,
) -> dict[str, Any]:
    """Finalize a verifying subtask as done: archive untracked deliverables, close tab, reclaim worktree, wake waiters."""
    subtask_id = sub["id"]
    wt_path = Path(sub["worktree_path"]) if sub.get("worktree_path") else None
    final_artifacts = list(sub.get("artifacts") or [])
    preserve_worktree = False
    is_pool_slot, _ = _is_slot_path_for_db(cfg, db, wt_path)

    if (cfg.auto_cleanup_done_worktree or is_pool_slot) and wt_path and wt_path.exists():
        archived_paths, preserve_worktree, archive_note = archive_untracked_artifacts(
            worktree_path=wt_path,
            archive_dir=cfg.artifacts_dir,
            declared_artifacts=final_artifacts,
            task_id=sub["task_id"],
            subtask_id=subtask_id,
        )
        if archived_paths:
            for ap in archived_paths:
                if ap not in final_artifacts:
                    final_artifacts.append(ap)
            db.add_event("artifacts_archived", archive_note, task_id=sub["task_id"], subtask_id=subtask_id)
        elif preserve_worktree and is_pool_slot:
            moved_items, preserved_dir = _preserve_pool_slot_large_artifacts(
                wt_path=wt_path,
                archive_dir=cfg.artifacts_dir,
                task_id=sub["task_id"],
                subtask_id=subtask_id,
                declared_artifacts=final_artifacts,
            )
            if str(preserved_dir) not in final_artifacts:
                final_artifacts.append(str(preserved_dir))
            db.add_event(
                "pool_artifacts_preserved",
                (
                    f"Moved large untracked artifacts ({', '.join(moved_items) or 'none'}) "
                    f"from pool slot {wt_path} to {preserved_dir}; releasing slot"
                ),
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )
            preserve_worktree = False
        elif preserve_worktree and archive_note:
            db.add_event("worktree_preserved", archive_note, task_id=sub["task_id"], subtask_id=subtask_id)

    db.update_subtask(
        subtask_id,
        status="done",
        finished_at=utc_now(),
        waiting_on=[],
        scope_violations=[],
        artifacts=final_artifacts,
    )
    invalidate_repo_changes_cache(sub["task_id"])
    db.recompute_task_status(sub["task_id"])

    if sub.get("pane_id"):
        try:
            herdr.pane_report_metadata(sub["pane_id"], tokens={"report": "done"})
        except Exception:
            pass

    close_tab = sub.get("tab_id") if cfg.auto_close_done_agent else None
    rm_wt = sub.get("worktree_path") if (cfg.auto_cleanup_done_worktree or is_pool_slot) else None
    repo_cfg_cleanup = cfg.repos.get(sub["repo"])
    repo_path_str = str(repo_cfg_cleanup.path) if (rm_wt and repo_cfg_cleanup) else ""
    repo_seed_symlinks = list(repo_cfg_cleanup.seed_symlinks) if repo_cfg_cleanup else None

    if is_pool_slot and rm_wt and not isinstance(herdr, HerdrClient):
        if close_tab:
            closer = getattr(herdr, "tab_close", None)
            if callable(closer):
                try:
                    closer(close_tab)
                except Exception:
                    pass
        reclaim_worktree(
            cfg,
            db,
            sub["repo"],
            rm_wt,
            force=True,
            last_branch=sub.get("branch") or "",
        )
        upd: dict[str, Any] = {"worktree_path": None}
        if close_tab:
            upd["pane_id"] = None
            upd["tab_id"] = None
            upd["herdr_status"] = "cleaned"
        db.update_subtask(subtask_id, **upd)
    elif preserve_worktree and wt_path and wt_path.exists():
        prune_build_caches(wt_path)
        if close_tab:
            _schedule_post_done_cleanup(herdr, tab_id=close_tab)
            db.update_subtask(subtask_id, pane_id=None, tab_id=None, herdr_status="cleaned")
    elif is_pool_slot and rm_wt:
        _schedule_post_done_cleanup(
            herdr,
            tab_id=close_tab,
            repo_path=repo_path_str,
            worktree_path=rm_wt,
            is_pool_slot=True,
            config_path=str(cfg.config_path),
            state_dir=str(cfg.state_dir),
            repo_name=sub["repo"],
            last_branch=sub.get("branch") or "",
            auto_dispatch=bool(auto_dispatch),
        )
        upd = {"worktree_path": None}
        if close_tab:
            upd["pane_id"] = None
            upd["tab_id"] = None
            upd["herdr_status"] = "cleaned"
        db.update_subtask(subtask_id, **upd)
    elif close_tab or (rm_wt and repo_path_str):
        _schedule_post_done_cleanup(
            herdr,
            tab_id=close_tab,
            repo_path=repo_path_str,
            worktree_path=rm_wt or "",
            seed_symlinks=repo_seed_symlinks,
        )
        upd = {}
        if close_tab:
            upd["pane_id"] = None
            upd["tab_id"] = None
            upd["herdr_status"] = "cleaned"
        if rm_wt and repo_path_str:
            upd["worktree_path"] = None
        if upd:
            db.update_subtask(subtask_id, **upd)

    woken = _wake_ready_waiters(cfg, db, herdr)
    if cfg.auto_cleanup_done_worktree:
        task_now = db.get_task(sub["task_id"])
        if task_now and task_now.get("status") == "done":
            reclaimed_integ = _cleanup_task_integration_worktrees(
                cfg, sub["task_id"], db.list_subtasks(sub["task_id"])
            )
            if reclaimed_integ:
                db.add_event(
                    "integration_worktree_cleaned",
                    f"Reclaimed {len(reclaimed_integ)} temporary integration worktree(s) for completed {sub['task_id']}",
                    task_id=sub["task_id"],
                )
    return {"subtask_id": subtask_id, "woken": woken}


def spawn_qa_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    target_id: str,
    *,
    mode: str = "",
    subtask_ids: list[str] | None = None,
    profile_name: str = "",
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Spawn an independent senior QA Agent for pre_impl test design or post_design zero-trust audit."""
    clean_target = str(target_id or "").strip()
    if not clean_target:
        raise ValueError("target_id is required")

    task = db.get_task(clean_target)
    target_sub = None if task is not None else db.get_subtask(clean_target)
    if task is None and target_sub is None:
        raise ValueError(f"Task or subtask not found: {target_id}")

    raw_mode = str(mode or "").strip().lower()
    if raw_mode and raw_mode not in ("pre_impl", "post_design"):
        raise ValueError(f"Invalid QA mode '{mode}'. Expected 'pre_impl' or 'post_design'")

    if task is not None:
        all_task_subs = db.list_subtasks(task["id"])
        core_subs = [s for s in all_task_subs if s.get("subtask_kind", "task") == "task"]
        core_by_id = {s["id"]: s for s in core_subs}
        if subtask_ids:
            target_subtasks: list[dict[str, Any]] = []
            seen_sids: set[str] = set()
            for raw_sid in subtask_ids:
                s_raw = str(raw_sid or "").strip()
                if not s_raw:
                    continue
                norm_sid = s_raw if s_raw in core_by_id else normalize_subtask_id(task["id"], s_raw)
                if norm_sid not in core_by_id:
                    raise ValueError(f"Subtask not found in task {task['id']}: {raw_sid}")
                if norm_sid not in seen_sids:
                    seen_sids.add(norm_sid)
                    target_subtasks.append(core_by_id[norm_sid])
        elif raw_mode == "post_design":
            target_subtasks = [
                s for s in core_subs if s.get("qa_mode") == "post_design" or s.get("status") == "verifying"
            ]
        else:
            target_subtasks = [
                s
                for s in core_subs
                if s.get("qa_mode") == "pre_impl"
                and s.get("qa_status") in ("pending", "failed", "blocked")
                and s.get("status") in ("pending", "ready")
            ]
            if not target_subtasks:
                target_subtasks = [
                    s
                    for s in core_subs
                    if s.get("qa_mode") != "none" and s.get("status") not in ("done", "cancelled", "dismissed")
                ]
        if not target_subtasks:
            raise ValueError(f"No eligible subtasks found for QA design in task {task['id']}")
        if raw_mode:
            eff_mode = raw_mode
        elif all(s.get("qa_mode") == "post_design" for s in target_subtasks) and any(
            s.get("status") in ("verifying", "done") for s in target_subtasks
        ):
            eff_mode = "post_design"
        else:
            eff_mode = "pre_impl"
    else:
        if target_sub is None:
            raise ValueError(f"Subtask not found: {clean_target}")
        if target_sub.get("subtask_kind") == "qa_design":
            raise ValueError(f"Cannot spawn QA agent targeting another qa_design subtask: {clean_target}")
        task = db.get_task(target_sub["task_id"])
        if not task:
            raise ValueError(f"Task not found: {target_sub['task_id']}")
        all_task_subs = db.list_subtasks(task["id"])
        target_subtasks = [target_sub]
        if raw_mode:
            eff_mode = raw_mode
        elif target_sub.get("qa_mode") == "post_design" or target_sub.get("status") == "verifying":
            eff_mode = "post_design"
        else:
            eff_mode = "pre_impl"

    try:
        snap = herdr.snapshot()
        if not snap:
            return {"started": False, "reason": "herdr not connected"}
    except Exception as exc:
        return {"started": False, "reason": f"herdr unavailable: {exc}"}

    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        return {"started": False, "reason": f"host resource guard: {', '.join(host_res.reasons)}"}

    preferred = (
        str(profile_name or "").strip()
        or cfg.qa_profile
        or cfg.planner_profile
        or cfg.coordinator_profile
    )
    if preferred not in cfg.profiles:
        preferred = cfg.planner_profile if cfg.planner_profile in cfg.profiles else cfg.coordinator_profile

    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    active_statuses = {"running", "blocked", "verifying"}
    profile_counts: dict[str, int] = {}
    pool_counts: dict[str, int] = {}
    for s in db.list_subtasks():
        if s["status"] in active_statuses:
            p = s.get("assigned_profile") or s["profile"]
            profile_counts[p] = profile_counts.get(p, 0) + 1
            p_cfg = cfg.profiles.get(p)
            if p_cfg and p_cfg.auth_pool:
                pool_counts[p_cfg.auth_pool] = pool_counts.get(p_cfg.auth_pool, 0) + 1

    eff_profile_name = (
        _resolve_profile_slot(
            cfg,
            preferred,
            profile_counts,
            cfg.max_active_agents,
            pool_counts=pool_counts,
            pool_states=pool_states,
            profile_usage=profile_usage,
        )
        or preferred
    )
    profile = (
        cfg.profiles.get(eff_profile_name)
        or cfg.profiles.get(cfg.qa_profile)
        or cfg.profiles.get(cfg.planner_profile)
        or cfg.profiles.get(cfg.coordinator_profile)
    )
    if not profile:
        return {"started": False, "reason": f"qa profile not found: {preferred}"}
    eff_profile_name = profile.name

    qa_subtask_id = db.next_qa_design_id(clean_target)
    short_qid = qa_subtask_id.replace(f"{task['id']}-", "", 1)
    live_names = {str(a.get("name") or "") for a in (snap.get("agents") or [])}
    agent_name = make_agent_name(task["id"], short_qid, profile.label)
    suffix_n = 2
    while agent_name in live_names:
        agent_name = make_agent_name(task["id"], f"{short_qid}-{suffix_n}", profile.label)
        suffix_n += 1

    planners_ws_id = ""
    for ws in snap.get("workspaces") or []:
        if ws.get("label") == "fleet-planners" and ws.get("workspace_id"):
            planners_ws_id = ws["workspace_id"]
            break

    covered_ids = [s["id"] for s in target_subtasks]
    env = {
        **profile.env,
        "HERDR_FLEET_ROLE": "qa",
        "HERDR_FLEET_TASK": task["id"],
        "HERDR_FLEET_SUBTASK": qa_subtask_id,
        "HERDR_FLEET_QA_TARGET": clean_target,
        "HERDR_FLEET_QA_MODE": eff_mode,
        "HERDR_FLEET_MODEL": profile.label,
    }
    created_ws = False
    if planners_ws_id:
        tab_id, pane_id = herdr.tab_create(
            workspace_id=planners_ws_id,
            cwd=Path.home(),
            label=f"{short_qid}-qa",
            env=env,
            focus=False,
        )
        ws_id = planners_ws_id
    else:
        ws_id, tab_id, pane_id = herdr.workspace_create(
            cwd=Path.home(),
            label="fleet-planners",
            env=env,
            focus=False,
        )
        created_ws = True

    unique_repos = list(dict.fromkeys(s["repo"] for s in target_subtasks if s.get("repo")))
    qa_repo = unique_repos[0] if len(unique_repos) == 1 else task["repo"]
    qa_base_branch = target_subtasks[0].get("base_branch") or "main"
    target_qa_status = "designing" if eff_mode == "pre_impl" else "auditing"
    qa_title = (
        f"QA 用例设计: {clean_target}" if eff_mode == "pre_impl" else f"QA 零信任设计审计: {clean_target}"
    )

    db.upsert_subtask(
        qa_subtask_id,
        task["id"],
        qa_title,
        qa_repo,
        base_branch=qa_base_branch,
        profile=eff_profile_name,
        prompt=f"mode={eff_mode}\ntarget={clean_target}\ncovered={','.join(covered_ids)}",
        subtask_kind="qa_design",
        qa_mode=eff_mode,
        qa_status=target_qa_status,
    )
    db.update_subtask(
        qa_subtask_id,
        assigned_profile=eff_profile_name,
        agent_name=agent_name,
        agent_kind=profile.kind,
        pane_id=pane_id,
        tab_id=tab_id,
        workspace_id=ws_id,
        herdr_status="working",
        status="running",
        started_at=utc_now(),
    )
    for s in target_subtasks:
        db.update_subtask(
            s["id"],
            qa_mode=s.get("qa_mode") or eff_mode,
            qa_status=target_qa_status,
            qa_agent_subtask_id=qa_subtask_id,
        )

    try:
        herdr.agent_start(
            name=agent_name,
            kind=profile.kind,
            pane_id=pane_id,
            agent_args=_build_effective_agent_args(cfg, profile, agent_name, Path.home()),
        )
        herdr.pane_report_metadata(
            pane_id,
            title=f"{short_qid} {'QADesign' if eff_mode == 'pre_impl' else 'QAAudit'}",
            display_agent=profile.label,
            tokens={
                "task": task["id"],
                "subtask": short_qid,
                "role": "qa",
                "mode": eff_mode,
                "model": profile.label,
                "profile": eff_profile_name,
            },
        )
        all_write_scopes: list[str] = []
        all_declared_modules: list[str] = []
        for s in target_subtasks:
            for ws_item in s.get("write_scope") or []:
                if ws_item not in all_write_scopes:
                    all_write_scopes.append(ws_item)
            for mod_item in s.get("modules") or []:
                if mod_item not in all_declared_modules:
                    all_declared_modules.append(mod_item)
        eff_repo = unique_repos[0] if len(unique_repos) == 1 else ""
        combined_prompt_text = "\n\n".join(str(s.get("prompt") or "") for s in target_subtasks)
        ctx_bundle = build_qa_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            repo=eff_repo,
            write_scope=all_write_scopes,
            declared_modules=all_declared_modules,
            title=task["title"],
            description=task.get("description") or "",
            prompt_text=combined_prompt_text,
        )
        db.update_subtask(qa_subtask_id, injected_contexts=ctx_bundle["injected"])

        deliverable_paths = (
            _collect_qa_deliverable_paths(cfg, task["id"], target_subtasks)
            if eff_mode == "post_design"
            else []
        )
        brief_text = build_qa_design_prompt(
            task,
            target_subtasks,
            cfg,
            mode=eff_mode,
            qa_subtask_id=qa_subtask_id,
            target_id=clean_target,
            context_block=ctx_bundle["markdown"],
            all_subtasks=all_task_subs,
            deliverable_paths=deliverable_paths,
        )
        brief_path = _write_brief(cfg, f"{qa_subtask_id}.md", brief_text)
        deliver_label = (
            f"请立即读取并执行 {clean_target} 的独立 QA 用例设计任务书"
            if eff_mode == "pre_impl"
            else f"请立即读取并执行 {clean_target} 的零信任设计对抗审计任务书"
        )
        _deliver_brief(herdr, agent_name, brief_path, deliver_label)
    except Exception as exc:
        fail_summary = f"Failed to start QA agent ({agent_name}): {exc}"
        db.update_subtask(
            qa_subtask_id,
            status="failed",
            herdr_status="exited",
            pane_id=None,
            tab_id=None,
            qa_status="failed",
            qa_summary=fail_summary,
            summary=fail_summary,
            finished_at=utc_now(),
        )
        for s in target_subtasks:
            db.update_subtask(
                s["id"],
                qa_status="failed",
                qa_summary=fail_summary,
            )
        db.add_event(
            "qa_design_failed",
            f"Failed to start QA agent {agent_name} ({eff_mode}) for {clean_target}: {exc}",
            task_id=task["id"],
            subtask_id=qa_subtask_id,
        )
        if created_ws:
            try:
                herdr.workspace_close(ws_id)
            except Exception:
                pass
        elif tab_id:
            try:
                herdr.tab_close(tab_id)
            except Exception:
                pass
        raise

    db.record_dispatch(eff_profile_name, profile.auth_pool)
    ctx_ids = [c["id"] for c in (ctx_bundle.get("injected") or [])]
    ctx_note = f" | contexts={','.join(ctx_ids)}" if ctx_ids else ""
    db.add_event(
        "qa_design_started",
        f"Started independent QA agent {agent_name} ({profile.label}, mode={eff_mode}) for {clean_target} covering {', '.join(covered_ids)}{ctx_note}",
        task_id=task["id"],
        subtask_id=qa_subtask_id,
    )
    return {
        "started": True,
        "qa_subtask_id": qa_subtask_id,
        "mode": eff_mode,
        "target_id": clean_target,
        "covered_subtasks": covered_ids,
        "agent_name": agent_name,
        "pane_id": pane_id,
        "profile": eff_profile_name,
    }


def dispatch_qa_agents(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    task_id: str | None = None,
    resource_probe_fn=None,
) -> list[dict[str, Any]]:
    """Batch-launch independent QA agents for tasks with pending pre_impl subtasks."""
    batches = _collect_pending_qa_batches(db, task_id=task_id)
    launched: list[dict[str, Any]] = []
    for tid, pending_sids in batches:
        try:
            res = spawn_qa_agent(
                cfg,
                db,
                herdr,
                tid,
                mode="pre_impl",
                subtask_ids=pending_sids,
                resource_probe_fn=resource_probe_fn,
            )
        except Exception:
            continue
        if not res.get("started"):
            reason = str(res.get("reason") or "")
            if any(k in reason for k in ("host resource guard", "herdr not connected", "herdr unavailable")):
                break
            continue
        launched.append(res)
    return launched


def publish_qa_design(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    target_id: str,
    test_cases: list[Any] | None = None,
    subtask_test_cases: dict[str, list[Any]] | None = None,
    summary: str = "",
    verdict: str = "approved",
    close_qa_agent: bool = True,
    auto_dispatch: bool | None = None,
) -> dict[str, Any]:
    """Publish independent QA test cases or post_design audit verdict, close QA agent, and unblock/dispatch."""
    eff_verdict = str(verdict or "approved").strip().lower()
    if eff_verdict not in ("approved", "needs_revision"):
        raise ValueError(f"Invalid QA verdict '{verdict}'. Expected 'approved' or 'needs_revision'")

    clean_target = str(target_id or "").strip()
    if not clean_target:
        raise ValueError("target_id is required")

    task = db.get_task(clean_target)
    sub = None if task is not None else db.get_subtask(clean_target)
    if sub is not None and sub.get("subtask_kind") == "qa_design":
        meta = _parse_qa_design_meta(sub)
        redirect_target = str(meta.get("target") or sub["task_id"]).strip()
        task = db.get_task(redirect_target)
        sub = None if task is not None else db.get_subtask(redirect_target)
        clean_target = redirect_target

    if task is None and sub is None:
        raise ValueError(f"Task or subtask not found: {target_id}")

    task_id = task["id"] if task is not None else sub["task_id"]  # type: ignore[index]
    all_task_subs = db.list_subtasks(task_id)
    core_by_id = {s["id"]: s for s in all_task_subs if s.get("subtask_kind", "task") == "task"}

    cases_by_sub: dict[str, list[Any]] = {}
    if subtask_test_cases is not None:
        if not isinstance(subtask_test_cases, dict) or not subtask_test_cases:
            raise ValueError("subtask_test_cases must be a non-empty mapping of subtask_id -> test_cases")
        for raw_sid, raw_cases in subtask_test_cases.items():
            s_key = str(raw_sid or "").strip()
            norm_sid = s_key if s_key in core_by_id else normalize_subtask_id(task_id, s_key)
            if norm_sid not in core_by_id:
                existing_other = db.get_subtask(norm_sid)
                if not existing_other:
                    raise ValueError(f"Subtask not found: {raw_sid}")
                core_by_id[norm_sid] = existing_other
            cases_by_sub[norm_sid] = list(raw_cases or [])
    elif sub is not None:
        cases_by_sub[sub["id"]] = list(test_cases or [])
    else:
        eligible = [
            s
            for s in core_by_id.values()
            if s.get("qa_status") in ("pending", "designing", "auditing", "blocked", "failed")
        ]
        if len(eligible) == 1 and test_cases is not None:
            cases_by_sub[eligible[0]["id"]] = list(test_cases)
        else:
            raise ValueError(
                f"subtask_test_cases mapping is required when publishing QA design for task {task_id}"
            )

    # Pre-validate all target entries before mutating DB so invalid empty pre_impl publishes fail atomically
    normalized_entries: list[tuple[str, dict[str, Any], bool, list[dict[str, Any]]]] = []
    for sid, raw_tcs in cases_by_sub.items():
        cur_sub = db.get_subtask(sid)
        if not cur_sub:
            raise ValueError(f"Subtask not found: {sid}")
        is_post_design = (cur_sub.get("status") == "verifying") or (cur_sub.get("qa_mode") == "post_design")
        incoming = normalize_test_cases(raw_tcs, default_source="qa")
        if not is_post_design and eff_verdict == "approved" and not incoming:
            raise ValueError(
                f"QA pre_impl publish for {sid} requires at least one non-empty test case when verdict='approved'"
            )
        if not is_post_design and eff_verdict == "approved":
            merged_for_gate = merge_test_cases(
                cur_sub.get("test_cases") or [],
                incoming,
                preserve_user_cases=True,
            )
            active_for_conciseness = [
                tc
                for tc in merged_for_gate
                if not (
                    str(tc.get("source") or "").strip().lower() == "planner"
                    and str(tc.get("status") or "").strip().lower() == "planned"
                )
            ]
            validate_test_cases_conciseness(sid, active_for_conciseness, stage="qa_publish")
            _enforce_acceptance_gate(
                db,
                cur_sub,
                test_cases=merged_for_gate,
                stage="qa_publish",
            )
        normalized_entries.append((sid, cur_sub, is_post_design, incoming))

    clean_summary = str(summary or "").strip()
    updated_subtasks: list[str] = []
    total_test_cases = 0
    delivered = False
    need_dispatch = False
    modes_seen: set[str] = set()

    # Probe live Herdr snapshot once if any post_design needs_revision entry needs worker delivery
    live_agent_names: set[str] = set()
    live_pane_ids: set[str] = set()
    herdr_snap_ok = False
    if eff_verdict == "needs_revision" and any(is_pd for _, _, is_pd, _ in normalized_entries):
        try:
            snap = herdr.snapshot()
            if snap:
                herdr_snap_ok = True
                live_agent_names = {
                    str(a.get("name") or "") for a in (snap.get("agents") or []) if a.get("name")
                }
                live_pane_ids = {
                    str(p.get("pane_id") or "") for p in (snap.get("panes") or []) if p.get("pane_id")
                }
        except Exception:
            herdr_snap_ok = False

    for sid, cur_sub, is_post_design, incoming in normalized_entries:
        modes_seen.add("post_design" if is_post_design else "pre_impl")
        merged_tcs = (
            merge_test_cases(cur_sub.get("test_cases") or [], incoming, preserve_user_cases=True)
            if incoming
            else list(cur_sub.get("test_cases") or [])
        )
        new_round = int(cur_sub.get("qa_round") or 0) + 1
        total_test_cases += len(merged_tcs)
        updated_subtasks.append(sid)

        if not is_post_design:
            db.update_subtask(
                sid,
                test_cases=merged_tcs,
                qa_status="ready",
                qa_summary=clean_summary,
                qa_round=new_round,
            )
            db.add_event(
                "qa_design_published",
                f"QA published {len(incoming)} test case(s) for {sid} (round={new_round}): {clean_summary or '(no summary)'}",
                task_id=cur_sub["task_id"],
                subtask_id=sid,
            )
            need_dispatch = True
        elif eff_verdict == "approved":
            db.update_subtask(
                sid,
                test_cases=merged_tcs,
                qa_status="verified",
                qa_summary=clean_summary,
                qa_round=new_round,
            )
            db.add_event(
                "qa_audit_approved",
                f"QA post_design approved {sid} (round={new_round}): {clean_summary or '(no summary)'}",
                task_id=cur_sub["task_id"],
                subtask_id=sid,
            )
            if cur_sub.get("status") == "verifying":
                fresh_sub = db.get_subtask(sid) or cur_sub
                _finalize_verified_subtask_done(
                    cfg,
                    db,
                    herdr,
                    fresh_sub,
                    auto_dispatch=bool(cfg.auto_dispatch_on_report if auto_dispatch is None else auto_dispatch),
                )
                need_dispatch = True
        else:
            corrections = list(cur_sub.get("corrections") or [])
            corrections.append(
                {
                    "ts": utc_now(),
                    "author": "qa",
                    "message": clean_summary or "独立资深 QA 零信任审计发现实码冲突或设计漏洞，需修订",
                    "added_tests": [t["id"] for t in incoming],
                }
            )
            msg_text = build_correction_message(
                sid,
                author="qa",
                comment=clean_summary,
                added_tests=incoming,
            )
            live_target = str(cur_sub.get("agent_name") or cur_sub.get("pane_id") or "").strip()
            is_worker_online = bool(
                live_target
                and cur_sub.get("herdr_status") != "exited"
                and (
                    not herdr_snap_ok
                    or (cur_sub.get("agent_name") in live_agent_names)
                    or (cur_sub.get("pane_id") in live_pane_ids)
                )
            )
            worker_delivered = False
            if is_worker_online and herdr_snap_ok:
                try:
                    send_message_to_agent(herdr, target=live_target, message=msg_text)
                    worker_delivered = True
                    delivered = True
                except Exception:
                    worker_delivered = False

            upd_rev: dict[str, Any] = {
                "test_cases": merged_tcs,
                "qa_status": "needs_revision",
                "qa_summary": clean_summary,
                "qa_round": new_round,
                "corrections": corrections,
                "status": "running" if worker_delivered else "blocked",
            }
            if worker_delivered:
                upd_rev["herdr_status"] = "working"
                upd_rev["started_at"] = utc_now()
            else:
                upd_rev["summary"] = clean_summary or f"QA 审计打回需修订（round={new_round}）"
            db.update_subtask(sid, **upd_rev)
            db.recompute_task_status(cur_sub["task_id"])
            db.add_event(
                "qa_audit_needs_revision",
                f"QA post_design needs_revision for {sid} (round={new_round}, delivered={worker_delivered}): {clean_summary or '(no summary)'}",
                task_id=cur_sub["task_id"],
                subtask_id=sid,
            )

    closed_qa_agents: list[str] = []
    if close_qa_agent:
        updated_set = set(updated_subtasks)
        fresh_task_subs = db.list_subtasks(task_id)
        fresh_by_id = {s["id"]: s for s in fresh_task_subs}
        referenced_qa_ids = {
            str(fresh_by_id[sid].get("qa_agent_subtask_id") or "")
            for sid in updated_subtasks
            if sid in fresh_by_id and fresh_by_id[sid].get("qa_agent_subtask_id")
        }
        for qa_s in fresh_task_subs:
            if qa_s.get("subtask_kind") != "qa_design":
                continue
            if qa_s.get("status") in ("done", "failed", "dismissed", "cancelled"):
                continue
            meta = _parse_qa_design_meta(qa_s)
            cov = list(meta.get("covered") or [])
            matches_target = meta.get("target") == clean_target
            matches_ref = qa_s["id"] in referenced_qa_ids
            matches_cov = bool(set(cov) & updated_set)
            if not (matches_target or matches_ref or matches_cov):
                continue
            if not matches_target and cov:
                all_cov_resolved = all(
                    (fresh_by_id.get(cid) or {}).get("qa_status") not in ("pending", "designing", "auditing")
                    for cid in cov
                )
                if not all_cov_resolved:
                    continue
            tab_id = qa_s.get("tab_id")
            if tab_id:
                _schedule_post_done_cleanup(herdr, tab_id=tab_id)
            qa_final_status = "verified" if eff_verdict == "approved" else "needs_revision"
            db.update_subtask(
                qa_s["id"],
                status="done",
                qa_status=qa_final_status,
                qa_summary=clean_summary,
                summary=f"{eff_verdict}: {clean_summary}"[:200] if clean_summary else eff_verdict,
                finished_at=utc_now(),
                pane_id=None,
                tab_id=None,
                herdr_status="cleaned",
            )
            closed_qa_agents.append(qa_s["id"])

    should_dispatch = cfg.auto_dispatch_on_report if auto_dispatch is None else bool(auto_dispatch)
    dispatched = None
    if should_dispatch and need_dispatch:
        dispatched = dispatch_ready(cfg, db, herdr)

    eff_overall_mode = (
        next(iter(modes_seen))
        if len(modes_seen) == 1
        else ("post_design" if "post_design" in modes_seen else "pre_impl")
    )
    return {
        "target_id": clean_target,
        "mode": eff_overall_mode,
        "verdict": eff_verdict,
        "updated_subtasks": updated_subtasks,
        "total_test_cases": total_test_cases,
        "closed_qa_agents": closed_qa_agents,
        "delivered": delivered,
        "dispatched": dispatched,
    }


def block_qa_design(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    target_id: str,
    summary: str,
    status: str = "blocked",
) -> dict[str, Any]:
    """Mark an independent QA agent and its covered core subtasks as blocked or failed with a clear summary."""
    eff_status = str(status or "blocked").strip().lower()
    if eff_status not in ("blocked", "failed"):
        raise ValueError(f"Invalid QA block status '{status}'. Expected 'blocked' or 'failed'")

    clean_target = str(target_id or "").strip()
    if not clean_target:
        raise ValueError("target_id is required")
    clean_summary = str(summary or "").strip() or (
        "QA 阻塞：等待补充上下文" if eff_status == "blocked" else "QA 异常失败"
    )

    sub = db.get_subtask(clean_target)
    task = None if sub is not None else db.get_task(clean_target)
    if sub is None and task is None:
        raise ValueError(f"Task or subtask not found: {target_id}")

    qa_subs: list[dict[str, Any]] = []
    covered_subs: list[dict[str, Any]] = []
    if sub is not None and sub.get("subtask_kind") == "qa_design":
        task_id = sub["task_id"]
        qa_subs = [sub]
        covered_subs = _find_qa_covered_subtasks(db, sub)
    elif sub is not None:
        task_id = sub["task_id"]
        covered_subs = [sub]
        for s in db.list_subtasks(task_id):
            if s.get("subtask_kind") != "qa_design":
                continue
            if s.get("status") in ("done", "dismissed", "cancelled"):
                continue
            meta = _parse_qa_design_meta(s)
            if (
                s["id"] == sub.get("qa_agent_subtask_id")
                or meta.get("target") == clean_target
                or clean_target in (meta.get("covered") or [])
            ):
                qa_subs.append(s)
    else:
        if task is None:
            raise ValueError(f"Task not found: {clean_target}")
        task_id = task["id"]
        t_subs = db.list_subtasks(task_id)
        qa_subs = [
            s
            for s in t_subs
            if s.get("subtask_kind") == "qa_design"
            and s.get("status") not in ("done", "dismissed", "cancelled")
        ]
        seen_cov: set[str] = set()
        for qa_s in qa_subs:
            for cs in _find_qa_covered_subtasks(db, qa_s):
                if cs["id"] not in seen_cov:
                    seen_cov.add(cs["id"])
                    covered_subs.append(cs)
        if not covered_subs:
            covered_subs = [
                s
                for s in t_subs
                if s.get("subtask_kind", "task") == "task"
                and s.get("qa_status") in ("pending", "designing", "auditing", "blocked", "failed")
            ]

    updated_qa_agents: list[str] = []
    for qa_s in qa_subs:
        upd_qa: dict[str, Any] = {
            "status": eff_status,
            "qa_status": eff_status,
            "qa_summary": clean_summary,
            "summary": clean_summary,
        }
        if eff_status == "failed":
            upd_qa["finished_at"] = utc_now()
        db.update_subtask(qa_s["id"], **upd_qa)
        updated_qa_agents.append(qa_s["id"])

    updated_subtasks: list[str] = []
    for cs in covered_subs:
        db.update_subtask(
            cs["id"],
            qa_status=eff_status,
            qa_summary=clean_summary,
        )
        updated_subtasks.append(cs["id"])

    db.add_event(
        f"qa_design_{eff_status}",
        f"QA {eff_status} for {clean_target}: {clean_summary}",
        task_id=task_id,
        subtask_id=updated_qa_agents[0] if updated_qa_agents else (updated_subtasks[0] if updated_subtasks else None),
    )
    db.recompute_task_status(task_id)
    return {
        "target_id": clean_target,
        "task_id": task_id,
        "status": eff_status,
        "summary": clean_summary,
        "updated_subtasks": updated_subtasks,
        "updated_qa_agents": updated_qa_agents,
    }


def skip_qa_gate(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    target_id: str,
    reason: str = "",
    auto_dispatch: bool | None = None,
) -> dict[str, Any]:
    """Manually skip the QA gate for a task or subtask, close active QA tabs, finalize verifying subtasks, and dispatch."""
    clean_target = str(target_id or "").strip()
    if not clean_target:
        raise ValueError("target_id is required")
    clean_reason = str(reason or "").strip() or "已手动跳过 QA 门禁"

    sub = db.get_subtask(clean_target)
    task = None if sub is not None else db.get_task(clean_target)
    if sub is None and task is None:
        raise ValueError(f"Task or subtask not found: {target_id}")

    target_subs: list[dict[str, Any]] = []
    qa_subs: list[dict[str, Any]] = []
    if sub is not None and sub.get("subtask_kind") == "qa_design":
        task_id = sub["task_id"]
        qa_subs = [sub]
        target_subs = _find_qa_covered_subtasks(db, sub)
    elif sub is not None:
        task_id = sub["task_id"]
        target_subs = [sub]
        for s in db.list_subtasks(task_id):
            if s.get("subtask_kind") != "qa_design":
                continue
            if s.get("status") in ("done", "dismissed", "cancelled"):
                continue
            meta = _parse_qa_design_meta(s)
            if (
                s["id"] == sub.get("qa_agent_subtask_id")
                or meta.get("target") == clean_target
                or clean_target in (meta.get("covered") or [])
            ):
                qa_subs.append(s)
    else:
        if task is None:
            raise ValueError(f"Task not found: {clean_target}")
        task_id = task["id"]
        t_subs = db.list_subtasks(task_id)
        target_subs = [
            s
            for s in t_subs
            if s.get("subtask_kind", "task") == "task"
            and (
                s.get("qa_status") in ("pending", "designing", "auditing", "blocked", "failed", "needs_revision")
                or s.get("status") == "verifying"
            )
        ]
        if not target_subs:
            target_subs = [
                s
                for s in t_subs
                if s.get("subtask_kind", "task") == "task" and s.get("status") in ("pending", "ready")
            ]
        qa_subs = [
            s
            for s in t_subs
            if s.get("subtask_kind") == "qa_design"
            and s.get("status") not in ("done", "dismissed", "cancelled")
        ]

    should_dispatch = cfg.auto_dispatch_on_report if auto_dispatch is None else bool(auto_dispatch)
    skipped_subtasks: list[str] = []
    finalized_subtasks: list[str] = []
    for ts in target_subs:
        db.update_subtask(
            ts["id"],
            qa_status="skipped",
            qa_summary=clean_reason,
        )
        skipped_subtasks.append(ts["id"])
        if ts.get("status") == "verifying":
            fresh_ts = db.get_subtask(ts["id"]) or ts
            _finalize_verified_subtask_done(
                cfg,
                db,
                herdr,
                fresh_ts,
                auto_dispatch=should_dispatch,
            )
            finalized_subtasks.append(ts["id"])

    closed_qa_agents: list[str] = []
    for qa_s in qa_subs:
        tab_id = qa_s.get("tab_id")
        if tab_id:
            _schedule_post_done_cleanup(herdr, tab_id=tab_id)
        db.update_subtask(
            qa_s["id"],
            status="done",
            qa_status="skipped",
            qa_summary=clean_reason,
            summary=f"已跳过 QA 门禁: {clean_reason}"[:200],
            finished_at=utc_now(),
            pane_id=None,
            tab_id=None,
            herdr_status="cleaned",
        )
        closed_qa_agents.append(qa_s["id"])

    db.add_event(
        "qa_gate_skipped",
        f"Skipped QA gate for {clean_target} (subtasks={','.join(skipped_subtasks)}): {clean_reason}",
        task_id=task_id,
        subtask_id=skipped_subtasks[0] if len(skipped_subtasks) == 1 else None,
    )
    db.recompute_task_status(task_id)

    dispatched = None
    if should_dispatch:
        dispatched = dispatch_ready(cfg, db, herdr)

    return {
        "target_id": clean_target,
        "task_id": task_id,
        "reason": clean_reason,
        "skipped_subtasks": skipped_subtasks,
        "finalized_subtasks": finalized_subtasks,
        "closed_qa_agents": closed_qa_agents,
        "dispatched": dispatched,
    }


def spawn_test_reviewer(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    subtask_id: str,
    *,
    profile_name: str = "",
) -> dict[str, Any]:
    """Spawn a lightweight non-blocking full-context Reviewer agent to verify a subtask's test cases."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")
    task = db.get_task(sub["task_id"])
    if not task:
        raise ValueError(f"Task not found: {sub['task_id']}")

    try:
        snap = herdr.snapshot()
        if not snap:
            return {"started": False, "reason": "herdr not connected"}
    except Exception as exc:
        return {"started": False, "reason": f"herdr unavailable: {exc}"}

    host_res = probe_host_resources(cfg.guard)
    if not host_res.admitted:
        return {"started": False, "reason": f"host resource guard: {', '.join(host_res.reasons)}"}

    preferred = (
        str(profile_name or "").strip()
        or cfg.reviewer_profile
        or cfg.planner_profile
        or cfg.coordinator_profile
    )
    if preferred not in cfg.profiles:
        preferred = cfg.planner_profile if cfg.planner_profile in cfg.profiles else cfg.coordinator_profile

    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    eff_profile_name = _resolve_profile_slot(
        cfg,
        preferred,
        {},
        cfg.max_active_agents,
        pool_counts={},
        pool_states=pool_states,
        profile_usage=profile_usage,
    ) or preferred
    profile = cfg.profiles.get(eff_profile_name) or cfg.profiles.get(cfg.planner_profile) or cfg.profiles.get(cfg.coordinator_profile)
    if not profile:
        return {"started": False, "reason": f"reviewer profile not found: {preferred}"}
    eff_profile_name = profile.name

    review_sub_id = db.next_test_review_id(subtask_id)
    short_rid = review_sub_id.replace(f"{task['id']}-", "", 1)
    live_names = {str(a.get("name") or "") for a in (snap.get("agents") or [])}
    agent_name = make_agent_name(task["id"], short_rid, profile.label)
    suffix_n = 2
    while agent_name in live_names:
        agent_name = make_agent_name(task["id"], f"{short_rid}-{suffix_n}", profile.label)
        suffix_n += 1

    planners_ws_id = ""
    for ws in snap.get("workspaces") or []:
        if ws.get("label") == "fleet-planners" and ws.get("workspace_id"):
            planners_ws_id = ws["workspace_id"]
            break

    env = {
        **profile.env,
        "HERDR_FLEET_ROLE": "test_review",
        "HERDR_FLEET_TASK": task["id"],
        "HERDR_FLEET_SUBTASK": subtask_id,
        "HERDR_FLEET_MODEL": profile.label,
    }
    created_ws = False
    if planners_ws_id:
        tab_id, pane_id = herdr.tab_create(
            workspace_id=planners_ws_id,
            cwd=Path.home(),
            label=f"{short_rid}-rev",
            env=env,
            focus=False,
        )
        ws_id = planners_ws_id
    else:
        ws_id, tab_id, pane_id = herdr.workspace_create(
            cwd=Path.home(),
            label="fleet-planners",
            env=env,
            focus=False,
        )
        created_ws = True

    db.upsert_subtask(
        review_sub_id,
        task["id"],
        f"验收测试用例: {subtask_id}",
        sub["repo"],
        base_branch=sub["base_branch"],
        profile=eff_profile_name,
        prompt=f"target={subtask_id}",
        subtask_kind="test_review",
    )
    db.update_subtask(
        review_sub_id,
        assigned_profile=eff_profile_name,
        agent_name=agent_name,
        agent_kind=profile.kind,
        pane_id=pane_id,
        tab_id=tab_id,
        workspace_id=ws_id,
        herdr_status="working",
        status="running",
        started_at=utc_now(),
    )

    try:
        herdr.agent_start(
            name=agent_name,
            kind=profile.kind,
            pane_id=pane_id,
            agent_args=_build_effective_agent_args(cfg, profile, agent_name, Path.home()),
        )
        herdr.pane_report_metadata(
            pane_id,
            title=f"{short_rid} TestReview",
            display_agent=profile.label,
            tokens={
                "task": task["id"],
                "subtask": short_rid,
                "model": profile.label,
                "profile": eff_profile_name,
            },
        )
        ctx_bundle = build_qa_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            repo=sub.get("repo") or "",
            write_scope=sub.get("write_scope") or [],
            declared_modules=sub.get("modules") or [],
            explicit_modules=sub.get("modules") or [],
            title=task["title"],
            description=task["description"],
            prompt_text=sub.get("prompt") or "",
        )
        db.update_subtask(review_sub_id, injected_contexts=ctx_bundle["injected"])
        brief_text = build_test_review_prompt(
            task,
            sub,
            context_block=ctx_bundle["markdown"],
            all_subtasks=db.list_subtasks(task["id"]),
        )
        brief_path = _write_brief(cfg, f"{review_sub_id}.md", brief_text)
        _deliver_brief(herdr, agent_name, brief_path, f"请立即读取并验收子任务 {subtask_id} 的测试用例")
    except Exception as exc:
        db.update_subtask(
            review_sub_id,
            status="failed",
            herdr_status="exited",
            pane_id=None,
            tab_id=None,
            summary=f"Failed to start test-case reviewer ({agent_name}): {exc}",
            finished_at=utc_now(),
        )
        db.add_event(
            "test_review_failed",
            f"Failed to start test-case reviewer {agent_name} for {subtask_id}: {exc}",
            task_id=task["id"],
            subtask_id=review_sub_id,
        )
        if created_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

    db.update_subtask(subtask_id, test_review_status="pending")
    db.record_dispatch(eff_profile_name, profile.auth_pool)
    db.add_event(
        "test_review_started",
        f"Started full-context test-case reviewer {agent_name} ({profile.label}) for {subtask_id}",
        task_id=task["id"],
        subtask_id=subtask_id,
    )
    return {
        "started": True,
        "review_subtask_id": review_sub_id,
        "agent_name": agent_name,
        "pane_id": pane_id,
        "profile": eff_profile_name,
    }


def submit_test_plan(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    test_cases: list[Any],
    source: str = "worker",
    trigger_review: bool | None = None,
) -> dict[str, Any]:
    """Record a subtask's designed/refined test cases and optionally launch non-blocking full-context review."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    incoming = normalize_test_cases(test_cases, default_source=source)
    if not incoming:
        raise ValueError("test_cases must contain at least one test case")

    validate_test_cases_conciseness(subtask_id, incoming, stage="test_plan")
    merged = merge_test_cases(sub.get("test_cases") or [], incoming, preserve_user_cases=True)
    _enforce_acceptance_gate(db, sub, test_cases=merged, stage="test_plan")
    incoming_ids = {str(tc.get("id") or "").strip() for tc in incoming}
    dangling_planned_ids = [
        str(tc.get("id") or "").strip()
        for tc in merged
        if str(tc.get("source") or "").strip().lower() == "planner"
        and str(tc.get("status") or "").strip().lower() == "planned"
        and str(tc.get("id") or "").strip() not in incoming_ids
    ]
    warning = ""
    if dangling_planned_ids:
        warning = (
            f"以下 Planner 预设用例仍未闭环（planned）且本次未复用其 ID: {', '.join(dangling_planned_ids)}；"
            "请复用原用例 ID 补齐结果，或在 test-results 中用 \"replaces\": [...] 显式声明替代关系"
        )
        db.add_event(
            "test_plan_dangling_planned",
            f"{subtask_id} test plan still has dangling planned case(s): {', '.join(dangling_planned_ids)}",
            task_id=sub["task_id"],
            subtask_id=subtask_id,
        )
    db.update_subtask(subtask_id, test_cases=merged)
    db.add_event(
        "test_plan_submitted",
        f"Submitted {len(incoming)} test case(s) for {subtask_id} (total={len(merged)}, source={source})",
        task_id=sub["task_id"],
        subtask_id=subtask_id,
    )

    want_review = cfg.auto_review_test_plan if trigger_review is None else bool(trigger_review)
    review_spawn: dict[str, Any] = {"started": False, "reason": "disabled"}
    if want_review and int(sub.get("test_review_round") or 0) < 2:
        try:
            review_spawn = spawn_test_reviewer(cfg, db, herdr, subtask_id)
        except Exception as exc:
            review_spawn = {"started": False, "reason": str(exc)}
    elif want_review:
        review_spawn = {"started": False, "reason": "max auto-review rounds reached"}

    return {
        "subtask": db.get_subtask(subtask_id),
        "test_cases_count": len(merged),
        "review": review_spawn,
        "dangling_planned_ids": dangling_planned_ids,
        "warning": warning,
    }


def record_test_review(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    status: str,
    comment: str = "",
    add_tests: list[Any] | None = None,
    close_reviewer: bool = True,
) -> dict[str, Any]:
    """Persist full-context test-case review verdict, auto-notify worker on needs_revision, and reclaim reviewer tab."""
    st = str(status or "").strip().lower()
    if st not in ("approved", "needs_revision"):
        raise ValueError(f"Invalid test review status '{status}'. Expected 'approved' or 'needs_revision'")

    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    added_norm = normalize_test_cases(add_tests or [], default_source="reviewer")
    merged_tcs = merge_test_cases(sub.get("test_cases") or [], added_norm, preserve_user_cases=True) if added_norm else (sub.get("test_cases") or [])
    new_round = int(sub.get("test_review_round") or 0) + 1
    corrections = list(sub.get("corrections") or [])

    if st == "approved":
        _enforce_acceptance_gate(db, sub, test_cases=merged_tcs, stage="test_review")

    delivered = False
    delivery_note = ""
    if st == "needs_revision":
        corrections.append(
            {
                "ts": utc_now(),
                "author": "reviewer",
                "message": comment.strip() or "测试用例需修订以对齐架构纲领或范围边界",
                "added_tests": [t["id"] for t in added_norm],
            }
        )
        msg_text = build_correction_message(
            subtask_id,
            author="reviewer",
            comment=comment,
            added_tests=added_norm,
        )
        live_target = sub.get("agent_name") or sub.get("pane_id") or ""
        if live_target and sub.get("status") in ("running", "verifying", "blocked"):
            try:
                send_message_to_agent(herdr, target=live_target, message=msg_text)
                delivered = True
                delivery_note = f"Delivered revision feedback to {live_target}"
            except Exception as exc:
                delivery_note = f"Recorded feedback (agent not reachable: {exc})"

    db.update_subtask(
        subtask_id,
        test_cases=merged_tcs,
        test_review_status=st,
        test_review_summary=comment.strip(),
        test_review_round=new_round,
        corrections=corrections,
    )
    db.add_event(
        f"test_review_{st}",
        f"Test review [{st}] for {subtask_id}: {comment.strip() or '(no comment)'}",
        task_id=sub["task_id"],
        subtask_id=subtask_id,
    )

    closed_reviewers: list[str] = []
    if close_reviewer:
        prefix = f"{subtask_id}-tr"
        for s in db.list_subtasks(sub["task_id"]):
            if s.get("subtask_kind") == "test_review" and s["id"].startswith(prefix) and s["status"] not in ("done", "failed"):
                tab_id = s.get("tab_id")
                if tab_id:
                    _schedule_post_done_cleanup(herdr, tab_id=tab_id)
                db.update_subtask(
                    s["id"],
                    status="done",
                    summary=f"{st}: {comment.strip()}"[:200],
                    finished_at=utc_now(),
                    pane_id=None,
                    tab_id=None,
                    herdr_status="cleaned",
                )
                closed_reviewers.append(s["id"])

    return {
        "subtask": db.get_subtask(subtask_id),
        "status": st,
        "delivered": delivered,
        "delivery_note": delivery_note,
        "closed_reviewers": closed_reviewers,
    }


def correct_subtask(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    message: str = "",
    add_tests: list[Any] | None = None,
    test_cases: list[Any] | None = None,
    scope_summary: str = "",
    write_scope: list[str] | None = None,
    modules: list[str] | None = None,
    deliver: bool = True,
) -> dict[str, Any]:
    """Persist user mid-flight corrections / test constraints and push them live to the running subtask agent."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    added_norm = normalize_test_cases(add_tests or [], default_source="user")
    if test_cases is not None:
        final_tcs = normalize_test_cases(test_cases, default_source="user")
        if added_norm:
            final_tcs = merge_test_cases(final_tcs, added_norm, preserve_user_cases=False)
    elif added_norm:
        final_tcs = merge_test_cases(sub.get("test_cases") or [], added_norm, preserve_user_cases=False)
    else:
        final_tcs = list(sub.get("test_cases") or [])

    corrections = list(sub.get("corrections") or [])
    if message.strip() or added_norm or scope_summary.strip() or write_scope is not None:
        corrections.append(
            {
                "ts": utc_now(),
                "author": "user",
                "message": message.strip() or "更新测试用例 / 范围约束",
                "added_tests": [t["id"] for t in added_norm],
            }
        )

    upd: dict[str, Any] = {
        "test_cases": final_tcs,
        "corrections": corrections,
    }
    if scope_summary.strip():
        upd["scope_summary"] = scope_summary.strip()
    if write_scope is not None:
        upd["write_scope"] = [str(x).strip() for x in write_scope if str(x).strip()]
    if modules is not None:
        upd["modules"] = [str(m).strip() for m in modules if str(m).strip()]

    db.update_subtask(subtask_id, **upd)
    db.add_event(
        "subtask_corrected",
        f"User updated constraints for {subtask_id}: {message.strip() or f'+{len(added_norm)} test case(s)'}",
        task_id=sub["task_id"],
        subtask_id=subtask_id,
    )

    delivered = False
    delivery_note = ""
    if deliver:
        prompt_msg = build_correction_message(
            subtask_id,
            author="user",
            comment=message,
            added_tests=added_norm,
            scope_summary=scope_summary,
            write_scope=write_scope,
        )
        live_target = sub.get("agent_name") or sub.get("pane_id") or ""
        if live_target and sub.get("status") in ("running", "verifying", "blocked"):
            try:
                resolved, _ = resolve_live_target(db, herdr, live_target)
                send_message_to_agent(herdr, target=resolved, message=prompt_msg)
                delivered = True
                delivery_note = f"已实时推送至在线子 Agent `{resolved}`"
            except Exception as exc:
                delivery_note = f"约束已保存（子 Agent 当前未在线，后续启动/续跑会自动注入）：{exc}"
        else:
            delivery_note = "约束已保存（子任务尚未启动或已结束，将在启动/续跑时生效）"

    return {
        "subtask": db.get_subtask(subtask_id),
        "delivered": delivered,
        "delivery_note": delivery_note,
    }


def report_subtask(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    status: str,
    summary: str,
    artifacts: list[str] | None = None,
    checks: str = "",
    test_results: list[Any] | None = None,
    auto_dispatch: bool | None = None,
) -> dict[str, Any]:
    if status not in ("done", "failed", "blocked", "verifying"):
        raise ValueError(f"Invalid report status: {status}")

    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")

    merge_note = ""
    merged_commit = sub.get("merged_commit") or ""
    effective_status = status
    final_artifacts = list(artifacts or [])
    preserve_worktree = False
    scope_violations: list[str] = list(sub.get("scope_violations") or [])
    merged_test_cases = list(sub.get("test_cases") or [])
    if test_results:
        norm_results = normalize_test_cases(test_results, default_source="worker")
        for tc in norm_results:
            if tc.get("evidence"):
                tc["evidence"] = _compact_report_text(str(tc["evidence"]), MAX_TEST_EVIDENCE_CHARS)
        merged_test_cases = merge_test_cases(merged_test_cases, norm_results, preserve_user_cases=True)

    sub_kind = sub.get("subtask_kind", "task")
    is_post_design_pending_audit = (
        sub_kind == "task"
        and status == "done"
        and sub.get("qa_mode") == "post_design"
        and sub.get("qa_status") not in ("verified", "skipped")
    )
    if status == "done" and sub_kind == "task" and not is_post_design_pending_audit:
        _enforce_acceptance_gate(
            db,
            sub,
            test_cases=merged_test_cases,
            stage="report",
            checks=checks,
            summary=summary,
            report_status=status,
        )
    if status == "done" and merged_test_cases and not is_post_design_pending_audit:
        ok, _issues, err_msg = validate_test_cases_for_done(merged_test_cases)
        if not ok:
            raise ValueError(err_msg)

    # Safeguard 1: Auto-commit any uncommitted non-ignored source/test work before merging & reclaiming
    wt_path = Path(sub["worktree_path"]) if sub.get("worktree_path") else None
    is_merge_push = sub_kind == "merge_push"
    is_qa_design = sub_kind == "qa_design"
    if status == "done" and not is_merge_push and not is_qa_design and wt_path and wt_path.exists():
        committed, auto_sha, n_files = auto_commit_pending_work(wt_path, subtask_id, summary)
        if committed:
            db.add_event(
                "auto_committed",
                f"Auto-committed {n_files} uncommitted file(s) ({auto_sha}) before merge for {subtask_id}",
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )

    # Scope violation marker only applies while blocked; smoothly completed subtasks must clear anomaly markers
    if status == "done":
        scope_violations = []
    elif (
        status == "blocked"
        and not is_merge_push
        and not is_qa_design
        and sub.get("write_scope")
        and wt_path
        and wt_path.exists()
    ):
        diff_base = sub.get("integration_branch") or sub.get("base_branch") or "main"
        changed_files = _detect_subtask_changed_files(
            wt_path,
            diff_base,
            "HEAD",
            include_working_tree=True,
        )
        scope_violations = check_scope_violations(sub["write_scope"], changed_files)
        if scope_violations:
            db.add_event(
                "scope_violation",
                f"范围越界（{subtask_id}）：改了范围外文件 {', '.join(scope_violations[:6])}",
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )

    # Auto-merge completed branch into Task integration branch for downstream inheritance
    if (
        status == "done"
        and not is_merge_push
        and not is_qa_design
        and cfg.auto_merge_integration
        and sub.get("branch")
        and sub["repo"] in cfg.repos
    ):
        repo = cfg.repos[sub["repo"]]
        integ_branch = sub.get("integration_branch") or make_integration_branch(sub["task_id"])
        ok, sha, msg = merge_branch_into_integration(
            repo_path=repo.path,
            repo_name=repo.name,
            integration_branch=integ_branch,
            source_branch=sub["branch"],
            base_ref=sub["base_branch"],
            worktree_root=cfg.worktree_root,
            locks_dir=cfg.locks_dir,
        )
        merge_note = msg
        if ok:
            merged_commit = sha or merged_commit
            db.add_event("integration_merged", msg, task_id=sub["task_id"], subtask_id=subtask_id)
        else:
            effective_status = "blocked"
            summary = f"{summary} | [AUTO-MERGE CONFLICT] {msg}"
            db.add_event("merge_conflict", msg, task_id=sub["task_id"], subtask_id=subtask_id)

    # Intercept post_design core subtask completion for zero-trust adversarial QA audit
    is_post_design_intercept = (
        sub_kind == "task"
        and status == "done"
        and effective_status == "done"
        and sub.get("qa_mode") == "post_design"
        and sub.get("qa_status") not in ("verified", "skipped")
    )
    if is_post_design_intercept:
        effective_status = "verifying"

    # Safeguard 2: Archive untracked/gitignored deliverables (test reports, screenshots, fixtures)
    archive_note = ""
    is_pool_slot, _pool_slot_row = _is_slot_path_for_db(cfg, db, wt_path)
    if (
        effective_status == "done"
        and (cfg.auto_cleanup_done_worktree or is_pool_slot)
        and wt_path
        and wt_path.exists()
    ):
        archived_paths, preserve_worktree, archive_note = archive_untracked_artifacts(
            worktree_path=wt_path,
            archive_dir=cfg.artifacts_dir,
            declared_artifacts=final_artifacts,
            task_id=sub["task_id"],
            subtask_id=subtask_id,
        )
        if archived_paths:
            for ap in archived_paths:
                if ap not in final_artifacts:
                    final_artifacts.append(ap)
            db.add_event("artifacts_archived", archive_note, task_id=sub["task_id"], subtask_id=subtask_id)
        elif preserve_worktree and is_pool_slot:
            # Pool slot cannot be permanently held by large untracked artifacts: move out via same-volume os.rename
            moved_items, preserved_dir = _preserve_pool_slot_large_artifacts(
                wt_path=wt_path,
                archive_dir=cfg.artifacts_dir,
                task_id=sub["task_id"],
                subtask_id=subtask_id,
                declared_artifacts=final_artifacts,
            )
            if str(preserved_dir) not in final_artifacts:
                final_artifacts.append(str(preserved_dir))
            db.add_event(
                "pool_artifacts_preserved",
                (
                    f"Moved large untracked artifacts ({', '.join(moved_items) or 'none'}) "
                    f"from pool slot {wt_path} to {preserved_dir}; releasing slot"
                ),
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )
            preserve_worktree = False
        elif preserve_worktree and archive_note:
            db.add_event("worktree_preserved", archive_note, task_id=sub["task_id"], subtask_id=subtask_id)

    fields: dict[str, Any] = {
        "status": effective_status,
        "summary": _compact_report_text(summary, MAX_REPORT_SUMMARY_CHARS),
        "artifacts": final_artifacts,
        "check_result": checks,
        "merged_commit": merged_commit or None,
        "test_cases": merged_test_cases,
        "scope_violations": scope_violations,
    }
    if is_post_design_intercept:
        fields["qa_status"] = "auditing"
    elif is_qa_design and effective_status in ("blocked", "failed"):
        fields["qa_status"] = effective_status
        fields["qa_summary"] = summary
    if effective_status in ("done", "failed"):
        fields["finished_at"] = utc_now()
        fields["waiting_on"] = []

    db.update_subtask(subtask_id, **fields)
    if is_qa_design and effective_status in ("blocked", "failed"):
        for cov in _find_qa_covered_subtasks(db, sub):
            db.update_subtask(
                cov["id"],
                qa_status=effective_status,
                qa_summary=summary,
            )
        db.add_event(
            f"qa_design_{effective_status}",
            f"QA agent {subtask_id} reported {effective_status}: {summary}",
            task_id=sub["task_id"],
            subtask_id=subtask_id,
        )
    invalidate_repo_changes_cache(sub["task_id"])
    db.add_event(f"report_{effective_status}", summary, task_id=sub["task_id"], subtask_id=subtask_id)
    db.recompute_task_status(sub["task_id"])

    # Persist markdown report artifact
    cfg.reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = cfg.reports_dir / f"{subtask_id}.md"
    report_path.write_text(
        "\n".join(
            [
                f"# {subtask_id} — {sub['title']}",
                f"- **Task**: {sub['task_id']}",
                f"- **Repo**: {sub['repo']} (`{sub.get('branch') or ''}`)",
                f"- **Agent**: `{sub.get('agent_name') or ''}` ({sub.get('assigned_profile') or sub['profile']})",
                f"- **Status**: `{effective_status}`",
                f"- **Integration Merge**: {merge_note or '(not merged)'}",
                f"- **Updated**: {utc_now()}",
                "",
                "## Summary",
                summary,
                "",
                "## Artifacts",
                *([f"- `{a}`" for a in (artifacts or [])] or ["- (none)"]),
                "",
                "## Checks",
                checks or "(none)",
                "",
            ]
        ),
        encoding="utf-8",
    )

    if sub.get("pane_id"):
        try:
            herdr.pane_report_metadata(
                sub["pane_id"],
                tokens={"report": effective_status},
            )
        except Exception:
            pass

    woken: list[str] = []
    dispatched = None
    auto_closed_tab = None
    auto_removed_worktree = None
    qa_spawn: dict[str, Any] | None = None
    if is_post_design_intercept:
        try:
            qa_spawn = spawn_qa_agent(cfg, db, herdr, subtask_id, mode="post_design")
            if not qa_spawn.get("started"):
                raise RuntimeError(str(qa_spawn.get("reason") or "QA agent failed to start"))
        except Exception as exc:
            fail_msg = f"post_design QA 审计启动失败（绝不静默跳过）：{exc}"
            effective_status = "blocked"
            db.update_subtask(
                subtask_id,
                status="blocked",
                qa_status="failed",
                qa_summary=fail_msg,
                summary=f"{summary} | [QA 启动失败] {exc}",
            )
            db.add_event(
                "qa_design_failed",
                fail_msg,
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )
            db.recompute_task_status(sub["task_id"])
            qa_spawn = {"started": False, "error": str(exc)}
    if effective_status == "done":
        should_dispatch = cfg.auto_dispatch_on_report if auto_dispatch is None else auto_dispatch
        close_tab = sub.get("tab_id") if cfg.auto_close_done_agent else None
        rm_wt = sub.get("worktree_path") if (cfg.auto_cleanup_done_worktree or is_pool_slot) else None
        repo_cfg_cleanup = cfg.repos.get(sub["repo"])
        repo_path_str = str(repo_cfg_cleanup.path) if (rm_wt and repo_cfg_cleanup) else ""
        repo_seed_symlinks = list(repo_cfg_cleanup.seed_symlinks) if repo_cfg_cleanup else None

        if is_pool_slot and rm_wt and not isinstance(herdr, HerdrClient):
            # Synchronous path (unit/integration tests with FakeHerdrClient): release slot BEFORE dispatch_ready
            # so any queued subtask waiting for a pool slot is immediately dispatched without race.
            if close_tab:
                auto_closed_tab = close_tab
                closer = getattr(herdr, "tab_close", None)
                if callable(closer):
                    try:
                        closer(close_tab)
                    except Exception:
                        pass
            reclaim_worktree(
                cfg,
                db,
                sub["repo"],
                rm_wt,
                force=True,
                last_branch=sub.get("branch") or "",
            )
            auto_removed_worktree = rm_wt
            upd: dict[str, Any] = {"worktree_path": None}
            if close_tab:
                upd["pane_id"] = None
                upd["tab_id"] = None
                upd["herdr_status"] = "cleaned"
            db.update_subtask(subtask_id, **upd)
            db.add_event(
                "agent_auto_closed",
                f"Auto-reclaimed completed {subtask_id}"
                + (f" (tab {close_tab})" if close_tab else "")
                + " + pool slot released",
                task_id=sub["task_id"],
                subtask_id=subtask_id,
            )
            woken = _wake_ready_waiters(cfg, db, herdr)
            if should_dispatch:
                dispatched = dispatch_ready(cfg, db, herdr)
        else:
            woken = _wake_ready_waiters(cfg, db, herdr)
            if should_dispatch:
                # Global work-conserving dispatch across ALL tasks to keep zero idle slots
                dispatched = dispatch_ready(cfg, db, herdr)

            if preserve_worktree and wt_path and wt_path.exists():
                # Safeguard 3: Too-large untracked payload -> prune only heavy build caches (85-95% space freed)
                pruned = prune_build_caches(wt_path)
                if close_tab:
                    auto_closed_tab = close_tab
                    _schedule_post_done_cleanup(herdr, tab_id=close_tab)
                    db.update_subtask(subtask_id, pane_id=None, tab_id=None, herdr_status="cleaned")
                db.add_event(
                    "build_caches_pruned",
                    f"Preserved worktree with large artifacts for {subtask_id}; pruned caches: {pruned}",
                    task_id=sub["task_id"],
                    subtask_id=subtask_id,
                )
            elif is_pool_slot and rm_wt:
                auto_closed_tab = close_tab
                auto_removed_worktree = rm_wt
                _schedule_post_done_cleanup(
                    herdr,
                    tab_id=close_tab,
                    repo_path=repo_path_str,
                    worktree_path=rm_wt,
                    is_pool_slot=True,
                    config_path=str(cfg.config_path),
                    state_dir=str(cfg.state_dir),
                    repo_name=sub["repo"],
                    last_branch=sub.get("branch") or "",
                    auto_dispatch=bool(should_dispatch),
                )
                upd = {"worktree_path": None}
                if close_tab:
                    upd["pane_id"] = None
                    upd["tab_id"] = None
                    upd["herdr_status"] = "cleaned"
                db.update_subtask(subtask_id, **upd)
                db.add_event(
                    "agent_auto_closed",
                    f"Scheduled pool slot release for completed {subtask_id}"
                    + (f" (tab {close_tab})" if close_tab else ""),
                    task_id=sub["task_id"],
                    subtask_id=subtask_id,
                )
            elif close_tab or (rm_wt and repo_path_str):
                auto_closed_tab = close_tab
                auto_removed_worktree = rm_wt if repo_path_str else None
                _schedule_post_done_cleanup(
                    herdr,
                    tab_id=close_tab,
                    repo_path=repo_path_str,
                    worktree_path=rm_wt or "",
                    seed_symlinks=repo_seed_symlinks,
                )
                upd = {}
                if close_tab:
                    upd["pane_id"] = None
                    upd["tab_id"] = None
                    upd["herdr_status"] = "cleaned"
                if auto_removed_worktree:
                    upd["worktree_path"] = None
                if upd:
                    db.update_subtask(subtask_id, **upd)
                db.add_event(
                    "agent_auto_closed",
                    f"Auto-reclaiming completed {subtask_id}"
                    + (f" (tab {close_tab})" if close_tab else "")
                    + (f" + worktree" if auto_removed_worktree else ""),
                    task_id=sub["task_id"],
                    subtask_id=subtask_id,
                )

        # If all core subtasks of the parent task are now done, reclaim temporary _integration merge worktrees
        if cfg.auto_cleanup_done_worktree:
            task_now = db.get_task(sub["task_id"])
            if task_now and task_now.get("status") == "done":
                reclaimed_integ = _cleanup_task_integration_worktrees(cfg, sub["task_id"], db.list_subtasks(sub["task_id"]))
                if reclaimed_integ:
                    db.add_event(
                        "integration_worktree_cleaned",
                        f"Reclaimed {len(reclaimed_integ)} temporary integration worktree(s) for completed {sub['task_id']}",
                        task_id=sub["task_id"],
                    )
    elif effective_status in ("blocked", "failed"):
        woken.extend(_notify_followup_watchers(cfg, db, herdr, task_id=sub["task_id"]))

    return {
        "subtask": db.get_subtask(subtask_id),
        "report_path": str(report_path),
        "merge": merge_note,
        "woken": woken,
        "dispatched": dispatched,
        "auto_closed_tab": auto_closed_tab,
        "auto_removed_worktree": auto_removed_worktree,
        "qa_spawn": qa_spawn,
    }


def _cleanup_task_integration_worktrees(
    cfg: FleetConfig,
    task_id: str,
    subs: list[dict[str, Any]],
) -> list[str]:
    """Remove temporary `_integration` checkout directories for a task while preserving git branch refs."""
    removed: list[str] = []
    seen: set[tuple[str, str]] = set()
    for s in subs:
        repo_name = s["repo"]
        integ_branch = s.get("integration_branch") or make_integration_branch(task_id)
        if repo_name not in cfg.repos or (repo_name, integ_branch) in seen:
            continue
        seen.add((repo_name, integ_branch))
        merge_wt = (
            cfg.worktree_root
            / "_integration"
            / sanitize_slug(repo_name, 24)
            / sanitize_slug(integ_branch, 32)
        )
        if merge_wt.exists():
            try:
                repo_cfg = cfg.repos[repo_name]
                remove_worktree(
                    repo_cfg.path,
                    merge_wt,
                    force=True,
                    seed_symlinks=repo_cfg.seed_symlinks,
                )
                removed.append(str(merge_wt))
            except Exception:
                pass
    return removed


def _schedule_post_done_cleanup(
    herdr: HerdrClient,
    *,
    tab_id: str | None = None,
    repo_path: str = "",
    worktree_path: str = "",
    delay_sec: float = 3.0,
    seed_symlinks: list[str] | None = None,
    is_pool_slot: bool = False,
    config_path: str = "",
    state_dir: str = "",
    repo_name: str = "",
    last_branch: str = "",
    auto_dispatch: bool = False,
) -> None:
    """Close completed worker tab and reclaim its worktree after report exits (detached to avoid SIGHUP).

    For pool slots (`is_pool_slot=True`), NEVER runs `git worktree remove` or `shutil.rmtree`; instead
    closes the tab and invokes `reclaim_worktree` (`release_pool_slot` + `db.release_slot`) under the
    dispatch lock, followed by a lightweight `dispatch_ready` when `auto_dispatch=True`.
    """
    if isinstance(herdr, HerdrClient):
        if is_pool_slot:
            pkg_root = str(Path(__file__).resolve().parent.parent)
            script = "\n".join(
                [
                    "import pathlib, subprocess, sys, time",
                    f"time.sleep({delay_sec:.1f})",
                    "pkg_root, herdr_bin, tid, cfg_path, state_dir, repo_name, wpath, last_branch, do_disp = sys.argv[1:10]",
                    "if tid:",
                    "    subprocess.run([herdr_bin, 'tab', 'close', tid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)",
                    "if tid and wpath:",
                    "    time.sleep(0.5)",
                    "if pkg_root and pkg_root not in sys.path:",
                    "    sys.path.insert(0, pkg_root)",
                    "if wpath and cfg_path:",
                    "    from herdr_fleet.config import load_config",
                    "    from herdr_fleet.db import FleetDB",
                    "    from herdr_fleet.herdr_client import HerdrClient",
                    "    from herdr_fleet.orchestrator import _dispatch_file_lock, dispatch_ready, reclaim_worktree",
                    "    cfg = load_config(pathlib.Path(cfg_path), pathlib.Path(state_dir) if state_dir else None)",
                    "    with FleetDB(cfg.db_path) as db:",
                    "        with _dispatch_file_lock(cfg, blocking=True):",
                    "            reclaim_worktree(cfg, db, repo_name, wpath, force=True, last_branch=last_branch)",
                    "        if do_disp == '1':",
                    "            dispatch_ready(cfg, db, HerdrClient(binary=herdr_bin))",
                ]
            )
            try:
                subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        script,
                        pkg_root,
                        herdr.binary,
                        tab_id or "",
                        config_path,
                        state_dir,
                        repo_name,
                        worktree_path,
                        last_branch,
                        "1" if auto_dispatch else "0",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    start_new_session=True,
                )
            except Exception:
                pass
            return

        script = "\n".join(
            [
                "import json, pathlib, shutil, subprocess, sys, time",
                f"time.sleep({delay_sec:.1f})",
                "herdr_bin, tid, rpath, wpath, syms_json, cache_json = sys.argv[1:7]",
                "if tid:",
                "    subprocess.run([herdr_bin, 'tab', 'close', tid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)",
                "if tid and wpath:",
                "    time.sleep(0.5)",
                "def _unlink_syms(wp_s, rels, caches):",
                "    wp = pathlib.Path(wp_s)",
                "    if not wp.exists():",
                "        return",
                "    wp_res = wp.resolve()",
                "    targets = [wp / c for c in caches]",
                "    for r in rels:",
                "        s = str(r or '').strip()",
                "        if not s or '\\x00' in s or s.startswith(('/', '\\\\', '~')):",
                "            continue",
                "        segs = [x for x in s.replace('\\\\', '/').split('/') if x]",
                "        if not segs or '..' in segs:",
                "            continue",
                "        p = wp / pathlib.Path(*segs)",
                "        try:",
                "            p.parent.resolve().relative_to(wp_res)",
                "            targets.append(p)",
                "        except Exception:",
                "            pass",
                "    for t in targets:",
                "        try:",
                "            if t.is_symlink():",
                "                t.unlink()",
                "        except OSError:",
                "            pass",
                "syms = json.loads(syms_json) if syms_json else []",
                "caches = json.loads(cache_json) if cache_json else []",
                "if rpath and wpath:",
                "    _unlink_syms(wpath, syms, caches)",
                "    rc = subprocess.run(['git', '-C', rpath, 'worktree', 'remove', '--force', '--force', wpath], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode",
                "    if rc != 0:",
                "        _unlink_syms(wpath, syms, caches)",
                "        shutil.rmtree(wpath, ignore_errors=True)",
                "    subprocess.run(['git', '-C', rpath, 'worktree', 'prune'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)",
            ]
        )
        try:
            subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    script,
                    herdr.binary,
                    tab_id or "",
                    repo_path,
                    worktree_path,
                    json.dumps(list(seed_symlinks or [])),
                    json.dumps(list(_BUILD_CACHE_NAMES)),
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except Exception:
            pass
    else:
        if tab_id:
            closer = getattr(herdr, "tab_close", None)
            if callable(closer):
                closer(tab_id)
        if not is_pool_slot and repo_path and worktree_path and (Path(worktree_path).exists() or Path(worktree_path).is_symlink()):
            try:
                remove_worktree(
                    Path(repo_path),
                    Path(worktree_path),
                    force=True,
                    seed_symlinks=seed_symlinks,
                )
            except Exception:
                pass


def cleanup_subtasks(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str | None = None,
    task_id: str | None = None,
    all_done: bool = False,
    force: bool = False,
) -> list[dict[str, str]]:
    """Close finished Herdr tabs/workspaces and reclaim their git worktrees (protecting pool slots)."""
    targets: list[dict[str, Any]] = []
    if subtask_id:
        sub = db.get_subtask(subtask_id)
        if not sub:
            raise ValueError(f"Subtask not found: {subtask_id}")
        targets = [sub]
    else:
        subs = db.list_subtasks(task_id=task_id)
        if all_done or task_id:
            targets = [
                s
                for s in subs
                if (s["status"] in ("done", "failed") or s.get("herdr_status") == "exited")
                and (s.get("pane_id") or s.get("tab_id") or s.get("worktree_path"))
            ]

    results: list[dict[str, str]] = []
    touched_tasks: set[str] = set()

    for sub in targets:
        touched_tasks.add(sub["task_id"])
        if sub.get("tab_id"):
            try:
                herdr.tab_close(sub["tab_id"])
            except Exception:
                pass
        wt = sub.get("worktree_path")
        if wt and (sub["repo"] in cfg.repos or _is_slot_path_for_db(cfg, db, wt)[0]):
            try:
                reclaim_worktree(
                    cfg,
                    db,
                    sub["repo"],
                    wt,
                    force=force or sub["status"] in ("done", "failed") or sub.get("subtask_kind") in ("followup", "merge_push"),
                    last_branch=sub.get("branch") or "",
                )
            except Exception as exc:
                results.append({"subtask_id": sub["id"], "status": f"worktree_err: {exc}"})
                continue
        db.update_subtask(
            sub["id"],
            status="done" if sub.get("subtask_kind") == "followup" else sub["status"],
            pane_id=None,
            tab_id=None,
            worktree_path=None,
            herdr_status="cleaned",
        )
        results.append({"subtask_id": sub["id"], "status": "cleaned"})

    # Close workspace if all subtasks of a touched task are done/cleaned,
    # and reclaim temporary _integration merge worktrees for completed tasks.
    for tid in touched_tasks:
        task = db.get_task(tid)
        if not task:
            continue
        t_subs = db.list_subtasks(tid)
        if task.get("status") == "done":
            _cleanup_task_integration_worktrees(cfg, tid, t_subs)
        if not task.get("workspace_id"):
            continue
        remaining = [
            s for s in t_subs if s.get("pane_id") or s.get("worktree_path")
        ]
        if not remaining:
            herdr.workspace_close(task["workspace_id"])
            db.update_task(tid, workspace_id=None)

    return results


def _pick_thinking_budget_fallback_profile(cfg: FleetConfig, current_profile: str) -> str:
    """Choose a reliable non-DeepSeek fallback profile when DeepSeek hits thinking_budget overflow."""
    cur = cfg.profiles.get(current_profile)
    is_codex_like = bool(cur and cur.kind == "codex") or "deepseek" in (current_profile or "").lower()
    if is_codex_like:
        candidates = (
            cfg.reviewer_profile,
            cfg.planner_profile,
            "architect-fast",
            "architect",
            "gemini-fast",
            "gemini",
        )
        seen: set[str] = set()
        for cand in candidates:
            if not cand or cand in seen or cand == current_profile:
                continue
            seen.add(cand)
            prof = cfg.profiles.get(cand)
            if prof and prof.max_concurrent > 0:
                return cand
    return current_profile or cfg.planner_profile


def auto_heal_stalled_subtasks(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    now_monotonic: float | None = None,
) -> list[dict[str, Any]]:
    """Automatically recover transient/runtime stalled subtasks without human intervention.

    Strictly skips human-reported blocks (summaries without ``[异常中断] `` prefix, e.g. missing
    context or write-scope violations), waiting_on dependencies, followup chats, and paused/archived tasks.
    """
    all_tasks = {t["id"]: t for t in db.list_tasks(include_done=True)}
    all_subs = db.list_subtasks()
    recent_evs = db.recent_events(limit=250)

    # Aggregate past auto-heal attempts per subtask (count + seconds since latest attempt)
    heal_counts: dict[str, int] = {}
    last_heal_age: dict[str, float] = {}
    for ev in recent_evs:
        if ev.get("kind") != "auto_heal_attempted":
            continue
        sid = str(ev.get("subtask_id") or "")
        if not sid:
            continue
        heal_counts[sid] = heal_counts.get(sid, 0) + 1
        if sid not in last_heal_age:
            age = _seconds_since_iso(ev.get("created_at"))
            if age is not None:
                last_heal_age[sid] = age

    healed: list[dict[str, Any]] = []
    for sub in all_subs:
        if sub.get("status") != "blocked":
            continue
        if sub.get("waiting_on"):
            continue
        kind = sub.get("subtask_kind", "task")
        if kind not in ("task", "test_review", "merge_push", "qa_design"):
            continue
        task = all_tasks.get(sub["task_id"])
        if not task or task.get("status") in ("paused", "done", "cancelled", "deleting", "archived", "archiving"):
            continue
        summary = str(sub.get("summary") or "")
        if not summary.startswith(STALLED_SUMMARY_PREFIX):
            # Explicitly reported block (e.g. 缺失上下文 / 范围越界) -> must remain alerted for human
            continue

        reason = summary[len(STALLED_SUMMARY_PREFIX) :].strip()
        pane_id = str(sub.get("pane_id") or "").strip()
        agent_name = str(sub.get("agent_name") or "").strip()

        # Re-probe live pane when previously tagged with generic idle stall so newly matched errors
        # (such as DeepSeek thinking_budget overflow) take the exact recovery path.
        if pane_id and "空闲" in reason and "DeepSeek 思考预算超限" not in reason:
            try:
                live_text = herdr.pane_read(pane_id, lines=30)
                fresh_err = detect_pane_error(live_text)
                if fresh_err:
                    reason = fresh_err
            except Exception:
                pass

        # Never hammer rate-limited or quota-exhausted providers
        if any(lbl in reason for lbl in _COOLDOWN_ERROR_LABELS):
            continue

        sid = sub["id"]
        prev_cnt = heal_counts.get(sid, 0)
        prev_age = last_heal_age.get(sid)
        stalled_age = _seconds_since_iso(sub.get("updated_at")) or 0.0

        # Strategy 1: DeepSeek thinking_budget overflow -> close poisoned Codex session, preserve
        # worktree/pool slot, fail over to gemini-fast/gemini, and let dispatch relaunch cleanly.
        if "DeepSeek 思考预算超限" in reason or "thinking_budget" in reason.lower():
            if kind != "task":
                continue
            if prev_cnt >= 2 or (prev_age is not None and prev_age < 60.0):
                continue
            tab_id = str(sub.get("tab_id") or "").strip()
            if tab_id:
                try:
                    herdr.tab_close(tab_id)
                except Exception:
                    pass
            elif pane_id:
                try:
                    herdr.pane_close(pane_id)
                except Exception:
                    pass
            # Pin leased pool slot so dispatch_ready resumes the exact same worktree with all edits intact
            db.pin_paused_slot(sid)
            cur_prof = str(sub.get("assigned_profile") or sub.get("profile") or cfg.default_profile)
            next_prof = _pick_thinking_budget_fallback_profile(cfg, cur_prof)
            wt = str(sub.get("worktree_path") or "")
            heal_marker = "## [Fleet 自动自愈续跑]"
            new_prompt = str(sub.get("prompt") or "")
            if heal_marker not in new_prompt:
                wt_note = (
                    f"你当前的隔离 worktree（`{wt}`）已完整保留之前的全部代码改动，请先执行 `git status` 和 `git diff --stat` 核查现有进度，"
                    if wt and Path(wt).exists()
                    else ""
                )
                new_prompt = (
                    new_prompt
                    + f"\n\n{heal_marker}\n"
                    + f"- 上次执行在 `{cur_prof}` 上触发了 DeepSeek `thinking_budget` 参数超限中断，Fleet 已自动切换为 `{next_prof}` 并在原 worktree 无损续跑。\n"
                    + f"- {wt_note}直接复用已有改动继续完成剩余编码、验收测试、`git commit` 并执行 `herdr-fleet report {sid} --status done ...` 上报。\n"
                )
            db.update_subtask(
                sid,
                status="pending",
                herdr_status="unassigned",
                pane_id=None,
                tab_id=None,
                agent_name=None,
                agent_kind=None,
                summary="",
                profile=next_prof,
                assigned_profile=next_prof,
                prompt=new_prompt,
            )
            db.recompute_task_status(sub["task_id"])
            db.add_event(
                "auto_heal_attempted",
                f"自动自愈 {sid}（DeepSeek thinking_budget 超限）：保留 worktree 并切换 {cur_prof} -> {next_prof} 重新派发",
                task_id=sub["task_id"],
                subtask_id=sid,
            )
            healed.append({"subtask_id": sid, "action": "relaunch_thinking_budget", "from": cur_prof, "to": next_prof})
            continue

        # Strategy 2: CLI startup dismiss modal ("esc to dismiss") -> send Escape + nudge
        if "等待关闭 CLI 启动提示框" in reason:
            if not pane_id or not agent_name:
                continue
            if prev_cnt >= 2 or (prev_age is not None and prev_age < 30.0):
                continue
            try:
                if hasattr(herdr, "pane_send_keys"):
                    herdr.pane_send_keys(pane_id, "esc")
                time.sleep(0.3)
                modal_msg = (
                    f"已自动关闭启动提示框，请继续读取 QA 任务书并完成 {sid}，完成后通过 `herdr-fleet qa-publish` 或 `herdr-fleet qa-block` 上报。"
                    if kind == "qa_design"
                    else f"已自动关闭启动提示框，请继续读取子任务书并执行 {sid}，完成后按要求上报。"
                )
                resume_stalled_agent(
                    cfg,
                    db,
                    herdr,
                    subtask_id=sid,
                    message=modal_msg,
                    grant_full_permission=False,
                )
                db.add_event(
                    "auto_heal_attempted",
                    f"自动自愈 {sid}：已发送 Esc 关闭启动提示框并唤醒继续执行",
                    task_id=sub["task_id"],
                    subtask_id=sid,
                )
                healed.append({"subtask_id": sid, "action": "dismiss_cli_modal"})
            except Exception:
                pass
            continue

        # Strategy 3: Transient network / stream disconnect -> nudge live agent to continue
        if "服务/网络异常" in reason or "stream disconnected" in reason.lower():
            if not agent_name or sub.get("herdr_status") == "exited":
                continue
            if prev_cnt >= 3 or (prev_age is not None and prev_age < 45.0):
                continue
            try:
                stream_msg = (
                    f"检测到上次请求因网络/流式连接中断，请继续完成独立 QA 任务 {sid}，并通过 `herdr-fleet qa-publish` 发布测试用例/审计结论（若缺失上下文请执行 `herdr-fleet qa-block`）。"
                    if kind == "qa_design"
                    else (
                        f"检测到上次请求因网络/流式连接中断，请继续完成子任务 {sid} 的剩余步骤、"
                        f"验收测试与 git commit，并执行 `herdr-fleet report {sid} --status done ...` 上报。"
                    )
                )
                resume_stalled_agent(
                    cfg,
                    db,
                    herdr,
                    subtask_id=sid,
                    message=stream_msg,
                    grant_full_permission=False,
                )
                db.add_event(
                    "auto_heal_attempted",
                    f"自动自愈 {sid}（网络/流式连接中断）：已自动唤醒 {agent_name} 继续执行",
                    task_id=sub["task_id"],
                    subtask_id=sid,
                )
                healed.append({"subtask_id": sid, "action": "resume_stream_error"})
            except Exception:
                pass
            continue

        # Strategy 4: Agent went idle without calling `herdr-fleet report` -> gentle nudge after grace
        if "尚未上报结果" in reason:
            if not agent_name or sub.get("herdr_status") == "exited":
                continue
            if stalled_age < 45.0:
                continue
            if prev_cnt >= 2 or (prev_age is not None and prev_age < 90.0):
                continue
            try:
                idle_msg = (
                    f"检测到你已进入空闲状态但尚未发布独立 QA 结果（{sid}）。"
                    f"请立刻执行 `herdr-fleet qa-publish` 发布测试用例/审计结论；"
                    f"若确实缺失业务/环境上下文，请执行 `herdr-fleet qa-block` 明确说明原因。"
                    if kind == "qa_design"
                    else (
                        f"检测到你已进入空闲状态但尚未执行 `herdr-fleet report {sid}`。"
                        f"若已完成开发与验收请立刻完成 git commit 并上报 `--status done`；"
                        f"若确实遇到需人工决策的阻塞，请执行 `herdr-fleet report {sid} --status blocked --summary \"...\"` 明确说明原因。"
                    )
                )
                resume_stalled_agent(
                    cfg,
                    db,
                    herdr,
                    subtask_id=sid,
                    message=idle_msg,
                    grant_full_permission=False,
                )
                db.add_event(
                    "auto_heal_attempted",
                    f"自动自愈 {sid}（空闲未上报）：已自动提醒 {agent_name} 继续完成或上报",
                    task_id=sub["task_id"],
                    subtask_id=sid,
                )
                healed.append({"subtask_id": sid, "action": "nudge_idle_report"})
            except Exception:
                pass

    return healed


def run_auto_dispatch_tick(
    cfg: FleetConfig,
    herdr: HerdrClient,
    *,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Single non-blocking background patrol tick: sync, auto-heal stalls, wake waiters, dispatch planners & ready subtasks."""
    with _dispatch_file_lock(cfg, blocking=False) as acquired:
        if not acquired:
            return {"skipped": True, "reason": "dispatch lock busy"}
        with FleetDB(cfg.db_path) as db:
            sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
            healed = auto_heal_stalled_subtasks(cfg, db, herdr)
            woken = _wake_ready_waiters(cfg, db, herdr)
            planners = dispatch_planners(cfg, db, herdr, resource_probe_fn=resource_probe_fn)
            qa_launched = dispatch_qa_agents(cfg, db, herdr, resource_probe_fn=resource_probe_fn)
            disp = _dispatch_ready_unlocked(
                cfg,
                db,
                herdr,
                dry_run=False,
                resource_probe_fn=resource_probe_fn,
            )
        return {
            "skipped": False,
            "healed": healed,
            "woken": woken,
            "planners": planners,
            "qa_launched": [*qa_launched, *(disp.get("qa_launched") or [])],
            "launched": disp.get("launched") or [],
            "throttled": bool(disp.get("throttled")),
            "errors": disp.get("errors") or [],
        }


def watch_loop(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    interval: int | None = None,
    auto_dispatch: bool = True,
) -> None:
    """Continuously sync Herdr state, wake unblocked waiters, and auto-dispatch ready subtasks."""
    sleep_sec = interval or cfg.poll_interval_sec
    print(f"[herdr-fleet] Watching Herdr every {sleep_sec}s (auto_dispatch={auto_dispatch}). Ctrl+C to stop.", flush=True)
    try:
        while True:
            sync_with_herdr(cfg, db, herdr)
            woken = _wake_ready_waiters(cfg, db, herdr)
            if woken:
                print(f"[{utc_now()}] Woken waiting agents: {woken}", flush=True)
            if auto_dispatch:
                planners = dispatch_planners(cfg, db, herdr)
                if planners:
                    print(f"[{utc_now()}] Started planners: {[p['agent_name'] for p in planners]}", flush=True)
                res = dispatch_ready(cfg, db, herdr)
                if res["launched"]:
                    print(f"[{utc_now()}] Dispatched: {[x['agent_name'] for x in res['launched']]}", flush=True)
                if res.get("throttled"):
                    print(f"[{utc_now()}] Throttled: {res.get('resource_guard')}", flush=True)
                if res["errors"]:
                    print(f"[{utc_now()}] Dispatch errors: {res['errors']}", flush=True)
            time.sleep(sleep_sec)
    except KeyboardInterrupt:
        print("\n[herdr-fleet] Watch stopped.")
