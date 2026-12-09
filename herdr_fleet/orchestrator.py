"""Core fleet orchestration: task submission, DAG planning, dispatching, syncing, reporting."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import fcntl
from pathlib import Path
import json
import re
import subprocess
import sys
import threading
import time
from typing import Any, Iterator

_SUBMIT_LOCK = threading.Lock()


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

from .config import FleetConfig, ProfileConfig, RepoConfig
from .contexts import (
    build_planner_context_bundle,
    build_worker_context_bundle,
    check_scope_violations,
)
from .db import FleetDB, merge_test_cases, normalize_priority, normalize_test_cases, utc_now
from .git_ops import (
    archive_untracked_artifacts,
    auto_commit_pending_work,
    create_worktree,
    ensure_integration_branch,
    inspect_task_repo_changes,
    invalidate_repo_changes_cache,
    make_agent_name,
    make_integration_branch,
    merge_branch_into_integration,
    prune_build_caches,
    remove_worktree,
    sanitize_slug,
    scopes_overlap,
    summarize_task_repo_delivery,
)
from .herdr_client import HerdrClient, HerdrError
from .prompts import (
    build_agent_attachment_prompt,
    build_coordinator_bootstrap_prompt,
    build_correction_message,
    build_dependency_wakeup_prompt,
    build_followup_prompt,
    build_merge_push_prompt,
    build_planner_prompt,
    build_task_intake_prompt,
    build_test_review_prompt,
    build_worker_prompt,
)
from .resources import HostResourceSnapshot, probe_host_resources


@dataclass
class FleetView:
    total_agents: int = 0
    working: int = 0
    idle: int = 0
    blocked: int = 0
    done: int = 0
    unknown: int = 0
    max_active_agents: int = 100
    herdr_connected: bool = False
    host_resources: HostResourceSnapshot | None = None
    by_model: dict[str, dict[str, int]] = field(default_factory=dict)
    auth_pools: dict[str, dict[str, Any]] = field(default_factory=dict)
    profile_usage: dict[str, dict[str, Any]] = field(default_factory=dict)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    agents: list[dict[str, Any]] = field(default_factory=list)
    unmanaged_agents: list[dict[str, Any]] = field(default_factory=list)
    alerts: list[dict[str, Any]] = field(default_factory=list)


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
    (re.compile(r"(stream error|API error|overloaded_error|502 Bad Gateway|503 Service|504 Gateway|ECONNREFUSED|connection reset|timed out)", re.IGNORECASE), "服务/网络异常"),
    (re.compile(r"(Traceback \(most recent call last\)|^fatal:|\bUnhandled\b)", re.IGNORECASE), "运行崩溃"),
]


_PANE_BG_ACTIVE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\b([1-9]\d*)\s+task\(s\)\s*·\s*/tasks\b", re.IGNORECASE), "后台任务执行中"),
    (re.compile(r"●\s*\[\d{2}:\d{2}:\d{2}\].*\brunning\b", re.IGNORECASE), "后台命令运行中"),
    (re.compile(r"\b([1-9]\d*)\s+(?:sub)?agent\(s\)\b", re.IGNORECASE), "后台子 Agent 运行中"),
    (re.compile(r"\b(?:Esc|Ctrl\+C)\s+to\s+(?:interrupt|cancel)\b", re.IGNORECASE), "任务执行中"),
]


def detect_pane_background_activity(pane_text: str) -> str:
    """Detect active background tasks/subagents in the live footer (bottom lines) of agy/codex."""
    if not pane_text:
        return ""
    lines = [ln.strip() for ln in pane_text.splitlines() if ln.strip()]
    tail = lines[-8:]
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


def _build_effective_agent_args(
    cfg: FleetConfig,
    profile: ProfileConfig,
    agent_name: str,
    cwd: Path,
) -> list[str]:
    """Build CLI args for launching an agent cleanly without interactive trust prompts."""
    args = list(profile.args)
    if profile.kind == "agy" and "--settings" not in args:
        cfg.briefs_dir.mkdir(parents=True, exist_ok=True)
        settings_path = cfg.briefs_dir / f"{sanitize_slug(agent_name, 32)}.agy-settings.json"
        trusted = list(dict.fromkeys([str(cwd), str(Path.home())]))
        settings_path.write_text(
            json.dumps({"trustedWorkspaces": trusted}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        args.extend(["--settings", str(settings_path)])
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


def _default_exec_profile(cfg: FleetConfig) -> str:
    if "fast-exec" in cfg.profiles:
        return "fast-exec"
    for name, prof in cfg.profiles.items():
        if prof.tier == "exec":
            return name
    if cfg.profiles:
        return next(iter(cfg.profiles))
    return "fast-exec"


def apply_plan(
    cfg: FleetConfig,
    db: FleetDB,
    task_id: str,
    plan_data: dict[str, Any],
) -> list[dict[str, Any]]:
    task = db.get_task(task_id)
    if not task:
        raise ValueError(f"Task not found: {task_id}")

    raw_subs = plan_data.get("subtasks")
    if not isinstance(raw_subs, list) or not raw_subs:
        raise ValueError("Plan JSON must contain a non-empty 'subtasks' array")

    existing_global_ids = {s["id"] for s in db.list_subtasks() if s["task_id"] != task_id}

    normalized: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_subs, start=1):
        raw_sid = str(item.get("id") or f"s{idx}")
        sid = normalize_subtask_id(task_id, raw_sid)
        repo_name = str(item.get("repo") or (task["repo"] if task["repo"] != "CROSS" else ""))
        if repo_name not in cfg.repos:
            raise ValueError(
                f"Subtask {sid} references unknown repo '{repo_name}'. Configured repos: {list(cfg.repos)}"
            )
        profile_name = str(item.get("profile") or _default_exec_profile(cfg))
        if profile_name not in cfg.profiles:
            raise ValueError(
                f"Subtask {sid} references unknown profile '{profile_name}'. Configured profiles: {list(cfg.profiles)}"
            )
        deps: list[str] = []
        for raw_d in (item.get("depends_on") or []):
            ds = str(raw_d).strip()
            if ds in existing_global_ids:
                deps.append(ds)
            else:
                deps.append(normalize_subtask_id(task_id, ds))
        write_scope = [str(x) for x in (item.get("write_scope") or [])]
        raw_modules = item.get("modules") or []
        modules = [str(m).strip() for m in raw_modules if str(m).strip()] if isinstance(raw_modules, list) else []
        scope_summary = str(item.get("scope_summary") or item.get("scope") or "").strip()
        test_cases = normalize_test_cases(item.get("test_cases") or [], default_source="planner")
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
            }
        )

    validate_dag(normalized, external_ids=existing_global_ids)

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
            )
        )
    db.add_event("plan_applied", f"Applied plan with {len(saved)} subtasks", task_id=task_id)
    db.recompute_task_status(task_id)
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
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Pure work-conserving DAG + concurrency + usage-balancer + cooldown + spillover + write-scope scheduler.

    Scans across ALL tasks (unless filtered by task_id) to maximize active utilization
    without violating dependencies, write-scope isolation, cooldowns, or concurrency caps.
    Each selected subtask dict gets an `_effective_profile` key.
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

    running_scopes_by_repo: dict[str, list[tuple[str, list[str]]]] = {}
    for s in active:
        # Derived follow-up chats & read-only test-review tabs must not lock whole repos
        if s.get("subtask_kind", "task") in ("followup", "test_review"):
            continue
        running_scopes_by_repo.setdefault(s["repo"], []).append((s["id"], s["write_scope"]))

    selected: list[dict[str, Any]] = []
    held: list[tuple[str, str]] = []

    candidates = [
        s
        for s in all_subtasks
        if s["status"] in ("pending", "ready")
        and s.get("subtask_kind", "task") not in ("followup", "test_review")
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
        for other_id, other_scope in running_scopes_by_repo.get(cand["repo"], []):
            if scopes_overlap(cand["write_scope"], other_scope):
                conflict_with = other_id
                break
        if conflict_with:
            held.append((cand["id"], f"write_scope overlaps active {conflict_with}"))
            continue

        picked = {**cand, "_effective_profile": eff_profile}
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
        running_scopes_by_repo.setdefault(cand["repo"], []).append((cand["id"], cand["write_scope"]))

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
                        is_stalled = bool(diag) or (
                            not is_followup_sub and elapsed is not None and elapsed >= STALL_GRACE_SECONDS
                        )
                        if is_stalled:
                            reason = diag or "Agent 已进入空闲但尚未上报结果（疑似中断或未执行 herdr-fleet report）"
                            stalled_reasons[s["id"]] = reason
                            if s["status"] == "running":
                                updates["status"] = "blocked"
                                if not s.get("summary") or str(s.get("summary")).startswith(STALLED_SUMMARY_PREFIX):
                                    updates["summary"] = f"{STALLED_SUMMARY_PREFIX}{reason}"
                                db.add_event(
                                    "agent_stalled",
                                    f"{s['id']} 异常中断：{reason}",
                                    task_id=s["task_id"],
                                    subtask_id=s["id"],
                                )
                        elif is_followup_sub and s["status"] == "blocked" and str(s.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
                            updates["status"] = "running"
                            updates["summary"] = ""
                elif s["status"] == "blocked" and h_status == "working" and not waiting_deps:
                    updates["status"] = "running"
                    if str(s.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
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
            elif s["status"] in ("running", "blocked") and not waiting_deps and s.get("pane_id") and s["pane_id"] not in live_panes:
                if is_followup_sub:
                    # User closed the interactive follow-up tab directly in Herdr -> cleanly conclude it
                    db.update_subtask(
                        s["id"],
                        status="done",
                        herdr_status="exited",
                        pane_id=None,
                        tab_id=None,
                        finished_at=utc_now(),
                    )
                    s["status"] = "done"
                    s["herdr_status"] = "exited"
                    s["pane_id"] = None
                    s["tab_id"] = None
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
            role = (
                "followup"
                if s_kind == "followup"
                else (
                    "merge_push"
                    if s_kind == "merge_push"
                    else ("test_review" if s_kind == "test_review" else "worker")
                )
            )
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

        if is_bg_active:
            display_status = "working"
        elif is_stalled:
            display_status = "stalled"
        elif sub and sub["status"] == "done" and status in ("idle", "done"):
            display_status = "completed"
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
        if is_bg_active:
            effective_bucket = "working"
        elif is_stalled:
            effective_bucket = "blocked"
        elif display_status == "completed":
            effective_bucket = "done"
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

    # Sort agents: stalled/blocked -> working -> done/completed -> idle -> unknown
    priority = {"stalled": 0, "blocked": 0, "working": 1, "done": 2, "completed": 3, "idle": 4, "unknown": 5}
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
        if kind in ("dispatch_error", "subtask_dispatched", "report_done"):
            seen_dispatch_sub.add(sid)
            if kind == "dispatch_error":
                msg = str(ev.get("message") or "").strip()
                if len(msg) > 200:
                    msg = msg[:197] + "..."
                latest_dispatch_err[sid] = msg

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
        subs_by_task.setdefault(s["task_id"], []).append(s)

        # Build global alert list for web/TUI visibility
        if s["status"] in ("blocked", "failed") and not s.get("waiting_on"):
            kind = "failed" if s["status"] == "failed" else ("stalled" if s["stalled"] else "blocked")
            view.alerts.append(
                {
                    "task_id": s["task_id"],
                    "subtask_id": s["id"],
                    "title": s["title"],
                    "agent_name": s.get("agent_name") or "",
                    "pane_id": s.get("pane_id") or "",
                    "model": s.get("assigned_profile") or s["profile"],
                    "kind": kind,
                    "reason": s["alert_reason"] or s.get("summary") or ("子任务失败" if kind == "failed" else "子任务阻塞"),
                    "can_resume": bool(s.get("agent_name") and s.get("herdr_status") != "exited"),
                }
            )
        elif s["status"] in ("pending", "ready") and s["id"] in latest_dispatch_err:
            view.alerts.append(
                {
                    "task_id": s["task_id"],
                    "subtask_id": s["id"],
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
            if a["task_id"] == tid and a["role"] in ("worker", "planner", "followup", "merge_push", "test_review")
        ]
        core_subs = [s for s in t_subs if s.get("subtask_kind", "task") == "task"]
        followup_subs = [s for s in t_subs if s.get("subtask_kind") == "followup"]
        merge_push_subs = [s for s in t_subs if s.get("subtask_kind") == "merge_push"]
        db_active_subs = [s for s in t_subs if s["status"] in ("running", "blocked", "verifying")]

        counts = {
            "total": len(core_subs),
            "done": sum(1 for s in core_subs if s["status"] == "done"),
            "running": sum(1 for s in core_subs if s["status"] == "running"),
            "blocked": sum(1 for s in core_subs if s["status"] == "blocked"),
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
        if include_repo_changes and status_now == "done" and core_subs:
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
        working_count = sum(1 for a in live_task_agents if a["display_status"] == "working")
        blocked_count = sum(1 for a in live_task_agents if a["display_status"] in ("blocked", "stalled"))
        idle_count = sum(1 for a in live_task_agents if a["display_status"] == "idle")

        # Update Herdr workspace metadata badge if workspace exists
        if connected and t.get("workspace_id") and t["workspace_id"] in live_workspaces:
            herdr.workspace_report_metadata(
                t["workspace_id"],
                {
                    "progress": f"{counts['done']}/{counts['total']}",
                    "agents": str(assigned_count),
                },
            )

        if status_now == "done":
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
        else:
            display_status = status_now

        view.tasks.append(
            {
                **t,
                "display_status": display_status,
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
        if st not in ("done", "cancelled", "paused") or ds in ("followup_working", "followup_blocked", "merging_push", "merge_push_blocked"):
            bucket = 0
        elif st == "paused":
            bucket = 1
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
) -> dict[str, Any]:
    """Launch an ephemeral, isolated Planner agent for a single task inside `fleet-planners`."""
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

    agent_name = make_agent_name(task["id"], "plan", profile.label)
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
            label=f"{task['id']}-plan",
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

    try:
        herdr.agent_start(
            name=agent_name,
            kind=profile.kind,
            pane_id=pane_id,
            agent_args=_build_effective_agent_args(cfg, profile, agent_name, Path.home()),
        )
        herdr.pane_report_metadata(
            pane_id,
            title=f"{task['id']} Planner",
            display_agent=profile.label,
            tokens={
                "task": task["id"],
                "subtask": "plan",
                "model": profile.label,
                "profile": eff_profile_name,
            },
        )
        active_summary = format_active_scopes(db, exclude_task_id=task["id"])
        ctx_bundle = build_planner_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            title=task["title"],
            description=task["description"],
        )
        brief_text = build_planner_prompt(
            task,
            cfg,
            active_summary,
            context_block=ctx_bundle["markdown"],
        )
        brief_path = _write_brief(cfg, f"{task['id']}-planner.md", brief_text)
        _deliver_brief(herdr, agent_name, brief_path, f"请立即读取并执行任务 {task['id']} 的拆解任务书")
    except Exception:
        if created_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

    db.update_task(
        task["id"],
        planner_agent_name=agent_name,
        planner_pane_id=pane_id,
        planner_tab_id=tab_id,
        planner_workspace_id=ws_id,
    )
    db.record_dispatch(eff_profile_name, profile.auth_pool)
    ctx_ids = [c["id"] for c in (ctx_bundle.get("injected") or [])]
    ctx_note = f" | contexts={','.join(ctx_ids)}" if ctx_ids else ""
    db.add_event(
        "planner_started",
        f"Started parallel planner {agent_name} ({profile.label}) in {pane_id}{ctx_note}",
        task_id=task["id"],
    )
    return {
        "started": True,
        "agent_name": agent_name,
        "pane_id": pane_id,
        "tab_id": tab_id,
        "workspace_id": ws_id,
        "profile": eff_profile_name,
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


def submit_task(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    title: str,
    repo: str,
    description: str,
    attachments: list[str] | None = None,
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
        if wt and s["repo"] in cfg.repos:
            try:
                remove_worktree(cfg.repos[s["repo"]].path, Path(wt), force=force)
                removed_worktrees.append(wt)
            except Exception as exc:
                warnings.append(f"remove worktree {wt}: {exc}")

    # Also remove any temporary _integration merge worktrees for this task (git branches remain intact)
    removed_worktrees.extend(_cleanup_task_integration_worktrees(cfg, task_id, subs))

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
        # Prefer task integration branch so all task deliverables exist on disk in the worktree
        integ_check = subprocess.run(
            ["git", "-C", str(repo_cfg.path), "rev-parse", "--verify", "--quiet", integ_branch],
            capture_output=True,
        )
        if integ_check.returncode == 0:
            base_ref = integ_branch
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
        )
        brief_path = _write_brief(cfg, f"{sid}.md", brief_text)
        brief_instruction = (
            f"请读取任务 {task_id} 的全量衍生对话简报并展开讨论"
            if is_task_wide
            else f"请读取并展开任务 {task_id} 的衍生对话简报"
        )
        _deliver_brief(herdr, agent_name, brief_path, brief_instruction)
        if focus:
            herdr.agent_focus(agent_name)
    except Exception:
        if created_new_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

    if created_new_ws:
        db.update_task(task_id, workspace_id=ws_id)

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
    if wt and sub["repo"] in cfg.repos:
        try:
            remove_worktree(cfg.repos[sub["repo"]].path, Path(wt), force=True)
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

    # Normalize requested targets
    def _default_excludes(info_obj: dict[str, Any]) -> list[str]:
        return [
            str(fi["path"])
            for fi in (info_obj.get("file_items") or [])
            if fi.get("auto_excluded") and fi.get("path")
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
        start_ref = "HEAD"
        for cand in (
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
            if should_focus:
                herdr.agent_focus(agent_name)
                focused_once = True
        except Exception:
            if created_new_ws:
                herdr.workspace_close(ws_id)
            elif tab_id:
                herdr.tab_close(tab_id)
            raise

        if created_new_ws:
            db.update_task(task_id, workspace_id=ws_id)
            live_ws_ids.add(ws_id)
            task["workspace_id"] = ws_id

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


def resume_stalled_agent(
    cfg: FleetConfig,
    db: FleetDB,
    herdr: HerdrClient,
    *,
    subtask_id: str,
    message: str = "",
) -> dict[str, Any]:
    """Resume a stalled/interrupted subtask by prompting its live agent and resetting status."""
    sub = db.get_subtask(subtask_id)
    if not sub:
        raise ValueError(f"Subtask not found: {subtask_id}")
    target = str(sub.get("agent_name") or "").strip()
    if not target:
        raise ValueError(f"Subtask {subtask_id} has no live agent assigned")

    brief_path = cfg.state_dir / "briefs" / f"{sub['id']}.md"
    brief_hint = f"（子任务书：{brief_path}）" if brief_path.exists() else ""
    prompt_text = (
        message.strip()
        or f"检测到上次执行中断，请继续完成子任务 {sub['id']}{brief_hint}：完成编码、验收测试、git commit，并执行 `herdr-fleet report {sub['id']} --status done ...` 上报。"
    )
    herdr.agent_prompt(target, prompt_text)

    updates: dict[str, Any] = {
        "status": "running",
        "herdr_status": "working",
        "started_at": utc_now(),
    }
    if str(sub.get("summary") or "").startswith(STALLED_SUMMARY_PREFIX):
        updates["summary"] = ""
    db.update_subtask(sub["id"], **updates)
    db.recompute_task_status(sub["task_id"])
    db.add_event(
        "agent_resumed",
        f"手动触发续跑 {sub['id']} -> {target}",
        task_id=sub["task_id"],
        subtask_id=sub["id"],
    )
    return {"subtask_id": sub["id"], "target": target, "status": "running"}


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
    if not dry_run:
        sync_with_herdr(cfg, db, herdr, include_repo_changes=False)

    all_subtasks = db.list_subtasks()
    by_id = {s["id"]: s for s in all_subtasks}
    all_tasks = db.list_tasks(include_done=True)
    paused_task_ids = {t["id"] for t in all_tasks if t.get("status") == "paused"}
    task_priorities = {
        t["id"]: (int(t.get("priority", 2)), str(t.get("created_at") or ""))
        for t in all_tasks
    }
    pool_states = db.get_pool_states()
    profile_usage = db.get_profile_usage()
    selected, held = select_dispatchable_subtasks(
        cfg,
        all_subtasks,
        task_id=task_id,
        max_workers=max_workers,
        pool_states=pool_states,
        profile_usage=profile_usage,
        paused_task_ids=paused_task_ids,
        task_priorities=task_priorities,
    )

    probe_fn = resource_probe_fn or (lambda: probe_host_resources(cfg.guard))
    host_res = probe_fn()
    if not host_res.admitted:
        for s in selected:
            held.append((s["id"], f"host resource guard: {', '.join(host_res.reasons)}"))
        return {
            "launched": [],
            "held": held,
            "errors": [],
            "dry_run": dry_run,
            "throttled": True,
            "resource_guard": host_res.summary_line(),
        }

    launched: list[dict[str, Any]] = []
    errors: list[tuple[str, str]] = []

    if dry_run:
        return {
            "launched": [
                {"subtask_id": s["id"], "profile": s["_effective_profile"]} for s in selected
            ],
            "held": held,
            "errors": errors,
            "dry_run": True,
            "throttled": False,
            "resource_guard": host_res.summary_line(),
        }

    snap = herdr.snapshot()
    live_ws_ids = {w["workspace_id"] for w in (snap.get("workspaces") or []) if w.get("workspace_id")}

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

        short_sid = sub["id"].replace(f"{task['id']}-", "", 1)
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

        try:
            # Inherit upstream code from task integration branch if same-repo deps exist
            base_ref = sub["base_branch"]
            if cfg.auto_merge_integration and same_repo_deps:
                base_ref = ensure_integration_branch(repo.path, integration_branch, sub["base_branch"])
            elif cfg.auto_merge_integration:
                ensure_integration_branch(repo.path, integration_branch, sub["base_branch"])

            create_worktree(
                repo_path=repo.path,
                worktree_path=wt_path,
                branch=branch,
                base_ref=base_ref,
            )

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
                    herdr.workspace_close(ws_id)
                elif tab_id:
                    herdr.tab_close(tab_id)
                raise

            if created_new_ws:
                db.update_task(task["id"], workspace_id=ws_id)
                live_ws_ids.add(ws_id)
                task["workspace_id"] = ws_id

            db.update_subtask(
                sub["id"],
                branch=branch,
                worktree_path=str(wt_path),
                integration_branch=integration_branch,
                assigned_profile=eff_profile_name,
                injected_contexts=worker_ctx["injected"],
                agent_name=agent_name,
                agent_kind=profile.kind,
                pane_id=pane_id,
                tab_id=tab_id,
                workspace_id=ws_id,
                herdr_status="working",
                status="running",
                started_at=utc_now(),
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
                }
            )
        except Exception as exc:
            errors.append((sub["id"], str(exc)))
            db.add_event("dispatch_error", f"Failed to dispatch {sub['id']}: {exc}", task_id=task["id"], subtask_id=sub["id"])

    sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
    return {
        "launched": launched,
        "held": held,
        "errors": errors,
        "dry_run": False,
        "throttled": not host_res.admitted,
        "resource_guard": host_res.summary_line(),
    }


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

    norm_deps = [normalize_subtask_id(sub["task_id"], d) for d in dep_ids if d.strip()]
    if not norm_deps:
        raise ValueError("Specify at least one dependency subtask ID")

    # Validate targets exist and don't create a cycle
    task_subs = db.list_subtasks(sub["task_id"])
    all_subs_map = {s["id"]: s for s in db.list_subtasks()}
    for d in norm_deps:
        if d not in all_subs_map:
            raise ValueError(f"Dependency subtask not found: {d}")

    merged_deps = list(dict.fromkeys([*sub["depends_on"], *norm_deps]))
    merged_waiting = list(dict.fromkeys([*sub.get("waiting_on", []), *norm_deps]))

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
        t["id"] for t in db.list_tasks(include_done=False) if t.get("status") == "paused"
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
    agent_name = make_agent_name(task["id"], short_rid, profile.label)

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
        ctx_bundle = build_planner_context_bundle(
            cfg.contexts_dir,
            task_repo=task["repo"],
            title=task["title"],
            description=task["description"],
            explicit_modules=sub.get("modules") or [],
        )
        brief_text = build_test_review_prompt(
            task,
            sub,
            context_block=ctx_bundle["markdown"],
            all_subtasks=db.list_subtasks(task["id"]),
        )
        brief_path = _write_brief(cfg, f"{review_sub_id}.md", brief_text)
        _deliver_brief(herdr, agent_name, brief_path, f"请立即读取并验收子任务 {subtask_id} 的测试用例")
    except Exception:
        if created_ws:
            herdr.workspace_close(ws_id)
        elif tab_id:
            herdr.tab_close(tab_id)
        raise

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

    merged = merge_test_cases(sub.get("test_cases") or [], incoming, preserve_user_cases=True)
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
        merged_test_cases = merge_test_cases(merged_test_cases, norm_results, preserve_user_cases=True)

    # Safeguard 1: Auto-commit any uncommitted non-ignored source/test work before merging & reclaiming
    wt_path = Path(sub["worktree_path"]) if sub.get("worktree_path") else None
    is_merge_push = sub.get("subtask_kind") == "merge_push"
    if status == "done" and not is_merge_push and wt_path and wt_path.exists():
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

    # Safeguard 2: Archive untracked/gitignored deliverables (test reports, screenshots, fixtures)
    archive_note = ""
    if effective_status == "done" and cfg.auto_cleanup_done_worktree and wt_path and wt_path.exists():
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
        elif preserve_worktree and archive_note:
            db.add_event("worktree_preserved", archive_note, task_id=sub["task_id"], subtask_id=subtask_id)

    fields: dict[str, Any] = {
        "status": effective_status,
        "summary": summary,
        "artifacts": final_artifacts,
        "check_result": checks,
        "merged_commit": merged_commit or None,
        "test_cases": merged_test_cases,
        "scope_violations": scope_violations,
    }
    if effective_status in ("done", "failed"):
        fields["finished_at"] = utc_now()
        fields["waiting_on"] = []

    db.update_subtask(subtask_id, **fields)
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
    if effective_status == "done":
        woken = _wake_ready_waiters(cfg, db, herdr)
        should_dispatch = cfg.auto_dispatch_on_report if auto_dispatch is None else auto_dispatch
        if should_dispatch:
            # Global work-conserving dispatch across ALL tasks to keep zero idle slots
            dispatched = dispatch_ready(cfg, db, herdr)

        close_tab = sub.get("tab_id") if cfg.auto_close_done_agent else None
        rm_wt = sub.get("worktree_path") if cfg.auto_cleanup_done_worktree else None
        repo_path_str = str(cfg.repos[sub["repo"]].path) if (rm_wt and sub["repo"] in cfg.repos) else ""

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
        elif close_tab or (rm_wt and repo_path_str):
            auto_closed_tab = close_tab
            auto_removed_worktree = rm_wt if repo_path_str else None
            _schedule_post_done_cleanup(
                herdr,
                tab_id=close_tab,
                repo_path=repo_path_str,
                worktree_path=rm_wt or "",
            )
            upd: dict[str, Any] = {}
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

    return {
        "subtask": db.get_subtask(subtask_id),
        "report_path": str(report_path),
        "merge": merge_note,
        "woken": woken,
        "dispatched": dispatched,
        "auto_closed_tab": auto_closed_tab,
        "auto_removed_worktree": auto_removed_worktree,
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
                remove_worktree(cfg.repos[repo_name].path, merge_wt, force=True)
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
) -> None:
    """Close completed worker tab and remove its worktree after report exits (detached to avoid SIGHUP)."""
    if isinstance(herdr, HerdrClient):
        script = (
            "import shutil, subprocess, sys, time; "
            f"time.sleep({delay_sec:.1f}); "
            "herdr_bin, tid, rpath, wpath = sys.argv[1:5]; "
            "tid and subprocess.run([herdr_bin, 'tab', 'close', tid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); "
            "tid and wpath and time.sleep(0.5); "
            "rpath and wpath and (subprocess.run(['git', '-C', rpath, 'worktree', 'remove', '--force', wpath], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0 or shutil.rmtree(wpath, ignore_errors=True)); "
            "rpath and wpath and subprocess.run(['git', '-C', rpath, 'worktree', 'prune'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)"
        )
        try:
            subprocess.Popen(
                [sys.executable, "-c", script, herdr.binary, tab_id or "", repo_path, worktree_path],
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
        if repo_path and worktree_path and Path(worktree_path).exists():
            try:
                remove_worktree(Path(repo_path), Path(worktree_path), force=True)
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
    """Close finished Herdr tabs/workspaces and remove their git worktrees."""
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
        if wt and sub["repo"] in cfg.repos:
            try:
                remove_worktree(
                    cfg.repos[sub["repo"]].path,
                    Path(wt),
                    force=force or sub["status"] in ("done", "failed") or sub.get("subtask_kind") in ("followup", "merge_push"),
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


def run_auto_dispatch_tick(
    cfg: FleetConfig,
    herdr: HerdrClient,
    *,
    resource_probe_fn=None,
) -> dict[str, Any]:
    """Single non-blocking background patrol tick: sync, wake waiters, dispatch planners & ready subtasks."""
    with _dispatch_file_lock(cfg, blocking=False) as acquired:
        if not acquired:
            return {"skipped": True, "reason": "dispatch lock busy"}
        with FleetDB(cfg.db_path) as db:
            sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
            woken = _wake_ready_waiters(cfg, db, herdr)
            planners = dispatch_planners(cfg, db, herdr, resource_probe_fn=resource_probe_fn)
            disp = _dispatch_ready_unlocked(
                cfg,
                db,
                herdr,
                dry_run=False,
                resource_probe_fn=resource_probe_fn,
            )
        return {
            "skipped": False,
            "woken": woken,
            "planners": planners,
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
