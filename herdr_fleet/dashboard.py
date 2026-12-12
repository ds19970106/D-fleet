"""Statusline, CLI tables, executive digest, and interactive curses TUI dashboard for Herdr popup."""

from __future__ import annotations

import curses
from datetime import datetime, timezone
import json
import math
import time
import unicodedata
from typing import Any

from .config import FleetConfig, inherited_thinking_level, thinking_level_options
from .db import FleetDB
from .herdr_client import HerdrClient
from .mounted_agents import project_active_mounted_for_fleet
from .orchestrator import FleetView, dispatch_ready, sync_with_herdr


def _display_width(text: str) -> int:
    w = 0
    for ch in text:
        w += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return w


def _truncate(text: str, max_width: int) -> str:
    if max_width <= 0:
        return ""
    if _display_width(text) <= max_width:
        return text
    out: list[str] = []
    cur = 0
    for ch in text:
        cw = 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
        if cur + cw > max_width - 1:
            break
        out.append(ch)
        cur += cw
    return "".join(out) + "…"


def _elapsed(started_at: str) -> str:
    if not started_at:
        return "-"
    try:
        dt = datetime.strptime(started_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        secs = max(0, int((datetime.now(timezone.utc) - dt).total_seconds()))
        if secs < 60:
            return f"{secs}s"
        if secs < 3600:
            return f"{secs // 60}m{secs % 60:02d}s"
        return f"{secs // 3600}h{(secs % 3600) // 60:02d}m"
    except Exception:
        return "-"


def _format_cooldown_duration(rem_sec: int) -> str:
    if rem_sec <= 0:
        return "0s"
    if rem_sec < 60:
        return f"{rem_sec}s"
    return f"{int(math.ceil(rem_sec / 60.0))}m"


_AGENT_ROLE_LABELS: dict[str, str] = {
    "planner": "PLAN",
    "worker": "WORK",
    "qa": "QA",
    "followup": "FW",
    "merge_push": "MP",
    "test_review": "TR",
    "coordinator": "COORD",
}


def _agent_role_label(role: Any) -> str:
    """Short, fixed-width role tag so operators can tell Planner/QA/Worker apart at a glance."""
    key = str(role or "").strip().lower()
    if not key:
        return "-"
    if key in _AGENT_ROLE_LABELS:
        return _AGENT_ROLE_LABELS[key]
    return key.upper()[:5]


def _is_qa_subtask(sub: dict[str, Any]) -> bool:
    """Independent QA helper nodes use qa_* kinds (qa_design, qa_audit, ...)."""
    return str(sub.get("subtask_kind") or "").strip().lower().startswith("qa_")


def _qa_case_progress(sub: dict[str, Any]) -> tuple[int, int]:
    """Return (passed, total) test-case counts for a subtask's QA contract."""
    cases = sub.get("test_cases")
    if not isinstance(cases, list):
        return (0, 0)
    total = len(cases)
    passed = sum(
        1
        for tc in cases
        if isinstance(tc, dict) and str(tc.get("status") or "").strip().lower() == "pass"
    )
    return (passed, total)


def _qa_badge(sub: dict[str, Any]) -> str:
    """Render `QA:ready 3/3`-style badge; empty qa_status stays silent for legacy rows."""
    status = str(sub.get("qa_status") or "").strip()
    if not status:
        return ""
    badge = f"QA:{status}"
    passed, total = _qa_case_progress(sub)
    if total:
        badge += f" {passed}/{total}"
    return badge


def _task_active_qa(view: FleetView, task: dict[str, Any]) -> int:
    """Prefer orchestrator-provided counts['active_qa']; derive from live QA agents when absent."""
    counts = task.get("counts") or {}
    raw = counts.get("active_qa") if isinstance(counts, dict) else None
    if raw is not None:
        try:
            return max(0, int(raw))
        except (TypeError, ValueError):
            pass
    task_id = str(task.get("id") or "")
    derived = 0
    for agent in getattr(view, "agents", None) or []:
        if str(agent.get("role") or "").strip().lower() != "qa":
            continue
        if str(agent.get("task_id") or "") != task_id:
            continue
        if str(agent.get("display_status") or "") == "completed":
            continue
        derived += 1
    if derived:
        return derived
    subtasks = task.get("subtasks")
    if isinstance(subtasks, list):
        return sum(
            1
            for sub in subtasks
            if _is_qa_subtask(sub) and str(sub.get("status") or "") in ("running", "verifying")
        )
    return 0


def _total_active_qa(view: FleetView) -> int:
    tasks = getattr(view, "tasks", None) or []
    total = sum(_task_active_qa(view, t) for t in tasks)
    if total:
        return total
    return sum(
        1
        for agent in getattr(view, "agents", None) or []
        if str(agent.get("role") or "").strip().lower() == "qa"
        and str(agent.get("display_status") or "") != "completed"
    )


def format_auth_pools_line(auth_pools: dict[str, dict[str, Any]] | list[dict[str, Any]]) -> str:
    items: list[tuple[str, dict[str, Any]]] = []
    if isinstance(auth_pools, dict):
        items = [(str(k), v) for k, v in auth_pools.items() if isinstance(v, dict)]
    elif isinstance(auth_pools, list):
        items = [
            (str(v.get("name") or v.get("pool") or ""), v)
            for v in auth_pools
            if isinstance(v, dict) and (v.get("name") or v.get("pool"))
        ]
    if not items:
        return ""
    parts: list[str] = []
    for name, p in items:
        used = max(int(p.get("active", 0) or 0), int(p.get("working", 0) or 0))
        cap = int(p.get("max_concurrent", 0) or 0)
        rem = int(p.get("cooldown_remaining_sec", 0) or 0)
        in_cd = bool(p.get("in_cooldown")) or rem > 0
        token = f"{name}(W={used}/{cap})"
        if in_cd:
            cd_str = f" {_format_cooldown_duration(rem)}" if rem > 0 else ""
            token += f"[COOLDOWN{cd_str}]"
        parts.append(token)
    return "Pools: " + " ".join(parts)


def collect_pools_and_profiles(
    cfg: FleetConfig,
    db: FleetDB,
    view: FleetView | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Merge configured auth_pools/profiles with live FleetView counts and SQLite usage/cooldown state."""
    db_pool_states = db.get_pool_states() if hasattr(db, "get_pool_states") else {}
    db_prof_usage = db.get_profile_usage() if hasattr(db, "get_profile_usage") else {}
    view_pools = (getattr(view, "auth_pools", None) or {}) if view is not None else {}
    view_prof_usage = (getattr(view, "profile_usage", None) or {}) if view is not None else {}

    fallback_counts: dict[str, dict[str, int]] = {}
    if view is not None and getattr(view, "herdr_connected", False):
        label_to_pool = {
            p.label: getattr(p, "auth_pool", "")
            for p in cfg.profiles.values()
            if getattr(p, "auth_pool", "")
        }
        for ag in getattr(view, "agents", []) or []:
            # Mounted / standing (non-task) agents never hold an LLM auth_pool slot.
            if str(ag.get("role") or "") == "mounted" or str(ag.get("agent_kind") or "") == "mounted":
                continue
            ds = str(ag.get("display_status") or ag.get("herdr_status") or "")
            if ds == "completed":
                continue
            p_name = str(ag.get("auth_pool") or "")
            if not p_name:
                prof_key = str(ag.get("profile") or "")
                prof_cfg = cfg.profiles.get(prof_key)
                p_name = (
                    getattr(prof_cfg, "auth_pool", "")
                    if prof_cfg
                    else label_to_pool.get(str(ag.get("model") or ""), "")
                )
            if not p_name:
                continue
            b = fallback_counts.setdefault(p_name, {"active": 0, "working": 0, "blocked": 0})
            if ds == "working":
                b["active"] += 1
                b["working"] += 1
            elif ds in ("blocked", "stalled"):
                b["active"] += 1
                b["blocked"] += 1
            elif ag.get("subtask_status") in ("running", "blocked", "verifying"):
                b["active"] += 1
    elif not view_pools:
        for s in db.list_subtasks():
            if s.get("status") not in ("running", "blocked", "verifying"):
                continue
            eff_p = str(s.get("assigned_profile") or s.get("profile") or "")
            p_cfg = cfg.profiles.get(eff_p)
            pool_key = getattr(p_cfg, "auth_pool", "") if p_cfg else ""
            if not pool_key:
                continue
            b = fallback_counts.setdefault(pool_key, {"active": 0, "working": 0, "blocked": 0})
            b["active"] += 1
            if s.get("status") == "blocked":
                b["blocked"] += 1
            else:
                b["working"] += 1

    cfg_auth_pools = getattr(cfg, "auth_pools", {}) or {}
    all_pool_names = list(
        dict.fromkeys(
            [
                *cfg_auth_pools.keys(),
                *(
                    getattr(p, "auth_pool", "")
                    for p in cfg.profiles.values()
                    if getattr(p, "auth_pool", "")
                ),
                *view_pools.keys(),
                *db_pool_states.keys(),
                *fallback_counts.keys(),
            ]
        )
    )

    auth_pools: list[dict[str, Any]] = []
    for pool_name in all_pool_names:
        pool_cfg = cfg_auth_pools.get(pool_name)
        v_st = view_pools.get(pool_name) if isinstance(view_pools, dict) else None
        v_st = v_st or {}
        d_st = db_pool_states.get(pool_name) or {}
        fb = fallback_counts.get(pool_name) or {}
        has_db_row = pool_name in db_pool_states
        auth_pools.append(
            {
                "name": pool_name,
                "pool": pool_name,
                "label": pool_cfg.label if pool_cfg else str(v_st.get("label") or pool_name),
                "active": int(v_st.get("active", fb.get("active", 0))),
                "working": int(v_st.get("working", fb.get("working", 0))),
                "blocked": int(v_st.get("blocked", fb.get("blocked", 0))),
                "max_concurrent": (
                    pool_cfg.max_concurrent
                    if pool_cfg
                    else int(v_st.get("max_concurrent") or cfg.max_active_agents)
                ),
                "cooldown_sec": (
                    pool_cfg.cooldown_sec if pool_cfg else int(v_st.get("cooldown_sec") or 900)
                ),
                "priority": pool_cfg.priority if pool_cfg else int(v_st.get("priority") or 10),
                "dispatch_count": int(
                    d_st.get("dispatch_count", 0) if has_db_row else v_st.get("dispatch_count", 0)
                ),
                "error_count": int(
                    d_st.get("error_count", 0) if has_db_row else v_st.get("error_count", 0)
                ),
                "in_cooldown": bool(
                    d_st.get("in_cooldown", False) if has_db_row else v_st.get("in_cooldown", False)
                ),
                "cooldown_remaining_sec": int(
                    d_st.get("cooldown_remaining_sec", 0)
                    if has_db_row
                    else v_st.get("cooldown_remaining_sec", 0)
                ),
                "cooldown_until": (
                    d_st.get("cooldown_until") if has_db_row else v_st.get("cooldown_until")
                ),
                "last_error": str(
                    (d_st.get("last_error") if has_db_row else v_st.get("last_error")) or ""
                ),
                "last_dispatched_at": (
                    d_st.get("last_dispatched_at")
                    if has_db_row
                    else v_st.get("last_dispatched_at")
                ),
            }
        )

    profiles: list[dict[str, Any]] = []
    for name, p in cfg.profiles.items():
        u = db_prof_usage.get(name) or view_prof_usage.get(name) or {}
        # Options are derived from the already-loaded profile args: no file or
        # external-directory reads are added to this hot serialization path.
        level_options = thinking_level_options(p)
        level = getattr(p, "thinking_level", "")
        profiles.append(
            {
                "name": name,
                "label": p.label,
                "kind": p.kind,
                "tier": getattr(p, "tier", ""),
                "auth_pool": getattr(p, "auth_pool", ""),
                "max_concurrent": p.max_concurrent,
                "weight": getattr(p, "weight", 1),
                "spillover_from": list(p.spillover_from),
                "balance_with": list(getattr(p, "balance_with", [])),
                "balance_strategy": getattr(p, "balance_strategy", "account_first"),
                "fallback_profiles": list(getattr(p, "fallback_profiles", [])),
                "description": getattr(p, "description", ""),
                "args": list(getattr(p, "args", [])),
                "thinking_level": level,
                "thinking_level_options": level_options,
                "inherited_thinking_level": inherited_thinking_level(p) if level_options else "",
                "dispatch_count": int(u.get("dispatch_count", 0)),
                "last_dispatched_at": u.get("last_dispatched_at"),
            }
        )

    return auth_pools, profiles


def _pad(text: str, width: int) -> str:
    clipped = _truncate(text, width)
    pad_len = max(0, width - _display_width(clipped))
    return clipped + (" " * pad_len)


def format_profiles_table(
    cfg: FleetConfig,
    auth_pools: list[dict[str, Any]],
    profiles: list[dict[str, Any]],
) -> str:
    lines: list[str] = []
    simple_planner = getattr(cfg, "simple_planner_profile", "") or "-"
    lines.append(
        f"=== HERDR FLEET AUTH POOLS & PROFILES ===  "
        f"(Planners: hard={cfg.planner_profile}, simple={simple_planner})"
    )
    lines.append("")
    lines.append("AUTH POOLS:")
    if not auth_pools:
        lines.append("  (No auth pools configured)")
    else:
        lines.append(
            f"  {'POOL':<18} {'LABEL':<22} {'ACT/CAP':<9} {'DISPATCH':<9} "
            f"{'ERRORS':<7} {'STATUS':<18} {'LAST ERROR'}"
        )
        lines.append("  " + "-" * 104)
        for p in auth_pools:
            act_cap = f"{p['active']}/{p['max_concurrent']}"
            rem = int(p.get("cooldown_remaining_sec", 0) or 0)
            if p.get("in_cooldown") or rem > 0:
                st = f"COOLDOWN ({rem}s)"
            else:
                st = "READY"
            last_err = _truncate(str(p.get("last_error") or "-"), 36)
            lines.append(
                f"  {_pad(str(p['name']), 18)} {_pad(str(p['label']), 22)} {act_cap:<9} "
                f"{p['dispatch_count']:<9} {p['error_count']:<7} {st:<18} {last_err}"
            )

    lines.append("")
    lines.append("MODEL PROFILES:")
    if not profiles:
        lines.append("  (No model profiles configured)")
    else:
        lines.append(
            f"  {'PROFILE':<17} {'LABEL':<13} {'KIND':<6} {'TIER':<11} {'THINKING':<9} "
            f"{'AUTH_POOL':<17} {'CAP':<5} {'DISP':<6} {'BALANCE_WITH':<18} {'DESCRIPTION'}"
        )
        lines.append("  " + "-" * 126)
        for pr in profiles:
            bal = ",".join(pr.get("balance_with") or []) or "-"
            tier = pr.get("tier") or "-"
            thinking = pr.get("thinking_level") or "-"
            pool = pr.get("auth_pool") or "-"
            desc = _truncate(str(pr.get("description") or "-"), 38)
            lines.append(
                f"  {_pad(str(pr['name']), 17)} {_pad(str(pr['label']), 13)} {pr['kind']:<6} {tier:<11} "
                f"{_pad(str(thinking), 9)} "
                f"{_pad(str(pool), 17)} {pr['max_concurrent']:<5} {pr['dispatch_count']:<6} "
                f"{_pad(bal, 18)} {desc}"
            )
    return "\n".join(lines)


def format_statusline(view: FleetView) -> str:
    """Compact single-line status string for Herdr tab_bar_right."""
    if not view.herdr_connected:
        if view.mounted_agents > 0:
            return f"Fleet: offline | M:{view.mounted_agents}"
        return "Fleet: offline"

    parts = [f"W:{view.working}", f"I:{view.idle}"]
    if view.blocked > 0:
        parts.append(f"B:{view.blocked}!")
    if view.done > 0:
        parts.append(f"D:{view.done}")
    qa_active = _total_active_qa(view)
    if qa_active > 0:
        parts.append(f"Q:{qa_active}")
    counts_str = f"{' '.join(parts)}/{view.max_active_agents}"
    if view.host_resources and not view.host_resources.admitted:
        counts_str += " !GUARD"

    active_tasks = [
        t for t in view.tasks if t["status"] not in ("done", "cancelled", "paused", "deleting", "archived", "archiving")
    ]
    if not active_tasks:
        line = f"{counts_str} | 0 tasks"
    else:
        task_chips = [f"{t['id']}:{t['assigned_agents']}a" for t in active_tasks[:4]]
        if len(active_tasks) > 4:
            task_chips.append(f"+{len(active_tasks) - 4}")
        line = f"{counts_str} | {' '.join(task_chips)}"
    if view.mounted_agents > 0:
        line += f" (M:{view.mounted_agents})"
    return line


def _resolve_mounted_counts(
    view: FleetView,
    mounted_summary: dict[str, Any] | None,
) -> tuple[int, int, dict[str, Any] | None]:
    """Resolve active/total mounted-agent counts plus the richest summary available."""
    summary = mounted_summary if mounted_summary is not None else (view.mounted_agent_summary or None)
    active = int(getattr(view, "mounted_agents", 0) or 0)
    if summary is not None:
        active = max(active, int(summary.get("active", active) or 0))
        total = int(summary.get("total", active) or 0)
    else:
        total = active
    return active, total, summary


def format_status_table(
    view: FleetView,
    *,
    poller_summary: dict[str, Any] | None = None,
    mounted_summary: dict[str, Any] | None = None,
) -> str:
    lines: list[str] = []
    conn = "ONLINE" if view.herdr_connected else "OFFLINE"
    qa_total = _total_active_qa(view)
    qa_suffix = f" | QA: {qa_total}" if qa_total > 0 else ""
    lines.append(
        f"=== HERDR FLEET [{conn}] ===  "
        f"Working: {view.working} | Idle: {view.idle} | Blocked: {view.blocked} | "
        f"Done: {view.done} | Total: {view.total_agents} "
        f"(Tasks: {view.task_agents}, Mounted: {view.mounted_agents}) | Cap: {view.max_active_agents}{qa_suffix}"
    )
    mounted_active, mounted_total, mounted_detail = _resolve_mounted_counts(view, mounted_summary)
    if mounted_active > 0 or mounted_detail is not None:
        detail_parts: list[str] = []
        if mounted_detail:
            for label in ("working", "idle", "blocked"):
                detail_parts.append(f"{label}: {int(mounted_detail.get(label, 0) or 0)}")
            by_kind = mounted_detail.get("by_kind")
            if isinstance(by_kind, dict) and by_kind:
                kinds = ", ".join(f"{k}×{int(v)}" for k, v in sorted(by_kind.items()))
                detail_parts.append(f"kinds: {kinds}")
        detail_suffix = f" ({'; '.join(detail_parts)})" if detail_parts else ""
        lines.append(f"Mounted: {mounted_active} active / {mounted_total} total{detail_suffix}")
    if poller_summary is not None:
        lines.append(
            f"Pollers: {int(poller_summary.get('enabled', 0))} active / "
            f"{int(poller_summary.get('total', 0))} total | "
            f"findings: {int(poller_summary.get('total_findings', 0))} | "
            f"bugs: {int(poller_summary.get('bugs_created', 0))} | "
            f"fixed: {int(poller_summary.get('fixed', 0))}"
        )
    if view.host_resources:
        lines.append(view.host_resources.summary_line())
    if view.by_model:
        model_parts = [
            f"{m}(total={c['total']}, W={c['working']}, I={c['idle']}, B={c['blocked']})"
            for m, c in sorted(view.by_model.items())
        ]
        lines.append("Models: " + "  ".join(model_parts))
    auth_pools = getattr(view, "auth_pools", None)
    if auth_pools:
        pools_line = format_auth_pools_line(auth_pools)
        if pools_line:
            lines.append(pools_line)
    lines.append("")

    # Active & recent tasks
    lines.append("TASKS (with assigned agent counts):")
    if not view.tasks:
        lines.append("  (No tasks yet. Publish one with: herdr-fleet submit --repo core-app --title '...' '需求')")
    else:
        lines.append(f"  {'ID':<6} {'PRIO':<5} {'REPO':<13} {'STATUS':<10} {'AGENTS':<8} {'SUBTASKS (D/R/B/T)':<20} {'TITLE'}")
        lines.append("  " + "-" * 92)
        for t in view.tasks[:15]:
            c = t["counts"]
            prog = f"{c['done']}/{c['running']}/{c['blocked']}/{c['total']}"
            qa_n = _task_active_qa(view, t)
            if qa_n > 0:
                prog += f" QA:{qa_n}"
            prio_lbl = t.get("priority_label") or f"P{int(t.get('priority', 2))}"
            lines.append(
                f"  {t['id']:<6} {prio_lbl:<5} {t['repo']:<13} {t['status']:<10} "
                f"{t['assigned_agents']:<8} {prog:<20} {_truncate(t['title'], 36)}"
            )
    lines.append("")

    # Live Agents
    lines.append("LIVE AGENTS IN HERDR:")
    if not view.agents:
        lines.append("  (No live agents detected in Herdr)")
    else:
        lines.append(f"  {'NAME':<24} {'ROLE':<7} {'STATE':<9} {'MODEL':<12} {'TASK/SUB':<14} {'PANE':<8} {'ELAPSED':<8} {'WORKSPACE'}")
        lines.append("  " + "-" * 100)
        for a in view.agents:
            ts = a.get("subtask_id") or a.get("task_id") or "-"
            role_lbl = _agent_role_label(a.get("role"))
            role_cell = f"[{role_lbl}]" if role_lbl != "-" else "-"
            lines.append(
                f"  {_truncate(str(a.get('name') or '-'), 24):<24} {role_cell:<7} {str(a.get('herdr_status') or '-'):<9} "
                f"{_truncate(str(a.get('model') or '-'), 12):<12} {_truncate(str(ts), 14):<14} "
                f"{str(a.get('pane_id') or '-'):<8} {_elapsed(a.get('started_at') or ''):<8} "
                f"{_truncate(str(a.get('workspace_label') or '-'), 16)}"
            )
    return "\n".join(lines)


def _format_mounted_digest_section(db: FleetDB) -> str:
    """Render an active mounted / standing (non-task) agent section for the fleet-wide digest."""
    try:
        projection = project_active_mounted_for_fleet(db)
    except Exception:
        return ""
    agents = projection.get("agents") or []
    if not agents:
        return ""
    lines = [f"## 活跃常驻 / 挂载 Agent ({len(agents)})"]
    for a in agents:
        aid = str(a.get("agent_id") or "")
        name = str(a.get("name") or aid)
        kind = str(a.get("kind") or "")
        status = str(a.get("mounted_status") or a.get("display_status") or "")
        summary = str(a.get("summary") or "").strip()
        line = f"- `{aid}` {name} ({kind}, {status})"
        if summary:
            line += f"：{summary}"
        metrics = a.get("metrics") or []
        m_parts: list[str] = []
        for m in metrics:
            if not isinstance(m, dict):
                continue
            label = m.get("label") or m.get("key")
            if label is None:
                continue
            unit = m.get("unit") or ""
            m_parts.append(f"{label}={m.get('value')}{unit}")
        if m_parts:
            line += f" [{' '.join(m_parts)}]"
        lines.append(line)
    return "\n".join(lines)


def format_digest(db: FleetDB, task_id: str | None = None) -> str:
    """One-page executive digest of task progress, completed reports, and blockers."""
    tasks = [db.get_task(task_id)] if task_id else db.list_tasks(include_done=True)
    tasks = [t for t in tasks if t]

    lines: list[str] = []
    for t in tasks:
        subs = db.list_subtasks(t["id"])
        core_subs = [s for s in subs if str(s.get("subtask_kind") or "task").strip().lower() == "task"]
        qa_subs = [s for s in subs if _is_qa_subtask(s)]
        core_ids = {str(s.get("id") or "") for s in core_subs}
        aux_subs = [s for s in subs if str(s.get("id") or "") not in core_ids and not _is_qa_subtask(s)]
        done = [s for s in core_subs if s["status"] == "done"]
        running = [s for s in core_subs if s["status"] in ("running", "verifying")]
        blocked = [s for s in core_subs if s["status"] in ("blocked", "failed")]
        pending = [s for s in core_subs if s["status"] in ("pending", "ready")]

        lines.append(f"## [{t['id']}] {t['title']}  ({t['repo']} | {t['status']})")
        lines.append(
            f"- 进度：完成 {len(done)}/{len(core_subs)} | 进行中 {len(running)} | 阻塞/失败 {len(blocked)} | 待排 {len(pending)}"
        )

        if aux_subs:
            aux_labels = {
                "merge_push": "合并推送",
                "test_review": "独立复核",
                "followup": "扩展对话",
                "planner": "规划",
            }
            aux_counts: dict[str, int] = {}
            for s in aux_subs:
                kind = str(s.get("subtask_kind") or "other")
                aux_counts[kind] = aux_counts.get(kind, 0) + 1
            aux_parts = [f"{aux_labels.get(k, k)} {n}" for k, n in sorted(aux_counts.items())]
            lines.append("- 辅助节点（不计入核心进度）：" + " | ".join(aux_parts))

        qa_core = [s for s in core_subs if _qa_badge(s)]
        if qa_core:
            lines.append("- 子任务 QA 闭环：")
            for s in qa_core:
                line = f"  - `{s['id']}` ({s.get('status') or 'pending'}): {_qa_badge(s)}"
                mode = str(s.get("qa_mode") or "").strip()
                if mode:
                    line += f" | mode={mode}"
                qa_summary = str(s.get("qa_summary") or "").strip()
                if qa_summary:
                    line += f" | {_truncate(qa_summary, 60)}"
                lines.append(line)

        if qa_subs:
            lines.append("- 独立 QA Agent（qa_design/qa_audit）：")
            for s in qa_subs:
                qa_state = str(s.get("status") or "pending")
                elapsed = _elapsed(s.get("started_at") or "") if s.get("started_at") else "-"
                line = f"  - `{s['id']}` -> `{s.get('agent_name') or '-'}` ({qa_state}, {elapsed})"
                mode = str(s.get("qa_mode") or "").strip()
                if mode:
                    line += f" | mode={mode}"
                badge = _qa_badge(s)
                if badge:
                    line += f" | {badge}"
                qa_summary = str(s.get("qa_summary") or "").strip()
                if qa_summary:
                    line += f" | {_truncate(qa_summary, 60)}"
                lines.append(line)

        if blocked:
            lines.append("- 需要人工介入 / 异常：")
            for s in blocked:
                lines.append(
                    f"  - [{s['status'].upper()}] `{s['id']}` ({s['profile']}): "
                    f"{s['summary'] or '等待审批或已报错'}"
                )

        if done:
            lines.append("- 已完成成果：")
            for s in done:
                art = f" | 产物: {', '.join(s['artifacts'])}" if s["artifacts"] else ""
                chk = f" | 校验: {s['check_result']}" if s["check_result"] else ""
                lines.append(
                    f"  - `{s['id']}` ({s['profile']}): {s['summary'] or s['title']}{art}{chk}"
                )

        if running:
            lines.append("- 执行中 / 校验中：")
            for s in running:
                lines.append(
                    f"  - `{s['id']}` -> `{s.get('agent_name') or '-'}` "
                    f"({s['profile']}, {s.get('herdr_status')}, {_elapsed(s.get('started_at') or '')})"
                )
        lines.append("")

    if task_id is None:
        mounted_block = _format_mounted_digest_section(db)
        if mounted_block:
            if lines:
                lines.append("")
            lines.append(mounted_block)

    return "\n".join(lines).strip() or "暂无任务记录。"


def view_to_json(
    view: FleetView,
    *,
    poller_summary: dict[str, Any] | None = None,
    mounted_summary: dict[str, Any] | None = None,
) -> str:
    tasks: list[dict[str, Any]] = []
    for task in view.tasks:
        enriched = dict(task)
        counts = dict(task.get("counts") or {})
        counts["active_qa"] = _task_active_qa(view, task)
        enriched["counts"] = counts
        tasks.append(enriched)
    payload: dict[str, Any] = {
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
        },
        "by_model": view.by_model,
        "auth_pools": getattr(view, "auth_pools", None) or {},
        "profile_usage": getattr(view, "profile_usage", None) or {},
        "tasks": tasks,
        "agents": view.agents,
    }
    resolved_mounted = mounted_summary if mounted_summary is not None else (view.mounted_agent_summary or None)
    if resolved_mounted:
        payload["mounted_summary"] = resolved_mounted
    if poller_summary is not None:
        payload["poller_summary"] = poller_summary
    return json.dumps(payload, ensure_ascii=False, indent=2)


def run_dashboard(cfg: FleetConfig) -> None:
    """Interactive curses TUI designed for Herdr popup (prefix+shift+f)."""
    herdr = HerdrClient()

    def _draw(stdscr: "curses._CursesWindow") -> None:
        curses.curs_set(0)
        stdscr.nodelay(True)
        stdscr.timeout(200)
        curses.start_color()
        curses.use_default_colors()
        curses.init_pair(1, curses.COLOR_CYAN, -1)     # header / accent
        curses.init_pair(2, curses.COLOR_GREEN, -1)    # working / done
        curses.init_pair(3, curses.COLOR_YELLOW, -1)   # idle / pending
        curses.init_pair(4, curses.COLOR_RED, -1)      # blocked / failed
        curses.init_pair(5, curses.COLOR_MAGENTA, -1)  # model / task tag

        selected_idx = 0
        mode = "fleet"  # "fleet" | "digest"
        flash_msg = ""
        last_refresh = 0.0
        view: FleetView | None = None
        digest_lines: list[str] = []

        with FleetDB(cfg.db_path) as db:
            while True:
                now = time.monotonic()
                if view is None or (now - last_refresh) >= 2.0:
                    view = sync_with_herdr(cfg, db, herdr)
                    digest_lines = format_digest(db).splitlines()
                    last_refresh = now

                h, w = stdscr.getmaxyx()
                stdscr.erase()

                def put(y: int, x: int, text: str, n: int, attr: int = 0) -> None:
                    """Bounds-checked addnstr so tiny popups never raise curses.error."""
                    if y < 0 or y >= h or x < 0 or x >= w or n <= 0:
                        return
                    n = min(n, w - x)
                    if n <= 0:
                        return
                    stdscr.addnstr(y, x, text, n, attr)

                # Top summary bar
                guard_tag = ""
                if view.host_resources:
                    mem = f"{view.host_resources.free_mem_pct}%" if view.host_resources.free_mem_pct is not None else "?"
                    guard_tag = f"  Mem:{mem} Dsk:{view.host_resources.free_disk_gb:.0f}G"
                    if not view.host_resources.admitted:
                        guard_tag += " [THROTTLED]"
                qa_total = _total_active_qa(view)
                qa_tag = f" QA:{qa_total}" if qa_total > 0 else ""
                header = (
                    f" HERDR FLEET  "
                    f"W:{view.working} I:{view.idle} B:{view.blocked} D:{view.done} "
                    f"Tot:{view.total_agents}/{view.max_active_agents}{qa_tag}{guard_tag}"
                )
                if view.mounted_agents > 0:
                    header += f"  M:{view.mounted_agents}"
                put(0, 0, _truncate(header, w - 1), w - 1, curses.A_BOLD | curses.color_pair(1))

                # Model summary line
                if view.by_model:
                    m_str = " Models: " + "  |  ".join(
                        f"{m}: W={c['working']} I={c['idle']} B={c['blocked']}"
                        for m, c in sorted(view.by_model.items())
                    )
                else:
                    m_str = " Models: (no live agents)"
                if h > 2:
                    put(1, 0, _truncate(m_str, w - 1), w - 1, curses.color_pair(5))

                row = 3
                auth_pools = getattr(view, "auth_pools", None)
                if auth_pools:
                    pools_line = format_auth_pools_line(auth_pools)
                    if pools_line and h > 3:
                        any_cd = any(
                            bool(p.get("in_cooldown")) or int(p.get("cooldown_remaining_sec", 0) or 0) > 0
                            for p in (auth_pools.values() if isinstance(auth_pools, dict) else auth_pools)
                            if isinstance(p, dict)
                        )
                        p_color = curses.color_pair(4) | curses.A_BOLD if any_cd else curses.color_pair(1)
                        put(2, 0, _truncate(" " + pools_line, w - 1), w - 1, p_color)
                        row = 4

                if mode == "digest":
                    digest_hdr_row = min(row - 1 if row > 2 else 2, h - 1)
                    put(digest_hdr_row, 0, " [DIGEST VIEW - press 'd' to return]", w - 1, curses.A_BOLD)
                    for line in digest_lines[: max(0, h - (row + 2))]:
                        if row >= h - 2:
                            break
                        put(row, 1, _truncate(line, w - 2), w - 2)
                        row += 1
                else:
                    # Tasks block
                    put(row, 0, " ACTIVE TASKS (ID | Repo | Status | Assigned Agents | Done/Run/Blk/Tot | Title)", w - 1, curses.A_BOLD)
                    row += 1
                    active_tasks = [t for t in view.tasks if t.get("status") not in ("cancelled",)]
                    max_task_rows = max(3, min(len(active_tasks), (h - 10) // 2))
                    if not active_tasks:
                        put(row, 2, "(No tasks yet — run: herdr-fleet submit --repo core-app --title '...' '需求')", w - 3, curses.A_DIM)
                        row += 1
                    else:
                        for t in active_tasks[:max_task_rows]:
                            if row >= h - 5:
                                break
                            c = t.get("counts") or {}
                            qa_n = _task_active_qa(view, t)
                            qa_part = f" QA:{qa_n}" if qa_n > 0 else ""
                            line = (
                                f" {str(t.get('id') or ''):<5} {str(t.get('repo') or ''):<12} {str(t.get('status') or ''):<8} "
                                f"agents={int(t.get('assigned_agents') or 0):<2} "
                                f"(W:{int(t.get('working_agents') or 0)} I:{int(t.get('idle_agents') or 0)} B:{int(t.get('blocked_agents') or 0)}){qa_part}  "
                                f"{int(c.get('done') or 0)}/{int(c.get('running') or 0)}/{int(c.get('blocked') or 0)}/{int(c.get('total') or 0)}  "
                                f"{t.get('title') or ''}"
                            )
                            color = curses.color_pair(4) if t.get("status") in ("blocked", "failed") else (
                                curses.color_pair(2) if t.get("status") in ("running", "done") else curses.color_pair(3)
                            )
                            put(row, 0, _truncate(line, w - 1), w - 1, color)
                            row += 1

                    row += 1
                    if row < h - 3:
                        put(row, 0, " LIVE AGENTS (Enter to focus pane in Herdr)", w - 1, curses.A_BOLD)
                        row += 1

                    agents = view.agents
                    if agents:
                        selected_idx = max(0, min(selected_idx, len(agents) - 1))
                        for idx, a in enumerate(agents):
                            if row >= h - 2:
                                break
                            st = str(a.get("herdr_status") or "").upper()[:4]
                            role_lbl = _agent_role_label(a.get("role"))
                            ts = str(a.get("subtask_id") or a.get("task_id") or a.get("role") or "-")
                            line = (
                                f" [{st:<4}] {role_lbl:<4} {str(a.get('name') or '-'):<22} {str(a.get('model') or '-'):<10} "
                                f"{ts:<14} {str(a.get('pane_id') or '-'):<7} {_elapsed(a.get('started_at') or ''):<7} "
                                f"{a.get('workspace_label') or ''}"
                            )
                            attr = curses.A_REVERSE if idx == selected_idx else 0
                            if a.get("herdr_status") == "blocked":
                                attr |= curses.color_pair(4) | curses.A_BOLD
                            elif a.get("herdr_status") == "working":
                                attr |= curses.color_pair(2)
                            elif a.get("herdr_status") in ("idle", "done"):
                                attr |= curses.color_pair(3)
                            put(row, 0, _truncate(line, w - 1), w - 1, attr)
                            row += 1
                    elif row < h - 2:
                        put(row, 2, "(No live agents in Herdr)", w - 3, curses.A_DIM)

                # Footer
                footer = flash_msg or " [↑/↓] Select  [Enter] Focus Agent  [p] Dispatch Ready  [d] Digest  [r] Refresh  [q] Quit"
                put(h - 1, 0, _truncate(footer, w - 1), w - 1, curses.A_REVERSE)
                stdscr.refresh()

                key = stdscr.getch()
                if key == -1:
                    continue
                flash_msg = ""
                if key in (ord("q"), 27):
                    break
                elif key in (curses.KEY_UP, ord("k")):
                    selected_idx = max(0, selected_idx - 1)
                elif key in (curses.KEY_DOWN, ord("j")):
                    if view and view.agents:
                        selected_idx = min(len(view.agents) - 1, selected_idx + 1)
                elif key in (10, 13, curses.KEY_ENTER):
                    if view and view.agents:
                        target = view.agents[selected_idx]["name"]
                        herdr.agent_focus(target)
                        break
                elif key == ord("d"):
                    mode = "fleet" if mode == "digest" else "digest"
                elif key == ord("r"):
                    last_refresh = 0.0
                    flash_msg = " Synced with Herdr."
                elif key == ord("p"):
                    res = dispatch_ready(cfg, db, herdr)
                    flash_msg = f" Dispatched {len(res['launched'])} subtask(s), held {len(res['held'])}, errors {len(res['errors'])}."
                    last_refresh = 0.0

    curses.wrapper(_draw)
