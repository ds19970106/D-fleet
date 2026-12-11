"""Per-task token consumption monitoring & context-overhead alerting for herdr-fleet.

Parses real Codex (`CODEX_HOME/sessions/**/*.jsonl`) and AGY CLI
(`~/.gemini/antigravity-cli/brain/*/.system_generated/logs/transcript.jsonl`) logs with an
incremental (mtime, size) cache so polling adds <2ms overhead.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import re
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from .config import FleetConfig

_TASK_ID_RE = re.compile(r"\b(T\d{3,})\b")
_BRIEF_SUB_RE = re.compile(r"briefs/(T\d{3,}(?:-[A-Za-z0-9_-]+)?)\.md")
_WORKTREE_SUB_RE = re.compile(r"/worktrees/fleet/(T\d{3,})/([A-Za-z0-9_-]+)")

_MEM_CACHE_LOCK = threading.Lock()
_MEM_CACHE: dict[str, dict[str, Any]] = {}
_LAST_SCAN_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_SCAN_TTL_SEC = 15.0


@dataclass
class TokenAlertThresholds:
    context_overhead_warn_pct: float = 40.0
    context_overhead_crit_pct: float = 55.0
    min_input_for_overhead_alert: int = 100_000
    uncached_overhead_warn_pct: float = 25.0
    uncached_overhead_crit_pct: float = 40.0
    min_uncached_for_alert: int = 30_000
    brief_reads_warn: int = 2
    brief_chars_warn: int = 10_000
    brief_chars_crit: int = 16_000
    task_total_input_warn: int = 30_000_000


def _is_temp_state_dir(state_dir: Path) -> bool:
    try:
        return state_dir.resolve().is_relative_to(Path(tempfile.gettempdir()).resolve())
    except Exception:
        return False


def _load_disk_cache(cache_path: Path) -> dict[str, dict[str, Any]]:
    key = str(cache_path)
    with _MEM_CACHE_LOCK:
        if key in _MEM_CACHE:
            return _MEM_CACHE[key]
    data: dict[str, dict[str, Any]] = {}
    if cache_path.is_file():
        try:
            raw = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                data = raw
        except Exception:
            data = {}
    with _MEM_CACHE_LOCK:
        _MEM_CACHE[key] = data
    return data


def _save_disk_cache(cache_path: Path, data: dict[str, dict[str, Any]]) -> None:
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        tmp.replace(cache_path)
    except Exception:
        pass


def _parse_codex_session(path: Path) -> dict[str, Any] | None:
    """Parse a Codex JSONL rollout file into a compact Fleet token record (or None if not a Fleet task)."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except Exception:
        return None
    if not _TASK_ID_RE.search(text[:60000]):
        return None

    task_id = ""
    subtask_id = ""
    model = "codex"
    seen_totals: set[tuple[int, int]] = set()
    turns: list[tuple[int, int, int]] = []  # (in_total, in_cached, out_total)
    brief_deltas: list[tuple[int, int]] = []  # (turn_idx, delta_in)
    prev_in = 0
    last_cmd = ""
    cum_in = 0
    cum_cached = 0
    cum_out = 0

    for raw_ln in text.splitlines():
        if not raw_ln.strip():
            continue
        try:
            o = json.loads(raw_ln)
        except Exception:
            continue
        tp = o.get("type")
        pl = o.get("payload") or {}
        if tp == "session_meta" and isinstance(pl, dict):
            cwd = str(pl.get("cwd") or "")
            m = _WORKTREE_SUB_RE.search(cwd)
            if m:
                task_id = m.group(1)
                subtask_id = f"{m.group(1)}-{m.group(2)}"
            prov = str(pl.get("model_provider") or "")
            if prov:
                model = f"codex-{prov}"
        elif tp == "turn_context" and isinstance(pl, dict):
            m_name = str(pl.get("model") or "").strip()
            if m_name:
                model = m_name
        elif tp == "response_item" and isinstance(pl, dict):
            ptype = pl.get("type")
            if ptype == "message" and not task_id:
                for c in pl.get("content") or []:
                    if isinstance(c, dict) and c.get("text"):
                        bm = _BRIEF_SUB_RE.search(str(c["text"]))
                        if bm:
                            subtask_id = bm.group(1)
                            task_id = subtask_id.split("-", 1)[0]
                            break
            elif ptype == "function_call":
                last_cmd = str(pl.get("arguments") or "")
                if not task_id:
                    bm = _BRIEF_SUB_RE.search(last_cmd)
                    if bm:
                        subtask_id = bm.group(1)
                        task_id = subtask_id.split("-", 1)[0]
        elif tp == "event_msg" and isinstance(pl, dict) and pl.get("type") == "token_count":
            info = pl.get("info")
            if not isinstance(info, dict):
                continue
            tot = info.get("total_token_usage") or {}
            last = info.get("last_token_usage") or {}
            ti = int(tot.get("input_tokens") or 0)
            tc = int(tot.get("cached_input_tokens") or 0)
            to = int(tot.get("output_tokens") or 0)
            if ti == 0 and to == 0:
                continue
            key = (ti, to)
            if key in seen_totals:
                continue
            seen_totals.add(key)
            cum_in, cum_cached, cum_out = ti, tc, to
            cur_in = int(last.get("input_tokens") or 0)
            cur_c = int(last.get("cached_input_tokens") or 0)
            cur_o = int(last.get("output_tokens") or 0)
            tidx = len(turns)
            delta = max(0, cur_in - prev_in) if tidx > 0 else 0
            # Note: function_call output from turn tidx-1 lands on turn tidx; check if brief was read
            if tidx > 0 and f"briefs/{task_id}" in last_cmd and task_id:
                brief_deltas.append((tidx, delta))
            turns.append((cur_in, cur_c, cur_o))
            prev_in = cur_in

    if not task_id or not turns:
        return None
    n = len(turns)
    t0_in = turns[0][0]
    t0_new = max(0, turns[0][0] - turns[0][1])
    sys_cum = t0_in * n
    brief_tok = sum(d for _, d in brief_deltas)
    brief_cum = sum(d * (n - k) for k, d in brief_deltas)
    brief_reads = len(brief_deltas)
    uncached = max(0, cum_in - cum_cached)

    return {
        "task_id": task_id,
        "subtask_id": subtask_id or task_id,
        "harness": "codex",
        "model": model,
        "turns": n,
        "input_tokens": cum_in,
        "cached_input_tokens": cum_cached,
        "uncached_input_tokens": uncached,
        "output_tokens": cum_out,
        "t0_tokens": t0_in,
        "t0_new_tokens": t0_new,
        "brief_tokens": brief_tok,
        "brief_reads": brief_reads,
        "sys_cum_tokens": sys_cum,
        "brief_cum_tokens": brief_cum,
        "source": str(path),
    }


def _parse_agy_transcript(path: Path) -> dict[str, Any] | None:
    """Parse an AGY CLI brain transcript.jsonl file for a Fleet agent session."""
    try:
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            head = fh.read(16000)
    except Exception:
        return None
    bm = _BRIEF_SUB_RE.search(head)
    if not bm:
        return None
    subtask_id = bm.group(1)
    task_id = subtask_id.split("-", 1)[0]

    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except Exception:
        return None

    turns: list[tuple[int, int, int]] = []  # (in_new, in_cached, out_total)
    model = "agy"
    for raw_ln in lines:
        if "PLANNER_RESPONSE" not in raw_ln:
            continue
        try:
            o = json.loads(raw_ln)
        except Exception:
            continue
        if o.get("type") != "PLANNER_RESPONSE":
            continue
        in_new = int(o.get("input_tokens") or 0)
        in_cache = int(o.get("cache_read_tokens") or 0)
        out_tot = int(o.get("output_tokens") or 0) + int(o.get("thinking_tokens") or 0)
        if in_new == 0 and in_cache == 0 and out_tot == 0:
            continue
        if o.get("model"):
            model = str(o["model"])
        turns.append((in_new, in_cache, out_tot))

    if not turns:
        return None
    n = len(turns)
    tot_new = sum(x[0] for x in turns)
    tot_cache = sum(x[1] for x in turns)
    tot_in = tot_new + tot_cache
    tot_out = sum(x[2] for x in turns)
    t0_total = turns[0][0] + turns[0][1]
    t0_new = turns[0][0]
    t1_total = (turns[1][0] + turns[1][1]) if n >= 2 else t0_total
    brief_tok = max(0, t1_total - t0_total) if n >= 2 else 0
    brief_reads = 1 if brief_tok > 0 else 0
    sys_cum = t0_total * n
    brief_cum = brief_tok * max(0, n - 1)

    return {
        "task_id": task_id,
        "subtask_id": subtask_id,
        "harness": "agy",
        "model": model,
        "turns": n,
        "input_tokens": tot_in,
        "cached_input_tokens": tot_cache,
        "uncached_input_tokens": tot_new,
        "output_tokens": tot_out,
        "t0_tokens": t0_total,
        "t0_new_tokens": t0_new,
        "brief_tokens": brief_tok,
        "brief_reads": brief_reads,
        "sys_cum_tokens": sys_cum,
        "brief_cum_tokens": brief_cum,
        "source": str(path),
    }


def _collect_brief_sizes(briefs_dir: Path) -> dict[str, dict[str, int]]:
    """Map task_id -> {subtask_or_stem: char_len} for existing brief markdown files."""
    out: dict[str, dict[str, int]] = {}
    if not briefs_dir.is_dir():
        return out
    for p in briefs_dir.glob("T*.md"):
        if not p.is_file():
            continue
        stem = p.stem
        tid = stem.split("-", 1)[0]
        if not _TASK_ID_RE.fullmatch(tid):
            continue
        try:
            clen = len(p.read_text(encoding="utf-8", errors="replace"))
        except Exception:
            continue
        out.setdefault(tid, {})[stem] = clen
    return out


def _default_codex_session_roots(cfg: FleetConfig) -> list[Path]:
    roots: list[Path] = []
    seen: set[str] = set()
    for p in cfg.profiles.values():
        if p.kind != "codex":
            continue
        raw = str((p.env or {}).get("CODEX_HOME") or "").strip()
        chome = Path(raw).expanduser() if raw else (Path.home() / ".codex")
        sdir = chome / "sessions"
        key = str(sdir)
        if key not in seen and sdir.is_dir():
            seen.add(key)
            roots.append(sdir)
    return roots


def load_dismissed_token_alerts(state_dir: Path) -> set[str]:
    p = state_dir / "dismissed_token_alerts.json"
    if not p.is_file():
        return set()
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            return {str(x) for x in raw if str(x).strip()}
    except Exception:
        pass
    return set()


def dismiss_token_alert(state_dir: Path, task_id: str) -> list[str]:
    cur = load_dismissed_token_alerts(state_dir)
    cur.add(str(task_id).strip().upper())
    out = sorted(cur)
    p = state_dir / "dismissed_token_alerts.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    invalidate_token_scan_cache()
    return out


def dismiss_token_alerts_batch(state_dir: Path, task_ids: list[str]) -> list[str]:
    cur = load_dismissed_token_alerts(state_dir)
    for tid in task_ids:
        s = str(tid or "").strip().upper()
        if s:
            cur.add(s)
    out = sorted(cur)
    p = state_dir / "dismissed_token_alerts.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    invalidate_token_scan_cache()
    return out


def invalidate_token_scan_cache() -> None:
    with _MEM_CACHE_LOCK:
        _LAST_SCAN_CACHE.clear()


def collect_task_token_report(
    cfg: FleetConfig,
    *,
    tasks: list[dict[str, Any]] | None = None,
    thresholds: TokenAlertThresholds | None = None,
    codex_session_roots: list[Path] | None = None,
    agy_brain_dir: Path | None = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """Collect per-task token metrics and context-overhead alerts with incremental caching."""
    th = thresholds or TokenAlertThresholds()
    is_tmp = _is_temp_state_dir(cfg.state_dir)
    cache_key = f"{cfg.state_dir}:{bool(codex_session_roots)}:{bool(agy_brain_dir)}"

    if not force_refresh and codex_session_roots is None and agy_brain_dir is None:
        with _MEM_CACHE_LOCK:
            cached = _LAST_SCAN_CACHE.get(cache_key)
            if cached and (time.monotonic() - cached[0]) < _SCAN_TTL_SEC:
                return _finalize_with_tasks(cached[1], tasks, cfg.state_dir, th)

    cache_path = cfg.state_dir / "token_cache.json"
    disk_cache = _load_disk_cache(cache_path)
    cache_dirty = False

    sessions: list[dict[str, Any]] = []

    # 1. Codex sessions
    if codex_session_roots is not None:
        c_roots = [Path(r) for r in codex_session_roots if Path(r).is_dir()]
    elif is_tmp:
        c_roots = []
    else:
        c_roots = _default_codex_session_roots(cfg)

    for root in c_roots:
        for jp in root.rglob("*.jsonl"):
            if not jp.is_file():
                continue
            try:
                st = jp.stat()
            except OSError:
                continue
            sig = [st.st_mtime_ns, st.st_size]
            ck = str(jp)
            entry = disk_cache.get(ck)
            if entry and entry.get("sig") == sig:
                rec = entry.get("rec")
            else:
                rec = _parse_codex_session(jp)
                disk_cache[ck] = {"sig": sig, "rec": rec}
                cache_dirty = True
            if rec:
                sessions.append(rec)

    # 2. AGY CLI transcripts
    if agy_brain_dir is not None:
        a_root = Path(agy_brain_dir)
    elif is_tmp:
        a_root = None
    else:
        a_root = Path.home() / ".gemini" / "antigravity-cli" / "brain"

    if a_root and a_root.is_dir():
        for d in a_root.iterdir():
            if not d.is_dir():
                continue
            tf = d / ".system_generated" / "logs" / "transcript.jsonl"
            if not tf.is_file():
                continue
            try:
                st = tf.stat()
            except OSError:
                continue
            sig = [st.st_mtime_ns, st.st_size]
            ck = str(tf)
            entry = disk_cache.get(ck)
            if entry and entry.get("sig") == sig:
                rec = entry.get("rec")
            else:
                rec = _parse_agy_transcript(tf)
                disk_cache[ck] = {"sig": sig, "rec": rec}
                cache_dirty = True
            if rec:
                sessions.append(rec)

    if cache_dirty:
        _save_disk_cache(cache_path, disk_cache)

    brief_sizes = _collect_brief_sizes(cfg.briefs_dir)

    raw_snapshot = {"sessions": sessions, "brief_sizes": brief_sizes}
    if codex_session_roots is None and agy_brain_dir is None:
        with _MEM_CACHE_LOCK:
            _LAST_SCAN_CACHE[cache_key] = (time.monotonic(), raw_snapshot)

    return _finalize_with_tasks(raw_snapshot, tasks, cfg.state_dir, th)


def _finalize_with_tasks(
    raw_snapshot: dict[str, Any],
    tasks: list[dict[str, Any]] | None,
    state_dir: Path,
    th: TokenAlertThresholds,
) -> dict[str, Any]:
    sessions: list[dict[str, Any]] = raw_snapshot["sessions"]
    brief_sizes: dict[str, dict[str, int]] = raw_snapshot["brief_sizes"]

    by_task_sessions: dict[str, list[dict[str, Any]]] = {}
    for s in sessions:
        by_task_sessions.setdefault(s["task_id"], []).append(s)

    known_task_meta: dict[str, dict[str, Any]] = {}
    if tasks is not None:
        for t in tasks:
            known_task_meta[t["id"]] = t

    task_ids = sorted(
        set(by_task_sessions.keys()) | set(brief_sizes.keys()) | set(known_task_meta.keys()),
        reverse=True,
    )
    dismissed = load_dismissed_token_alerts(state_dir)

    by_task: dict[str, dict[str, Any]] = {}
    alerts: list[dict[str, Any]] = []
    grand_in = 0
    grand_out = 0
    grand_ovh = 0

    for tid in task_ids:
        t_sessions = sorted(by_task_sessions.get(tid, []), key=lambda x: x["subtask_id"])
        t_briefs = brief_sizes.get(tid, {})
        if not t_sessions and not t_briefs:
            continue

        tot_in = sum(s["input_tokens"] for s in t_sessions)
        tot_cache = sum(s["cached_input_tokens"] for s in t_sessions)
        tot_new = sum(s["uncached_input_tokens"] for s in t_sessions)
        tot_out = sum(s["output_tokens"] for s in t_sessions)
        sys_cum = sum(s["sys_cum_tokens"] for s in t_sessions)
        brief_cum = sum(s["brief_cum_tokens"] for s in t_sessions)
        ovh_cum = sys_cum + brief_cum
        unc_ovh = sum(s["t0_new_tokens"] + min(s["brief_tokens"], s["uncached_input_tokens"]) for s in t_sessions)
        turns = sum(s["turns"] for s in t_sessions)
        max_brief_reads = max((s["brief_reads"] for s in t_sessions), default=0)
        chunked_subs = [s["subtask_id"] for s in t_sessions if s["brief_reads"] >= th.brief_reads_warn]
        max_brief_chars = max(t_briefs.values(), default=0)
        max_brief_name = max(t_briefs, key=t_briefs.get) if t_briefs else ""

        ovh_pct = round((ovh_cum / tot_in * 100.0), 1) if tot_in > 0 else 0.0
        unc_ovh_pct = round((unc_ovh / tot_new * 100.0), 1) if tot_new > 0 else 0.0
        cache_hit_pct = round((tot_cache / tot_in * 100.0), 1) if tot_in > 0 else 0.0

        reasons: list[str] = []
        severity = "ok"

        def _bump(sev: str) -> None:
            nonlocal severity
            if sev == "critical" or severity == "ok":
                severity = sev

        if tot_in >= th.min_input_for_overhead_alert:
            if ovh_pct >= th.context_overhead_crit_pct:
                _bump("critical")
                reasons.append(f"系统/上下文提示词占输入 {ovh_pct:.1f}% (≥{th.context_overhead_crit_pct:.0f}%红线)")
            elif ovh_pct >= th.context_overhead_warn_pct:
                _bump("warn")
                reasons.append(f"系统/上下文提示词占输入 {ovh_pct:.1f}% (≥{th.context_overhead_warn_pct:.0f}%预警)")

        if tot_new >= th.min_uncached_for_alert:
            if unc_ovh_pct >= th.uncached_overhead_crit_pct:
                _bump("critical")
                reasons.append(f"未缓存首读提示词占比 {unc_ovh_pct:.1f}% (≥{th.uncached_overhead_crit_pct:.0f}%)")
            elif unc_ovh_pct >= th.uncached_overhead_warn_pct:
                _bump("warn")
                reasons.append(f"未缓存首读提示词占比 {unc_ovh_pct:.1f}% (≥{th.uncached_overhead_warn_pct:.0f}%)")

        if chunked_subs:
            _bump("warn")
            reasons.append(f"{len(chunked_subs)} 个子任务 Brief 触发分片重读 (最高 {max_brief_reads} 次: {', '.join(chunked_subs[:3])})")

        if max_brief_chars >= th.brief_chars_crit:
            _bump("critical")
            reasons.append(f"任务书体积过大 ({max_brief_name}: {max_brief_chars:,} chars ≥ {th.brief_chars_crit:,})")
        elif max_brief_chars >= th.brief_chars_warn:
            _bump("warn")
            reasons.append(f"任务书体积偏大 ({max_brief_name}: {max_brief_chars:,} chars ≥ {th.brief_chars_warn:,})")

        if tot_in >= th.task_total_input_warn:
            _bump("warn")
            reasons.append(f"单任务总输入消耗偏高 ({tot_in / 1_000_000:.1f}M tokens)")

        grand_in += tot_in
        grand_out += tot_out
        grand_ovh += ovh_cum

        task_entry = {
            "task_id": tid,
            "agent_count": len(t_sessions),
            "turns": turns,
            "total_tokens": tot_in + tot_out,
            "input_tokens": tot_in,
            "cached_input_tokens": tot_cache,
            "uncached_input_tokens": tot_new,
            "cache_hit_pct": cache_hit_pct,
            "output_tokens": tot_out,
            "sys_cum_tokens": sys_cum,
            "brief_cum_tokens": brief_cum,
            "context_overhead_tokens": ovh_cum,
            "context_overhead_pct": ovh_pct,
            "uncached_overhead_tokens": unc_ovh,
            "uncached_overhead_pct": unc_ovh_pct,
            "max_brief_chars": max_brief_chars,
            "max_brief_name": max_brief_name,
            "max_brief_reads": max_brief_reads,
            "chunked_subtasks": chunked_subs,
            "alert_level": severity,
            "alert_reasons": reasons,
            "dismissed": tid in dismissed,
            "agents": [
                {
                    "subtask_id": s["subtask_id"],
                    "harness": s["harness"],
                    "model": s["model"],
                    "turns": s["turns"],
                    "input_tokens": s["input_tokens"],
                    "uncached_input_tokens": s["uncached_input_tokens"],
                    "output_tokens": s["output_tokens"],
                    "t0_tokens": s["t0_tokens"],
                    "brief_tokens": s["brief_tokens"],
                    "brief_reads": s["brief_reads"],
                    "context_overhead_pct": round(
                        ((s["sys_cum_tokens"] + s["brief_cum_tokens"]) / s["input_tokens"] * 100.0)
                        if s["input_tokens"] > 0
                        else 0.0,
                        1,
                    ),
                }
                for s in t_sessions
            ],
        }
        by_task[tid] = task_entry

        # Emit alert only for tasks currently present in FleetDB (when tasks list is passed) and not dismissed
        in_scope = (tasks is None) or (tid in known_task_meta)
        if in_scope and severity != "ok" and tid not in dismissed:
            tmeta = known_task_meta.get(tid) or {}
            alerts.append(
                {
                    "id": f"token:{tid}",
                    "task_id": tid,
                    "task_title": str(tmeta.get("title") or ""),
                    "task_status": str(tmeta.get("status") or ""),
                    "repo": str(tmeta.get("repo") or ""),
                    "kind": "token_overhead",
                    "severity": severity,
                    "reason": "；".join(reasons),
                    "reasons": reasons,
                    "total_tokens": tot_in + tot_out,
                    "input_tokens": tot_in,
                    "context_overhead_pct": ovh_pct,
                    "uncached_overhead_pct": unc_ovh_pct,
                    "max_brief_chars": max_brief_chars,
                    "max_brief_reads": max_brief_reads,
                    "recommended_action": "context_audit",
                    "auto_opt_eligible": True,
                }
            )

    alerts.sort(key=lambda a: (0 if a["severity"] == "critical" else 1, -a["context_overhead_pct"], a["task_id"]))
    summary = {
        "tracked_tasks": len(by_task),
        "total_tokens": grand_in + grand_out,
        "total_input_tokens": grand_in,
        "total_output_tokens": grand_out,
        "context_overhead_tokens": grand_ovh,
        "context_overhead_pct": round((grand_ovh / grand_in * 100.0), 1) if grand_in > 0 else 0.0,
        "alert_count": len(alerts),
        "critical_count": sum(1 for a in alerts if a["severity"] == "critical"),
        "warn_count": sum(1 for a in alerts if a["severity"] == "warn"),
        "thresholds": asdict(th),
    }
    return {
        "summary": summary,
        "by_task": by_task,
        "alerts": alerts,
    }
