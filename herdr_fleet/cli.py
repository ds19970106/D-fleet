"""Unified CLI entrypoint for herdr-fleet."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

from .config import ensure_default_config, load_config
from .dashboard import (
    collect_pools_and_profiles,
    format_digest,
    format_profiles_table,
    format_status_table,
    format_statusline,
    run_dashboard,
    view_to_json,
)
from .db import FleetDB
from .git_ops import run_with_build_lock
from .herdr_client import HerdrClient
from .orchestrator import (
    apply_plan,
    cleanup_subtasks,
    close_followup_agent,
    delete_task_and_resources,
    dispatch_planners,
    dispatch_ready,
    ensure_coordinator,
    finish_planner,
    pause_task,
    report_subtask,
    resume_task,
    spawn_followup_agent,
    spawn_merge_push_agent,
    submit_task,
    sync_with_herdr,
    wait_for_dependencies,
    watch_loop,
)
from .resources import probe_host_resources
from .web_server import DASHBOARD_HTML_PATH, serve_forever


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="herdr-fleet",
        description="Herdr-native multi-agent orchestrator, DAG dispatcher, and dashboard.",
    )
    parser.add_argument("--config", type=Path, default=None, help="Override config.toml path")
    sub = parser.add_subparsers(dest="command", required=True)

    # init / repos / resources / profiles
    sub.add_parser("init", help="Initialize default config.toml and SQLite state DB")
    sub.add_parser("repos", help="List all configured repositories in the fleet")
    sub.add_parser("resources", help="Probe live macOS memory/disk/load admission guard")

    p_prof = sub.add_parser(
        "profiles",
        aliases=["usage"],
        help="Show configured Auth Pools, Model Profiles, usage counts, and cooldown states",
    )
    p_prof.add_argument("--json", action="store_true", help="Output structured JSON")
    p_prof.add_argument(
        "--reset-cooldown",
        nargs="?",
        const="ALL",
        default=None,
        metavar="POOL",
        help="Clear cooldown for a specific pool, or ALL (default when value omitted) to clear all pools",
    )

    # coordinator
    p_coord = sub.add_parser("coordinator", help="Manage the unified Coordinator agent pane in Herdr")
    p_coord.add_argument("action", choices=["start", "focus", "restart"], default="start", nargs="?")

    # submit
    p_sub = sub.add_parser("submit", help="Publish a new development task to the unified entry point")
    p_sub.add_argument(
        "--repo",
        default="CROSS",
        help="Target repository name from config.toml, or CROSS for multi-repo tasks (default: CROSS)",
    )
    p_sub.add_argument("--title", required=True, help="Short task title")
    p_sub.add_argument("--attach", action="append", default=[], help="Attach a local file path (repeatable)")
    p_sub.add_argument("--plan", type=Path, default=None, help="Optional pre-built DAG plan JSON file")
    p_sub.add_argument("--auto-dispatch", action="store_true", help="Dispatch ready subtasks immediately if --plan is given")
    p_sub.add_argument("--coordinator", action="store_true", help="Route to single persistent fleet-coord instead of spawning an independent parallel Planner")
    p_sub.add_argument("--no-coordinator", action="store_true", help="Record task in DB without launching Planner or Coordinator")
    p_sub.add_argument(
        "--planner-profile",
        default="",
        help="Optional explicit planner profile (e.g. architect, think-pro, think-lite); empty auto-selects by task difficulty",
    )
    p_sub.add_argument("description", nargs="*", help="Detailed task requirements")

    # planner-done
    p_pdone = sub.add_parser("planner-done", help="Close an ephemeral task Planner tab and launch queued planners")
    p_pdone.add_argument("task_id", help="Task ID (e.g. T001)")

    # delete / pause / resume
    p_del = sub.add_parser("delete", help="Delete a task and close/remove its Herdr tabs, workspace, and worktrees")
    p_del.add_argument("task_id", help="Task ID (e.g. T003)")

    p_pause = sub.add_parser("pause", help="Pause an active task (stop running tabs while preserving worktrees & edits)")
    p_pause.add_argument("task_id", help="Task ID (e.g. T010)")

    p_resume = sub.add_parser("resume", help="Resume a paused task and re-dispatch its subtasks")
    p_resume.add_argument("task_id", help="Task ID (e.g. T010)")
    p_resume.add_argument("--no-dispatch", action="store_true", help="Restore status without immediately dispatching")

    # followup (derived interactive conversation anchored to a task deliverable)
    p_fw = sub.add_parser("followup", help="Launch a derived interactive conversation subagent for a task deliverable")
    p_fw.add_argument("task_id", help="Parent Task ID (e.g. T003)")
    p_fw.add_argument("--doc", default="", help="Deliverable path (relative repo path or absolute path)")
    p_fw.add_argument("--repo", default="", help="Target repo name")
    p_fw.add_argument("--profile", default="", help="Model profile (default: coordinator_profile)")
    p_fw.add_argument("--no-focus", action="store_true", help="Do not switch Herdr focus")
    p_fw.add_argument("question", nargs="*", help="Opening question or follow-up instruction")

    # merge-push (automated merge, conflict resolution, commit, and push subagent)
    p_mp = sub.add_parser("merge-push", help="Launch an agent to merge task changes into a target branch, resolve conflicts, commit, and push")
    p_mp.add_argument("task_id", help="Completed Task ID (e.g. T001)")
    p_mp.add_argument("--repo", default="", help="Specific repository name (omit to include all changed repos)")
    p_mp.add_argument("--branch", default="", help="Target branch to merge & push to (default: repo default_base e.g. main)")
    p_mp.add_argument("--remote", default="", help="Git remote name (default: origin)")
    p_mp.add_argument("--source", default="", help="Override source branch (default: fleet/<task_id>-integration)")
    p_mp.add_argument("--profile", default="", help="Model profile (default: coordinator_profile)")
    p_mp.add_argument("--no-focus", action="store_true", help="Do not switch Herdr focus")
    p_mp.add_argument("note", nargs="*", help="Optional extra instructions for the merge-push agent")

    # plan
    p_plan = sub.add_parser("plan", help="Apply or inspect a task's parallel DAG plan")
    plan_sub = p_plan.add_subparsers(dest="plan_action", required=True)
    p_plan_apply = plan_sub.add_parser("apply", help="Apply a plan JSON file (or '-' for stdin) to a task")
    p_plan_apply.add_argument("task_id", help="Task ID (e.g. T001)")
    p_plan_apply.add_argument("plan_file", help="Path to plan JSON file, or '-' for stdin")
    p_plan_show = plan_sub.add_parser("show", help="Show subtasks of a task")
    p_plan_show.add_argument("task_id", help="Task ID")

    # dispatch
    p_disp = sub.add_parser("dispatch", help="Launch parallel subagents for ready, non-conflicting subtasks")
    p_disp.add_argument("--task", default=None, help="Limit dispatch to a specific task ID")
    p_disp.add_argument("--max-workers", type=int, default=None, help="Override global max_active_agents")
    p_disp.add_argument("--dry-run", action="store_true", help="Show what would be dispatched without launching panes")

    # report
    p_rep = sub.add_parser("report", help="Submit structured completion/blocker report for a subtask")
    p_rep.add_argument("subtask_id", help="Subtask ID (e.g. T001-s1)")
    p_rep.add_argument("--status", required=True, choices=["done", "failed", "blocked", "verifying"])
    p_rep.add_argument("--summary", required=True, help="One-line summary of outcome or blocker")
    p_rep.add_argument("--artifacts", default="", help="Comma-separated modified files, commits, or output paths")
    p_rep.add_argument("--checks", default="", help="Verification/test/repo_check results")
    p_rep.add_argument("--no-dispatch", action="store_true", help="Do not immediately auto-dispatch ready subtasks")

    # wait-for (dynamic mid-flight dependency pause & wakeup)
    p_wait = sub.add_parser("wait-for", help="Pause a running subtask until upstream subtasks finish and auto-wake it")
    p_wait.add_argument("subtask_id", help="Current subtask ID (e.g. T001-s3)")
    p_wait.add_argument("--on", required=True, help="Comma-separated upstream subtask IDs to wait for")
    p_wait.add_argument("--reason", default="", help="Why this subtask is waiting")

    # status / statusline / dashboard / digest
    p_status = sub.add_parser("status", help="Show fleet summary, active tasks with assigned agents, and live agents")
    p_status.add_argument("--json", action="store_true", help="Output machine-readable JSON")

    sub.add_parser("statusline", help="Print ultra-fast single-line status for Herdr tab_bar_right")
    sub.add_parser("dashboard", help="Open interactive real-time TUI dashboard (for Herdr popup)")

    p_web = sub.add_parser("web", help="Run local web dashboard server (127.0.0.1:8765)")
    p_web.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    p_web.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")
    p_web.add_argument("--open", action="store_true", help="Open dashboard in default browser")

    p_dig = sub.add_parser("digest", help="Print compressed executive summary of task progress and results")
    p_dig.add_argument("task_id", nargs="?", default=None, help="Optional Task ID")

    # watch
    p_watch = sub.add_parser("watch", help="Continuously sync Herdr state and auto-dispatch unblocked subtasks")
    p_watch.add_argument("--interval", type=int, default=None, help="Polling interval in seconds")
    p_watch.add_argument("--no-dispatch", action="store_true", help="Sync state only without auto-dispatching")

    # cleanup
    p_clean = sub.add_parser("cleanup", help="Close finished Herdr tabs/workspaces and remove git worktrees")
    p_clean.add_argument("subtask_id", nargs="?", default=None, help="Specific subtask ID to clean")
    p_clean.add_argument("--task", default=None, help="Clean finished subtasks of a task")
    p_clean.add_argument("--all-done", action="store_true", help="Clean all done/failed subtasks")
    p_clean.add_argument("--force", action="store_true", help="Force git worktree removal even with untracked files")

    # build-lock
    p_lock = sub.add_parser("build-lock", help="Run a heavy build/test command under a per-repo serial flock")
    p_lock.add_argument("repo", help="Repository lock key (e.g. core-app or backend-svc)")
    p_lock.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to run (prefix with --)")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init":
        cfg_path = ensure_default_config(args.config) if args.config else ensure_default_config()
        cfg = load_config(cfg_path)
        with FleetDB(cfg.db_path):
            pass
        print(f"Initialized config: {cfg.config_path}")
        print(f"Initialized state DB: {cfg.db_path}")
        return 0

    cfg = load_config(args.config)
    herdr = HerdrClient()

    if args.command == "repos":
        for name, r in cfg.repos.items():
            exists = "OK" if r.path.exists() else "MISSING"
            print(f"{name:<22} [{exists:<7}] {r.path}  (base={r.default_base})")
        return 0

    if args.command == "resources":
        snap = probe_host_resources(cfg.guard)
        print(snap.summary_line())
        return 0 if snap.admitted else 1

    if args.command == "build-lock":
        cmd = list(args.cmd)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            print("Error: specify command after --", file=sys.stderr)
            return 2
        return run_with_build_lock(cfg.locks_dir, args.repo, cmd)

    if args.command == "dashboard":
        run_dashboard(cfg)
        return 0

    if args.command == "web":
        if args.open:
            import webbrowser
            webbrowser.open(f"http://{args.host}:{args.port}")
        serve_forever(cfg, host=args.host, port=args.port)
        return 0

    with FleetDB(cfg.db_path) as db:
        if args.command in ("profiles", "usage"):
            reset_info: dict[str, Any] | None = None
            if args.reset_cooldown is not None:
                raw_pool = str(args.reset_cooldown).strip()
                pool_target = None if (not raw_pool or raw_pool.upper() == "ALL") else raw_pool
                cleared = db.clear_pool_cooldown(pool_target)
                target_label = pool_target or "ALL"
                db.add_event(
                    "pool_cooldown_reset",
                    f"Reset cooldown for auth pool: {target_label} (cleared={cleared})",
                )
                reset_info = {"pool": target_label, "cleared": cleared}

            view = sync_with_herdr(cfg, db, herdr)
            auth_pools, profiles = collect_pools_and_profiles(cfg, db, view)
            if args.json:
                payload: dict[str, Any] = {
                    "planner_profile": cfg.planner_profile,
                    "simple_planner_profile": cfg.simple_planner_profile,
                    "auth_pools": auth_pools,
                    "profiles": profiles,
                }
                if reset_info is not None:
                    payload["reset_cooldown"] = reset_info
                print(json.dumps(payload, ensure_ascii=False, indent=2))
            else:
                if reset_info is not None:
                    print(
                        f"[Cooldown Reset] pool={reset_info['pool']} "
                        f"(cleared {reset_info['cleared']} pool state(s))\n"
                    )
                print(format_profiles_table(cfg, auth_pools, profiles))
            return 0

        if args.command == "statusline":
            view = sync_with_herdr(cfg, db, herdr, include_repo_changes=False)
            print(format_statusline(view))
            return 0

        if args.command == "status":
            view = sync_with_herdr(cfg, db, herdr)
            print(view_to_json(view) if args.json else format_status_table(view))
            return 0

        if args.command == "digest":
            sync_with_herdr(cfg, db, herdr)
            print(format_digest(db, args.task_id))
            return 0

        if args.command == "coordinator":
            res = ensure_coordinator(
                cfg,
                herdr,
                focus=(args.action == "focus"),
                restart=(args.action == "restart"),
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "submit":
            desc = " ".join(args.description).strip()
            mode = "none" if args.no_coordinator else ("coordinator" if args.coordinator else "planner")
            task = submit_task(
                cfg,
                db,
                herdr,
                title=args.title,
                repo=args.repo,
                description=desc,
                attachments=args.attach,
                plan_file=args.plan,
                auto_dispatch=args.auto_dispatch,
                mode=mode,
                planner_profile=str(args.planner_profile or "").strip(),
            )
            print(json.dumps(task, ensure_ascii=False, indent=2))
            return 0

        if args.command == "planner-done":
            res = finish_planner(cfg, db, herdr, args.task_id)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "delete":
            res = delete_task_and_resources(cfg, db, herdr, args.task_id)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "pause":
            res = pause_task(cfg, db, herdr, args.task_id)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "resume":
            res = resume_task(cfg, db, herdr, args.task_id, auto_dispatch=not args.no_dispatch)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "followup":
            q = " ".join(args.question).strip()
            res = spawn_followup_agent(
                cfg,
                db,
                herdr,
                args.task_id,
                deliverable_path=args.doc,
                repo_name=args.repo,
                profile_name=args.profile,
                question=q,
                focus=not args.no_focus,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "merge-push":
            note = " ".join(args.note).strip()
            res = spawn_merge_push_agent(
                cfg,
                db,
                herdr,
                args.task_id,
                repo_name=args.repo,
                target_branch=args.branch,
                remote=args.remote,
                source_branch=args.source,
                profile_name=args.profile,
                note=note,
                focus=not args.no_focus,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "plan":
            if args.plan_action == "apply":
                if args.plan_file == "-":
                    plan_data = json.load(sys.stdin)
                else:
                    plan_data = json.loads(Path(args.plan_file).read_text(encoding="utf-8"))
                saved = apply_plan(cfg, db, args.task_id, plan_data)
                print(json.dumps({"task_id": args.task_id, "subtasks": [s["id"] for s in saved]}, ensure_ascii=False, indent=2))
                return 0
            if args.plan_action == "show":
                subs = db.list_subtasks(args.task_id)
                print(json.dumps(subs, ensure_ascii=False, indent=2))
                return 0

        if args.command == "dispatch":
            res = dispatch_ready(
                cfg,
                db,
                herdr,
                task_id=args.task,
                max_workers=args.max_workers,
                dry_run=args.dry_run,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "report":
            artifacts = [x.strip() for x in args.artifacts.split(",") if x.strip()]
            res = report_subtask(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                status=args.status,
                summary=args.summary,
                artifacts=artifacts,
                checks=args.checks,
                auto_dispatch=False if args.no_dispatch else None,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "wait-for":
            dep_ids = [x.strip() for x in args.on.split(",") if x.strip()]
            res = wait_for_dependencies(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                dep_ids=dep_ids,
                reason=args.reason,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "watch":
            watch_loop(cfg, db, herdr, interval=args.interval, auto_dispatch=not args.no_dispatch)
            return 0

        if args.command == "cleanup":
            res = cleanup_subtasks(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                task_id=args.task,
                all_done=args.all_done,
                force=args.force,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
