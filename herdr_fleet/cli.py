"""Unified CLI entrypoint for herdr-fleet."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

from .config import ensure_default_config, load_config, remove_repo_from_config, upsert_repo_in_config
from .contexts import (
    build_planner_context_bundle,
    build_worker_context_bundle,
    delete_context,
    get_context,
    list_contexts,
    save_context,
)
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
    correct_subtask,
    delete_task_and_resources,
    dispatch_planners,
    dispatch_ready,
    ensure_coordinator,
    finish_planner,
    pause_task,
    read_agent_output,
    record_test_review,
    report_subtask,
    resolve_live_target,
    resume_stalled_agent,
    resume_task,
    send_message_to_agent,
    set_task_priority,
    spawn_followup_agent,
    spawn_merge_push_agent,
    spawn_test_reviewer,
    submit_task,
    submit_test_plan,
    sync_with_herdr,
    wait_for_dependencies,
    watch_loop,
)
from .resources import probe_host_resources
from .web_server import (
    DASHBOARD_HTML_PATH,
    build_merge_push_info_payload,
    build_task_results_payload,
    read_task_artifact,
    serve_forever,
)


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
    p_repo = sub.add_parser("repo", help="Add or remove a managed repository in config.toml")
    repo_sub = p_repo.add_subparsers(dest="repo_action", required=True)
    p_repo_add = repo_sub.add_parser("add", help="Add or update a repository in config.toml")
    p_repo_add.add_argument("name", help="Repository name key (e.g. my_service)")
    p_repo_add.add_argument("path", help="Local absolute path to the git repository")
    p_repo_add.add_argument("--base", default="main", help="Default base branch (default: main)")
    p_repo_add.add_argument("--agents-md", default="", help="Optional path to AGENTS.md")
    p_repo_add.add_argument("--check-cmd", default="", help="Optional pre-commit/repo check command")
    p_repo_add.add_argument("--build-hint", default="", help="Optional build hint shown to agents")
    p_repo_rm = repo_sub.add_parser("remove", help="Remove a repository from config.toml (does NOT delete local files)")
    p_repo_rm.add_argument("name", help="Repository name key to remove")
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
        help="Optional explicit planner profile (e.g. architect, think-pro); empty auto-selects",
    )
    p_sub.add_argument(
        "--priority",
        default="P2",
        help="Task scheduling priority: P0 (urgent) / P1 (high) / P2 (normal, default) / P3 (low)",
    )
    p_sub.add_argument(
        "--request-id",
        default="",
        help="Optional idempotency key (e.g. chat message_id) to prevent duplicate task creation",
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

    p_prio = sub.add_parser("priority", help="Set scheduling priority (P0..P3) for a task")
    p_prio.add_argument("task_id", help="Task ID (e.g. T013)")
    p_prio.add_argument("level", help="Priority level: P0 (urgent), P1 (high), P2 (normal), P3 (low)")

    # send / read / results / artifact / followup-close / resume-subtask (full bot/CLI parity with web UI)
    p_send = sub.add_parser("send", help="Send a message and/or local file attachments to a live agent, subtask, or task chat")
    p_send.add_argument("target", help="Agent name, pane_id, subtask_id (e.g. T010-s1), or task_id (e.g. T010)")
    p_send.add_argument("--attach", action="append", default=[], help="Attach a local file path (repeatable)")
    p_send.add_argument("message", nargs="*", help="Message text to deliver")

    p_read = sub.add_parser("read", help="Read recent terminal output from a live agent, subtask, or task chat")
    p_read.add_argument("target", help="Agent name, pane_id, subtask_id, or task_id")
    p_read.add_argument("--lines", type=int, default=60, help="Number of tail lines to read (default: 60)")
    p_read.add_argument("--json", action="store_true", help="Output structured JSON")

    p_results = sub.add_parser("results", help="List a task's deliverables, git integration diffs, and subtask summaries")
    p_results.add_argument("task_id", help="Task ID (e.g. T008)")
    p_results.add_argument("--json", action="store_true", help="Output structured JSON")

    p_art = sub.add_parser("artifact", help="Read full content of a task deliverable (from disk or git integration branch)")
    p_art.add_argument("task_id", help="Task ID (e.g. T008)")
    p_art.add_argument("path", help="Deliverable relative repo path or absolute path (from `herdr-fleet results`)")
    p_art.add_argument("--repo", default="", help="Repository name (needed for relative repo paths)")
    p_art.add_argument("--ref", default="", help="Optional git ref override (default: fleet/<task_id>-integration)")
    p_art.add_argument("--json", action="store_true", help="Output structured JSON")

    p_fw_close = sub.add_parser("followup-close", help="Conclude and clean up a task's derived conversation")
    p_fw_close.add_argument("target", help="Follow-up subtask ID (e.g. T010-f1) or parent Task ID (e.g. T010)")
    p_fw_close.add_argument("--summary", default="", help="Optional closing summary")

    p_rsub = sub.add_parser("resume-subtask", help="Resume a stalled or blocked subtask agent")
    p_rsub.add_argument("subtask_id", help="Subtask ID (e.g. T013-s2)")
    p_rsub.add_argument("message", nargs="*", help="Optional custom continuation instruction")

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
    p_mp.add_argument("--info", action="store_true", help="Preview changed repos, selectable branches, and auto-filtered files without launching")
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
    p_rep.add_argument("--test-results", default="", help="Optional JSON string or path to JSON file with per-test-case results")
    p_rep.add_argument("--no-dispatch", action="store_true", help="Do not immediately auto-dispatch ready subtasks")

    # test-plan / test-review / correct
    p_tp = sub.add_parser("test-plan", help="Publish a subtask's designed test cases (triggers non-blocking context-aware review)")
    p_tp.add_argument("subtask_id", help="Subtask ID (e.g. T001-s1)")
    p_tp.add_argument("--file", type=Path, default=None, help="Path to JSON file containing test_cases array (or {'test_cases': [...]})")
    p_tp.add_argument("--json", dest="json_str", default="", help="Inline JSON array of test cases")
    p_tp.add_argument("--source", default="worker", help="Author source tag (default: worker)")
    p_tp.add_argument("--no-review", action="store_true", help="Do not auto-spawn asynchronous full-context test reviewer")

    p_tr = sub.add_parser("test-review", help="Record full-context test-case review verdict (or trigger a new review)")
    p_tr.add_argument("subtask_id", help="Subtask ID (e.g. T001-s1)")
    p_tr.add_argument("--status", choices=["approved", "needs_revision"], default=None, help="Review verdict")
    p_tr.add_argument("--comment", default="", help="Review explanation or revision guidance")
    p_tr.add_argument("--add-tests", default="", help="Optional JSON array or file path of extra required test cases")
    p_tr.add_argument("--trigger", action="store_true", help="Trigger a new asynchronous full-context review agent instead of recording verdict")
    p_tr.add_argument("--keep-reviewer", action="store_true", help="Do not auto-close the reviewer tab")

    p_cor = sub.add_parser("correct", help="Send mid-flight corrections, extra test cases, or scope updates to a subtask")
    p_cor.add_argument("subtask_id", help="Subtask ID (e.g. T001-s1)")
    p_cor.add_argument("--add-test", action="append", default=[], help="Add a test case (plain title or JSON object; repeatable)")
    p_cor.add_argument("--scope", default="", help="Updated scope_summary boundary description")
    p_cor.add_argument("--write-scope", default="", help="Comma-separated updated write_scope paths")
    p_cor.add_argument("--modules", default="", help="Comma-separated updated module IDs")
    p_cor.add_argument("--no-deliver", action="store_true", help="Save to DB without pushing to live terminal")
    p_cor.add_argument("message", nargs="*", help="Correction instruction text")

    # context hub
    p_ctx = sub.add_parser("context", help="Manage Global & Module architectural contexts injected into Planners and Workers")
    ctx_sub = p_ctx.add_subparsers(dest="ctx_action", required=True)
    p_ctx_ls = ctx_sub.add_parser("list", help="List all configured context documents")
    p_ctx_ls.add_argument("--layer", choices=["global", "module"], default=None, help="Filter by layer")
    p_ctx_ls.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_show = ctx_sub.add_parser("show", help="Show a context document in full")
    p_ctx_show.add_argument("id", help="Context ID")
    p_ctx_show.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_set = ctx_sub.add_parser("set", help="Create or update a context document")
    p_ctx_set.add_argument("id", help="Context slug ID (e.g. backend-architecture)")
    p_ctx_set.add_argument("--title", default="", help="Display title")
    p_ctx_set.add_argument("--layer", choices=["global", "module"], default="module", help="Context layer")
    p_ctx_set.add_argument("--summary", default="", help="One-line summary shown in Planner module index")
    p_ctx_set.add_argument("--repos", default="", help="Comma-separated repo names")
    p_ctx_set.add_argument("--paths", default="", help="Comma-separated path patterns")
    p_ctx_set.add_argument("--keywords", default="", help="Comma-separated trigger keywords")
    p_ctx_set.add_argument("--inject-to", choices=["both", "planner", "worker"], default="both", help="Injection target")
    p_ctx_set.add_argument("--priority", type=int, default=50, help="Sort priority (lower appears first)")
    p_ctx_set.add_argument("--disabled", action="store_true", help="Save as disabled")
    p_ctx_set.add_argument("--file", type=Path, default=None, help="Read Markdown content from file")
    p_ctx_set.add_argument("--content", default=None, help="Inline Markdown content")

    p_ctx_del = ctx_sub.add_parser("delete", help="Delete a context document")
    p_ctx_del.add_argument("id", help="Context ID")

    p_ctx_prev = ctx_sub.add_parser("preview", help="Simulate which contexts are injected for a Planner or Worker")
    p_ctx_prev.add_argument("--role", choices=["planner", "worker"], default="planner")
    p_ctx_prev.add_argument("--repo", default="CROSS", help="Repo name (or CROSS for planner)")
    p_ctx_prev.add_argument("--title", default="", help="Sample task/subtask title")
    p_ctx_prev.add_argument("--description", default="", help="Sample requirement/prompt text")
    p_ctx_prev.add_argument("--modules", default="", help="Comma-separated explicit module IDs")
    p_ctx_prev.add_argument("--write-scope", default="", help="Comma-separated write_scope paths (for worker)")
    p_ctx_prev.add_argument("--json", action="store_true", help="Output structured JSON")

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


def _load_json_list_arg(raw: str) -> list[Any]:
    text = str(raw or "").strip()
    if not text:
        return []
    p = Path(text)
    if p.exists() and p.is_file():
        data = json.loads(p.read_text(encoding="utf-8"))
    else:
        data = json.loads(text)
    if isinstance(data, dict) and isinstance(data.get("test_cases"), list):
        return data["test_cases"]
    if isinstance(data, list):
        return data
    return [data]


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

    if args.command == "repo":
        if args.repo_action == "add":
            saved_r = upsert_repo_in_config(
                cfg,
                name=args.name,
                path=args.path,
                default_base=args.base,
                agents_md=args.agents_md,
                repo_check_cmd=args.check_cmd,
                build_hint=args.build_hint,
            )
            print(json.dumps({"ok": True, "name": saved_r.name, "path": str(saved_r.path), "default_base": saved_r.default_base}, ensure_ascii=False, indent=2))
            return 0
        if args.repo_action == "remove":
            ok = remove_repo_from_config(cfg, args.name)
            if not ok:
                raise SystemExit(f"Repo not found in config: {args.name}")
            print(json.dumps({"ok": True, "deleted": args.name}, ensure_ascii=False, indent=2))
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
                priority=args.priority,
                dedup_key=str(args.request_id or "").strip() or None,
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

        if args.command == "priority":
            res = set_task_priority(db, args.task_id, args.level)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "send":
            msg = " ".join(args.message).strip()
            resolved_target, _ = resolve_live_target(db, herdr, args.target)
            res = send_message_to_agent(
                herdr,
                target=resolved_target,
                message=msg,
                attachments=args.attach,
            )
            note = f"Sent message to {resolved_target}" + (f" with {len(args.attach)} file(s)" if args.attach else "")
            db.add_event("agent_message", note)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "read":
            res = read_agent_output(db, herdr, args.target, lines=args.lines)
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                print(f"=== {res['target']} ({res['pane_id']}, last {res['lines']} lines) ===")
                print(res["output"])
            return 0

        if args.command == "results":
            res = build_task_results_payload(cfg, args.task_id, herdr=herdr)
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                t = res["task"]
                print(f"=== {t['id']} [{t['status']} | {t.get('priority_label', 'P2')}] {t['title']} ===")
                print("\nDeliverables:")
                for d in res.get("deliverables") or []:
                    tag = " [PRIMARY]" if d.get("is_primary") else ""
                    print(f"  - [{d.get('repo') or 'report'}] {d.get('rel_path') or d.get('path')}{tag}")
                if res.get("integrations"):
                    print("\nGit Integrations:")
                    for ig in res["integrations"]:
                        st = "PUSHED" if ig.get("already_pushed") else "UNPUSHED"
                        print(f"  - {ig['repo']} ({ig['integration_branch']} -> {ig['base_branch']}) [{st}] ({len(ig.get('changed_files') or [])} files)")
                print("\nSubtask Summaries:")
                for s in res.get("subtasks") or []:
                    print(f"  - {s['id']} [{s['status']}] ({s['repo']}): {s.get('summary') or s['title']}")
            return 0

        if args.command == "artifact":
            repo_arg = str(args.repo or "").strip()
            if not repo_arg and not Path(args.path).is_absolute():
                # Auto-infer repo from task deliverables if user omitted --repo
                bundle = build_task_results_payload(cfg, args.task_id, herdr=herdr)
                for d in bundle.get("deliverables") or []:
                    if args.path in (d.get("rel_path"), d.get("path"), d.get("name")):
                        repo_arg = str(d.get("repo") or "")
                        break
            res = read_task_artifact(
                cfg,
                path=args.path,
                task_id=args.task_id,
                repo_name=repo_arg,
                git_ref=args.ref,
            )
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                print(res.get("content") or "")
            return 0

        if args.command == "followup-close":
            target_id = str(args.target or "").strip()
            sub_id = target_id
            if not db.get_subtask(target_id):
                # Allow passing parent task_id (e.g. T010) to close its active derived chat
                fw_subs = [
                    s for s in db.list_subtasks(target_id)
                    if s.get("subtask_kind") == "followup" and s["status"] not in ("done", "failed")
                ]
                if not fw_subs:
                    raise SystemExit(f"No active derived conversation found for '{target_id}'")
                sub_id = fw_subs[0]["id"]
            res = close_followup_agent(cfg, db, herdr, sub_id, summary=args.summary)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "resume-subtask":
            msg = " ".join(args.message).strip()
            res = resume_stalled_agent(cfg, db, herdr, subtask_id=args.subtask_id, message=msg)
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
            if args.info:
                info = build_merge_push_info_payload(cfg, args.task_id, herdr=herdr)
                print(json.dumps(info, ensure_ascii=False, indent=2))
                return 0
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
            test_results = _load_json_list_arg(args.test_results) if args.test_results else None
            res = report_subtask(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                status=args.status,
                summary=args.summary,
                artifacts=artifacts,
                checks=args.checks,
                test_results=test_results,
                auto_dispatch=False if args.no_dispatch else None,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "test-plan":
            if args.file:
                raw_data = json.loads(args.file.read_text(encoding="utf-8"))
                tcs = raw_data.get("test_cases") if isinstance(raw_data, dict) else raw_data
            elif args.json_str:
                tcs = _load_json_list_arg(args.json_str)
            else:
                raise SystemExit("Provide either --file <path> or --json '<array>'")
            res = submit_test_plan(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                test_cases=tcs if isinstance(tcs, list) else [tcs],
                source=args.source,
                trigger_review=False if args.no_review else None,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "test-review":
            if args.trigger:
                res = spawn_test_reviewer(cfg, db, herdr, args.subtask_id)
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0
            if not args.status:
                raise SystemExit("Specify --status approved|needs_revision (or --trigger to spawn reviewer)")
            extra_tests = _load_json_list_arg(args.add_tests) if args.add_tests else None
            res = record_test_review(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                status=args.status,
                comment=args.comment,
                add_tests=extra_tests,
                close_reviewer=not args.keep_reviewer,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "correct":
            msg = " ".join(args.message).strip()
            add_tests: list[Any] = []
            for raw_t in args.add_test:
                s = raw_t.strip()
                if not s:
                    continue
                if s.startswith("{") or s.startswith("["):
                    parsed = json.loads(s)
                    add_tests.extend(parsed if isinstance(parsed, list) else [parsed])
                else:
                    add_tests.append(s)
            ws_list = [x.strip() for x in args.write_scope.split(",") if x.strip()] if args.write_scope else None
            mod_list = [x.strip() for x in args.modules.split(",") if x.strip()] if args.modules else None
            res = correct_subtask(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                message=msg,
                add_tests=add_tests or None,
                scope_summary=args.scope,
                write_scope=ws_list,
                modules=mod_list,
                deliver=not args.no_deliver,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "context":
            if args.ctx_action == "list":
                docs = list_contexts(cfg.contexts_dir, include_disabled=True, layer=args.layer)
                if args.json:
                    print(
                        json.dumps(
                            {"contexts_dir": str(cfg.contexts_dir), "contexts": [d.to_dict() for d in docs]},
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                else:
                    print(f"Contexts dir: {cfg.contexts_dir}")
                    for d in docs:
                        st = "ON " if d.enabled else "OFF"
                        repos_s = ",".join(d.repos) if d.repos else "*"
                        print(f"[{st}] {d.layer:<6} p={d.priority:<3} {d.id:<22} repos=[{repos_s}]  {d.title}")
                return 0
            if args.ctx_action == "show":
                doc = get_context(cfg.contexts_dir, args.id)
                if not doc:
                    raise SystemExit(f"Context not found: {args.id}")
                if args.json:
                    print(json.dumps(doc.to_dict(), ensure_ascii=False, indent=2))
                else:
                    print(f"# [{doc.id}] {doc.title} ({doc.layer} | enabled={doc.enabled} | inject={doc.inject_to})")
                    if doc.summary:
                        print(f"Summary: {doc.summary}")
                    if doc.repos:
                        print(f"Repos: {', '.join(doc.repos)}")
                    if doc.keywords:
                        print(f"Keywords: {', '.join(doc.keywords)}")
                    print("\n" + doc.content)
                return 0
            if args.ctx_action == "set":
                existing = get_context(cfg.contexts_dir, args.id)
                if args.file:
                    body_text = args.file.read_text(encoding="utf-8")
                elif args.content is not None:
                    body_text = args.content
                elif existing:
                    body_text = existing.content
                else:
                    body_text = ""
                payload = {
                    "id": args.id,
                    "title": args.title or (existing.title if existing else args.id),
                    "layer": args.layer,
                    "summary": args.summary if args.summary else (existing.summary if existing else ""),
                    "repos": [x.strip() for x in args.repos.split(",") if x.strip()] if args.repos else (existing.repos if existing else []),
                    "path_patterns": [x.strip() for x in args.paths.split(",") if x.strip()] if args.paths else (existing.path_patterns if existing else []),
                    "keywords": [x.strip() for x in args.keywords.split(",") if x.strip()] if args.keywords else (existing.keywords if existing else []),
                    "inject_to": args.inject_to,
                    "priority": args.priority,
                    "enabled": not args.disabled,
                    "content": body_text,
                }
                saved = save_context(cfg.contexts_dir, payload)
                print(json.dumps(saved.to_dict(), ensure_ascii=False, indent=2))
                return 0
            if args.ctx_action == "delete":
                ok = delete_context(cfg.contexts_dir, args.id)
                if not ok:
                    raise SystemExit(f"Context not found: {args.id}")
                print(json.dumps({"deleted": args.id}, ensure_ascii=False, indent=2))
                return 0
            if args.ctx_action == "preview":
                mods = [x.strip() for x in args.modules.split(",") if x.strip()]
                ws = [x.strip() for x in args.write_scope.split(",") if x.strip()]
                if args.role == "worker":
                    bundle = build_worker_context_bundle(
                        cfg.contexts_dir,
                        repo=args.repo,
                        write_scope=ws,
                        declared_modules=mods,
                        title=args.title,
                        prompt_text=args.description,
                    )
                else:
                    bundle = build_planner_context_bundle(
                        cfg.contexts_dir,
                        task_repo=args.repo,
                        title=args.title,
                        description=args.description,
                        explicit_modules=mods,
                    )
                if args.json:
                    print(json.dumps(bundle, ensure_ascii=False, indent=2))
                else:
                    print("Matched contexts:", ", ".join(f"{c['id']}({c['reason']})" for c in bundle["injected"]) or "(none)")
                    print("\n" + (bundle["markdown"] or "(empty)"))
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
