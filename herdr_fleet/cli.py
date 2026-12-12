"""Unified CLI entrypoint for herdr-fleet."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import threading
from typing import Any

from .acceptance_gate import AcceptanceGateError
from .config import ensure_default_config, load_config, remove_repo_from_config, update_models_config, upsert_repo_in_config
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
    sync_builtin_contexts,
)
from .token_monitor import collect_task_token_report, dismiss_token_alert, dismiss_token_alerts_batch
from .dashboard import (
    collect_pools_and_profiles,
    format_digest,
    format_profiles_table,
    format_status_table,
    format_statusline,
    run_dashboard,
    view_to_json,
)
from .db import FleetDB, normalize_poller_id
from .git_ops import (
    _estimate_slot_cache_bytes,
    compute_pool_slot_paths,
    init_pool_slot,
    prune_build_caches,
    run_with_build_lock,
)
from .herdr_client import HerdrClient
from .orchestrator import (
    apply_plan,
    archive_task_and_release_space,
    block_qa_design,
    cleanup_subtasks,
    close_followup_agent,
    correct_subtask,
    delete_task_and_resources,
    dispatch_planners,
    dispatch_ready,
    ensure_coordinator,
    extend_task,
    finish_planner,
    pause_task,
    publish_qa_design,
    read_agent_output,
    record_test_review,
    report_subtask,
    resolve_live_target,
    resume_stalled_agent,
    resume_task,
    send_message_to_agent,
    set_task_priority,
    skip_qa_gate,
    snapshot_refs_for_task,
    spawn_followup_agent,
    spawn_merge_push_agent,
    spawn_qa_agent,
    spawn_test_reviewer,
    submit_task,
    submit_test_plan,
    sync_with_herdr,
    wait_for_dependencies,
    watch_loop,
)
from .resources import probe_host_resources
from .poller_registry import (
    build_poller_detail_payload,
    build_pollers_api_payload,
    ensure_builtin_pollers_registered,
    get_poller_contract,
    get_poller_presets,
    init_sync_bug_monitor_pair,
    upsert_poller_from_payload,
)
from .pollers import record_poller_heartbeat, run_poller_once
from .mounted_agents import (
    build_mounted_agent_detail_payload,
    build_mounted_agents_payload,
    build_mounted_repair_task_spec,
    clear_mounted_agent_error,
    heartbeat_mounted_agent,
    normalize_mounted_agent_id,
    register_mounted_agent,
    remove_mounted_agent,
    report_mounted_agent,
    set_mounted_agent_enabled,
)
from .web_server import (
    DASHBOARD_HTML_PATH,
    _start_poller_scheduler,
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
    p_sub.add_argument(
        "--ref-task",
        action="append",
        default=[],
        help="Predecessor task ID whose reports/docs will be snapshotted into this task's own refs/ dir (repeatable)",
    )
    p_sub.add_argument("--plan", type=Path, default=None, help="Optional pre-built DAG plan JSON file")
    p_sub.add_argument("--auto-dispatch", action="store_true", help="Dispatch ready subtasks immediately if --plan is given")
    p_sub.add_argument("--coordinator", action="store_true", help="Route to single persistent fleet-coord instead of spawning an independent parallel Planner")
    p_sub.add_argument("--no-coordinator", action="store_true", help="Record task in DB without launching Planner or Coordinator")
    p_sub.add_argument(
        "--planner-profile",
        default="",
        help="Optional explicit planner profile (e.g. architect, architect-fast); empty auto-selects",
    )
    p_sub.add_argument(
        "--priority",
        default="P2",
        help="Task scheduling priority: P0 (urgent) / P1 (high) / P2 (normal, default) / P3 (low)",
    )
    p_sub.add_argument(
        "--request-id",
        default="",
        help="Optional idempotency key (e.g. external webhook event_id) to prevent duplicate task creation",
    )
    p_sub.add_argument("description", nargs="*", help="Detailed task requirements")

    # planner-done
    p_pdone = sub.add_parser("planner-done", help="Close an ephemeral task Planner tab and launch queued planners")
    p_pdone.add_argument("task_id", help="Task ID (e.g. T001)")

    # snapshot-ref
    p_sref = sub.add_parser(
        "snapshot-ref",
        help="Copy predecessor task deliverables or local files into an existing task's private refs/ dir",
    )
    p_sref.add_argument("task_id", help="Target task ID (e.g. T040)")
    p_sref.add_argument("targets", nargs="+", help="Predecessor task IDs (e.g. T027) or local file paths")

    # delete / archive / pause / resume
    p_del = sub.add_parser("delete", help="Delete a task and close/remove its Herdr tabs, workspace, and worktrees")
    p_del.add_argument("task_id", help="Task ID (e.g. T003)")

    p_arch = sub.add_parser(
        "archive",
        help="Archive a no-code-change task: keep only doc deliverables and free worktrees/branches/local space",
    )
    p_arch.add_argument("task_id", help="Task ID (e.g. T033)")
    p_arch.add_argument("--force", action="store_true", help="Archive even if task is not marked no_code_changes")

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

    p_rsub = sub.add_parser("resume-subtask", help="Resume a stalled or blocked subtask agent (grants full edit permission by default)")
    p_rsub.add_argument("subtask_id", help="Subtask ID (e.g. T013-s2)")
    p_rsub.add_argument("--no-grant-permission", action="store_true", help="Resume without unlocking write_scope or granting full edit permission")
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

    # extend (re-plan and append new subtasks to an existing / completed task)
    p_ext = sub.add_parser("extend", help="Extend an existing or completed task with new requirements (re-plans and dispatches new subtasks)")
    p_ext.add_argument("task_id", help="Task ID (e.g. T017)")
    p_ext.add_argument("--attach", action="append", default=[], help="Attach a local file path (repeatable)")
    p_ext.add_argument("--planner-profile", default="", help="Optional explicit planner profile")
    p_ext.add_argument("requirement", nargs="+", help="New incremental requirements to decompose and dispatch")

    # plan
    p_plan = sub.add_parser("plan", help="Apply or inspect a task's parallel DAG plan")
    plan_sub = p_plan.add_subparsers(dest="plan_action", required=True)
    p_plan_apply = plan_sub.add_parser("apply", help="Apply a plan JSON file (or '-' for stdin) to a task")
    p_plan_apply.add_argument("task_id", help="Task ID (e.g. T001)")
    p_plan_apply.add_argument("plan_file", help="Path to plan JSON file, or '-' for stdin")
    p_plan_apply.add_argument("--append", action="store_true", help="Append new subtasks to an existing/completed task without overwriting done subtasks")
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

    # independent senior QA Agent commands
    p_qad = sub.add_parser(
        "qa-design",
        help="Trigger or relaunch an independent senior QA Agent (pre_impl design or post_design audit)",
    )
    p_qad.add_argument("target_id", help="Task ID or subtask ID")
    p_qad.add_argument("--mode", choices=["pre_impl", "post_design"], default="", help="QA mode (default: auto)")
    p_qad.add_argument("--subtasks", default="", help="Comma-separated subtask IDs to cover (default: auto)")
    p_qad.add_argument("--profile", default="", help="Preferred QA profile name")

    p_qap = sub.add_parser(
        "qa-publish",
        help="Publish independent QA test cases or post_design verdict, close QA agent, and dispatch",
    )
    p_qap.add_argument("target_id", help="Task ID or subtask ID")
    p_qap.add_argument(
        "--file",
        type=Path,
        default=None,
        help="JSON file: a list, {\"test_cases\": [...]}, or {\"subtasks\": {\"T043-s1\": [...]}}",
    )
    p_qap.add_argument(
        "--json",
        dest="json_str",
        default=None,
        help="Inline JSON payload (same structures as --file)",
    )
    p_qap.add_argument("--verdict", choices=["approved", "needs_revision"], default="approved")
    p_qap.add_argument("--summary", default="", help="QA summary / verdict rationale")
    p_qap.add_argument("--keep-agent", action="store_true", help="Do not close the QA agent after publishing")
    p_qap.add_argument("--no-dispatch", action="store_true", help="Do not auto-dispatch unblocked subtasks")

    p_qab = sub.add_parser(
        "qa-block",
        help="Report QA blocked/failed for missing context or environment",
    )
    p_qab.add_argument("target_id", help="Task ID or subtask ID")
    p_qab.add_argument("--summary", required=True, help="Blocker summary (missing context / environment)")
    p_qab.add_argument("--status", choices=["blocked", "failed"], default="blocked")

    p_qas = sub.add_parser("qa-skip", help="Manually skip the QA gate and unblock dispatch")
    p_qas.add_argument("target_id", help="Task ID or subtask ID")
    p_qas.add_argument("--reason", default="", help="Reason for skipping the QA gate")
    p_qas.add_argument("--no-dispatch", action="store_true", help="Do not auto-dispatch unblocked subtasks")

    # context hub
    p_ctx = sub.add_parser("context", help="Manage Global & Module architectural contexts injected into Planners and Workers")
    ctx_sub = p_ctx.add_subparsers(dest="ctx_action", required=True)
    p_ctx_ls = ctx_sub.add_parser("list", help="List all configured context documents")
    p_ctx_ls.add_argument("--layer", choices=["global", "module"], default=None, help="Filter by layer")
    p_ctx_ls.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_sync = ctx_sub.add_parser("sync", help="Idempotently sync builtin context templates into the context hub")
    p_ctx_sync.add_argument(
        "--id",
        action="append",
        default=[],
        help="Builtin context ID to sync (repeatable; default: all builtin global contexts)",
    )
    p_ctx_sync.add_argument("--dry-run", action="store_true", help="Preview changes without writing files")
    p_ctx_sync.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_show = ctx_sub.add_parser("show", help="Show a context document in full")
    p_ctx_show.add_argument("id", help="Context ID")
    p_ctx_show.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_set = ctx_sub.add_parser("set", help="Create or update a context document")
    p_ctx_set.add_argument("id", help="Context slug ID (e.g. backend-runtime)")
    p_ctx_set.add_argument("--title", default="", help="Display title")
    p_ctx_set.add_argument("--layer", choices=["global", "module"], default="module", help="Context layer")
    p_ctx_set.add_argument("--summary", default="", help="One-line summary shown in Planner module index")
    p_ctx_set.add_argument("--repos", default="", help="Comma-separated repo names")
    p_ctx_set.add_argument("--paths", default="", help="Comma-separated path patterns")
    p_ctx_set.add_argument("--keywords", default="", help="Comma-separated trigger keywords")
    p_ctx_set.add_argument(
        "--inject-to",
        default=None,
        help=(
            "Injection target: all | both | planner | worker | qa, or comma-separated combination "
            "(e.g. planner,qa). Defaults to 'all' for new docs and preserves existing value on update."
        ),
    )
    p_ctx_set.add_argument("--priority", type=int, default=50, help="Sort priority (lower appears first)")
    p_ctx_set.add_argument("--disabled", action="store_true", help="Save as disabled")
    p_ctx_set.add_argument("--file", type=Path, default=None, help="Read Markdown content from file")
    p_ctx_set.add_argument("--content", default=None, help="Inline Markdown content")

    p_ctx_del = ctx_sub.add_parser("delete", help="Delete a context document")
    p_ctx_del.add_argument("id", help="Context ID")

    p_ctx_prev = ctx_sub.add_parser("preview", help="Simulate which contexts are injected for a Planner, Worker, QA, or Reviewer Agent")
    p_ctx_prev.add_argument("--role", choices=["planner", "worker", "qa", "reviewer"], default="planner")
    p_ctx_prev.add_argument("--repo", default="CROSS", help="Repo name (or CROSS for planner)")
    p_ctx_prev.add_argument("--title", default="", help="Sample task/subtask title")
    p_ctx_prev.add_argument("--description", default="", help="Sample requirement/prompt text")
    p_ctx_prev.add_argument("--modules", default="", help="Comma-separated explicit module IDs")
    p_ctx_prev.add_argument("--write-scope", default="", help="Comma-separated write_scope paths (for worker)")
    p_ctx_prev.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_aud = ctx_sub.add_parser("audit", help="Run static hygiene, budget, scope-leak, and duplicate-rule audit")
    p_ctx_aud.add_argument("--json", action="store_true", help="Output structured JSON")

    p_ctx_opt = ctx_sub.add_parser("optimize", help="Preview/apply deterministic context cleanup or spawn an AI optimization task")
    p_ctx_opt.add_argument("--apply", action="store_true", help="Write optimized context files (auto-backs up first)")
    p_ctx_opt.add_argument("--ai", action="store_true", help="Submit a Fleet AI optimization task targeting current token alerts")
    p_ctx_opt.add_argument("--task", default="", help="Optional task ID to focus on when using --ai")
    p_ctx_opt.add_argument("--json", action="store_true", help="Output structured JSON")

    # tokens monitor & alerts
    p_tok = sub.add_parser("tokens", help="Inspect per-task token usage and context-overhead alerts")
    p_tok.add_argument("task_id", nargs="?", default="", help="Optional task ID for per-agent breakdown")
    p_tok.add_argument("--refresh", action="store_true", help="Force refresh token log cache")
    p_tok.add_argument("--dismiss", default="", help="Dismiss token overhead alert for a task ID")
    p_tok.add_argument("--dismiss-all", action="store_true", help="Dismiss all current token overhead alerts")
    p_tok.add_argument("--json", action="store_true", help="Output structured JSON")

    # models (inspect / update auth_pools, profiles, fleet roles, and usage counters)
    p_models = sub.add_parser("models", help="Inspect or update model pools, profiles, routing roles, and balance counters")
    models_sub = p_models.add_subparsers(dest="models_action", required=True)
    p_m_show = models_sub.add_parser("show", help="Show current role bindings, auth pools, and model profiles")
    p_m_show.add_argument("--json", action="store_true", help="Output structured JSON")

    p_m_role = models_sub.add_parser("set-role", help="Update default [fleet] role profile bindings")
    p_m_role.add_argument("--coordinator", default="", help="coordinator_profile")
    p_m_role.add_argument("--planner", default="", help="planner_profile")
    p_m_role.add_argument("--simple-planner", default="", help="simple_planner_profile")
    p_m_role.add_argument("--reviewer", default="", help="reviewer_profile")

    p_m_pool = models_sub.add_parser("set-pool", help="Update an [auth_pools.<name>] entry")
    p_m_pool.add_argument("name", help="Auth pool name (e.g. openai-api)")
    p_m_pool.add_argument("--max-concurrent", type=int, default=None, help="Max concurrent slots (0 to disable)")
    p_m_pool.add_argument("--cooldown-sec", type=int, default=None, help="Cooldown seconds on 429/quota errors")
    p_m_pool.add_argument("--priority", type=int, default=None, help="Pool priority")
    p_m_pool.add_argument("--label", default=None, help="Display label")

    p_m_prof = models_sub.add_parser("set-profile", help="Update a [profiles.<name>] entry")
    p_m_prof.add_argument("name", help="Profile name (e.g. architect, think-pro-api)")
    p_m_prof.add_argument("--tier", default=None, help="Tier: hard-think | think | exec")
    p_m_prof.add_argument("--auth-pool", default=None, help="Auth pool name")
    p_m_prof.add_argument("--max-concurrent", type=int, default=None, help="Profile concurrency cap")
    p_m_prof.add_argument("--weight", type=int, default=None, help="Balancing weight (>= 1)")
    p_m_prof.add_argument("--balance-with", default=None, help="Comma-separated peer profiles")
    p_m_prof.add_argument("--balance-strategy", default=None, help="least_loaded | round_robin | account_first")
    p_m_prof.add_argument("--fallback-profiles", default=None, help="Comma-separated fallback profiles")
    p_m_prof.add_argument("--spillover-from", default=None, help="Comma-separated spillover source profiles")
    p_m_prof.add_argument("--description", default=None, help="Profile description for Planner")
    p_m_prof.add_argument(
        "--thinking-level",
        default=None,
        help="New-session thinking level for this profile ('' restores inherit)",
    )

    p_m_reset = models_sub.add_parser("reset-usage", help="Reset historical profile dispatch counts for fresh balancing")
    p_m_reset.add_argument("--profile", default="", help="Specific profile (omit for all)")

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
    p_lock = sub.add_parser("build-lock", help="Run a heavy build/test command under a per-slot/repo mutex and global build semaphore")
    p_lock.add_argument("repo", help="Repository lock key (e.g. core-app or backend-svc)")
    p_lock.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to run (prefix with --)")

    # pool (worktree slot pool management)
    p_pool = sub.add_parser("pool", help="Inspect, initialize, or prune persistent worktree pool slots")
    pool_sub = p_pool.add_subparsers(dest="pool_action", required=True)
    p_pool_status = pool_sub.add_parser("status", help="Show worktree pool slots, states, and estimated cache sizes")
    p_pool_status.add_argument("--repo", default="", help="Filter by repository name")
    p_pool_status.add_argument("--json", action="store_true", help="Output structured JSON")

    p_pool_init = pool_sub.add_parser("init", help="Initialize missing persistent worktree pool slots on disk")
    p_pool_init.add_argument("--repo", default="", help="Initialize slots only for a specific repository")
    p_pool_init.add_argument("--json", action="store_true", help="Output structured JSON")

    p_pool_prune = pool_sub.add_parser("prune", help="Prune build caches inside idle (or --all non-leased) pool slots without removing slot directories")
    p_pool_prune.add_argument("--repo", default="", help="Prune slots only for a specific repository")
    p_pool_prune.add_argument("--all", action="store_true", help="Include non-leased slots (paused_pinned/broken) in addition to idle")
    p_pool_prune.add_argument("--json", action="store_true", help="Output structured JSON")

    # poller (local polling Agent management)
    p_poller = sub.add_parser(
        "poller",
        help="Manage local polling Agents (sync-bug monitors, Bug List watchers, custom command pollers & external observers)",
    )
    poller_sub = p_poller.add_subparsers(dest="poller_action", required=True)

    p_poller_list = poller_sub.add_parser("list", help="List configured polling Agents and runtime counters")
    p_poller_list.add_argument("--json", action="store_true", help="Output structured JSON")

    p_poller_add = poller_sub.add_parser("add", help="Create or update a polling Agent")
    p_poller_add.add_argument("id", help="Poller ID slug (e.g. service-health-poller)")
    p_poller_add.add_argument("--name", default="", help="Display name")
    p_poller_add.add_argument(
        "--kind",
        required=True,
        help="Poller kind (game_server_sync_monitor|feishu_buglist_watcher|external_observer|custom_cmd)",
    )
    p_poller_add.add_argument("--description", default="", help="Free-form description")
    p_poller_add.add_argument("--interval", type=int, default=60, help="Polling interval seconds (>=10, default 60)")
    p_poller_add.add_argument("--disabled", action="store_true", help="Create in paused/disabled state")
    p_poller_add.add_argument("--config", dest="poller_config", default="{}", help="JSON object or path to a JSON file")

    p_poller_delete = poller_sub.add_parser("delete", help="Delete a polling Agent and its runs/findings")
    p_poller_delete.add_argument("id", help="Poller ID")

    p_poller_start = poller_sub.add_parser("start", help="Enable a polling Agent")
    p_poller_start.add_argument("id", help="Poller ID")

    p_poller_stop = poller_sub.add_parser("stop", help="Disable (pause) a polling Agent")
    p_poller_stop.add_argument("id", help="Poller ID")

    p_poller_run = poller_sub.add_parser("run", help="Run one polling tick immediately")
    p_poller_run.add_argument("id", help="Poller ID")
    p_poller_run.add_argument("--dry-run", action="store_true", help="Preview findings without persisting cursor/findings/status")

    p_poller_findings = poller_sub.add_parser("findings", help="List discovered findings (optionally for one poller)")
    p_poller_findings.add_argument("poller_id", nargs="?", default=None, help="Optional poller ID")
    p_poller_findings.add_argument("--json", action="store_true", help="Output structured JSON")
    p_poller_findings.add_argument("--limit", type=int, default=50, help="Max rows (default 50)")

    p_poller_runs = poller_sub.add_parser("runs", help="Show recent run history for a poller")
    p_poller_runs.add_argument("id", help="Poller ID")
    p_poller_runs.add_argument("--limit", type=int, default=30, help="Max rows (default 30)")

    p_poller_detail = poller_sub.add_parser("detail", help="Show one poller with recent runs and findings")
    p_poller_detail.add_argument("id", help="Poller ID")
    p_poller_detail.add_argument("--runs-limit", type=int, default=30, help="Max recent runs (default 30)")
    p_poller_detail.add_argument("--findings-limit", type=int, default=50, help="Max recent findings (default 50)")
    p_poller_detail.add_argument("--json", action="store_true", help="Output structured JSON")

    p_poller_hb = poller_sub.add_parser("heartbeat", help="Ingest a heartbeat from an external polling process")
    p_poller_hb.add_argument("id", help="Poller ID")
    p_poller_hb.add_argument("--status", default="ok", help="ok|error|auth_required (default ok)")
    p_poller_hb.add_argument("--summary", default="", help="Human-readable status summary")
    p_poller_hb.add_argument("--error", default="", help="Error detail for error/auth_required statuses")
    p_poller_hb.add_argument("--scanned", type=int, default=0, help="Items scanned in this tick")
    p_poller_hb.add_argument("--matched", type=int, default=0, help="Items matched in this tick")
    p_poller_hb.add_argument("--duration-ms", type=int, default=0, help="Tick duration in milliseconds")

    p_poller_init = poller_sub.add_parser(
        "init-sync-bug-monitor",
        help="One-shot setup of the paired game-server sync monitor + Feishu Bug List watcher",
    )
    p_poller_init.add_argument("--env", default="test", help="hmh environment (default test)")
    p_poller_init.add_argument("--base-token", default="", help="Feishu Bug List base token")
    p_poller_init.add_argument("--table-id", default="", help="Feishu Bug List table ID")
    p_poller_init.add_argument("--view-id", default="", help="Feishu Bug List view ID")
    p_poller_init.add_argument("--owner", default="", help="Owner open_id used by the Bug List watcher")
    p_poller_init.add_argument("--mode", choices=["native", "cooperate"], default="native", help="Bug List watcher mode (default native)")
    p_poller_init.add_argument("--interval", type=int, default=60, help="Polling interval seconds (default 60)")

    # mounted (generic mounted / standing non-task Agent management)
    p_mounted = sub.add_parser("mounted", help="Manage generic mounted / standing (non-task) Agents")
    mounted_sub = p_mounted.add_subparsers(dest="mounted_action", required=True)

    p_m_list = mounted_sub.add_parser("list", help="List mounted / standing Agents and aggregate counters")
    p_m_list.add_argument("--json", action="store_true", help="Output structured JSON")

    p_m_detail = mounted_sub.add_parser("detail", help="Show one mounted Agent with recent items and runs")
    p_m_detail.add_argument("agent_id", help="Mounted agent ID")
    p_m_detail.add_argument("--items-limit", type=int, default=50, help="Max recent items (default 50)")
    p_m_detail.add_argument("--runs-limit", type=int, default=30, help="Max builtin-poller runs (default 30)")
    p_m_detail.add_argument("--json", action="store_true", help="Output structured JSON")

    p_m_reg = mounted_sub.add_parser("register", help="Register or idempotently update a mounted Agent")
    p_m_reg.add_argument("agent_id", help="Mounted agent ID slug")
    p_m_reg.add_argument("--name", default="", help="Display name")
    p_m_reg.add_argument("--kind", required=True, help="Agent kind slug (e.g. im_bot, watcher)")
    p_m_reg.add_argument("--category", default="", help="Grouping category")
    p_m_reg.add_argument("--description", default="", help="Free-form description")
    p_m_reg.add_argument("--ttl", type=int, default=None, help="Heartbeat TTL seconds (default 180)")
    p_m_reg.add_argument("--status", default="online", help="Initial status (default online)")
    p_m_reg.add_argument("--capabilities", default="", help="Comma-separated capability list")
    p_m_reg.add_argument("--display", default="", help="JSON object merged into display")
    p_m_reg.add_argument("--disabled", action="store_true", help="Register in paused/disabled state")

    p_m_hb = mounted_sub.add_parser("heartbeat", help="Send a heartbeat (optionally auto-registering)")
    p_m_hb.add_argument("agent_id", help="Mounted agent ID")
    p_m_hb.add_argument("--status", default=None, help="online|active|idle|polling|degraded|auth_required|error|offline|paused")
    p_m_hb.add_argument("--summary", default=None, help="Human-readable summary_text")
    p_m_hb.add_argument("--metrics", default="", help="JSON array of display metrics")
    p_m_hb.add_argument("--ttl", type=int, default=None, help="Heartbeat TTL seconds")
    p_m_hb.add_argument("--auto-register", action="store_true", help="Auto-register when the agent does not exist")
    p_m_hb.add_argument("--name", default=None, help="Agent name when auto-registering")
    p_m_hb.add_argument("--kind", default=None, help="Agent kind when auto-registering")

    p_m_rep = mounted_sub.add_parser("report", help="Report display metrics/badges/items and refresh heartbeat")
    p_m_rep.add_argument("agent_id", help="Mounted agent ID")
    p_m_rep.add_argument("--status", default=None, help="Optional status update")
    p_m_rep.add_argument("--summary", default=None, help="Human-readable summary_text")
    p_m_rep.add_argument("--metrics", default="", help="JSON array of display metrics")
    p_m_rep.add_argument("--badges", default="", help="JSON array of display badges")
    p_m_rep.add_argument("--items", default="", help="JSON array of recent_items")
    p_m_rep.add_argument("--display", default="", help="JSON object merged into display")
    p_m_rep.add_argument("--replace-items", action="store_true", help="Replace (not merge) recent_items")

    p_m_rm = mounted_sub.add_parser("remove", help="Remove a mounted Agent and its recent items")
    p_m_rm.add_argument("agent_id", help="Mounted agent ID")

    p_m_rep_fix = mounted_sub.add_parser("repair", help="Handle or repair an anomalous mounted Agent")
    p_m_rep_fix.add_argument("agent_id", help="Mounted agent ID")
    p_m_rep_fix.add_argument(
        "--action",
        choices=("ai_task", "retry", "clear_error", "pause", "enable"),
        default="ai_task",
        help="Repair action (default: ai_task)",
    )
    p_m_rep_fix.add_argument("--note", default="", help="Optional diagnostic note or desired fix")
    p_m_rep_fix.add_argument("--repo", default="", help="Optional target repo for ai_task")
    p_m_rep_fix.add_argument("--priority", default="P1", help="Priority for ai_task (P0..P3, default P1)")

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


def _load_json_dict_arg(raw: str) -> dict[str, Any]:
    text = str(raw or "").strip()
    if not text:
        return {}
    p = Path(text)
    data = json.loads(p.read_text(encoding="utf-8")) if p.exists() and p.is_file() else json.loads(text)
    if not isinstance(data, dict):
        raise SystemExit("JSON payload must be an object")
    return data


def _handle_poller_command(cfg, db: FleetDB, args: argparse.Namespace) -> int:
    ensure_builtin_pollers_registered()
    action = args.poller_action

    if action == "init-sync-bug-monitor":
        saved = init_sync_bug_monitor_pair(
            db,
            env=args.env,
            base_token=args.base_token,
            table_id=args.table_id,
            view_id=args.view_id,
            owner=args.owner,
            mode=args.mode,
            interval=args.interval,
        )
        pollers = [get_poller_contract(db, p["id"]) for p in saved]
        print(json.dumps({"ok": True, "pollers": pollers}, ensure_ascii=False, indent=2))
        return 0

    if action == "add":
        poller = upsert_poller_from_payload(
            db,
            {
                "id": args.id,
                "name": args.name,
                "kind": args.kind,
                "description": args.description,
                "interval_sec": args.interval,
                "enabled": not args.disabled,
                "config": _load_json_dict_arg(args.poller_config),
            },
        )
        print(json.dumps({"ok": True, "poller": poller}, ensure_ascii=False, indent=2))
        return 0

    if action == "list":
        pollers, summary = build_pollers_api_payload(db)
        if args.json:
            print(
                json.dumps(
                    {
                        "ok": True,
                        "pollers": pollers,
                        "summary": summary,
                        "presets": get_poller_presets(),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(
                f"Polling Agents ({summary['enabled']} active / {summary['total']} total, "
                f"findings={summary['total_findings']}, bugs={summary['bugs_created']}, fixed={summary['fixed']})"
            )
            if not pollers:
                print("  (none configured; run: herdr-fleet poller add <id> --kind custom_cmd ...)")
            else:
                print(f"  {'ID':<30} {'KIND':<26} {'STATUS':<13} {'INTERVAL':>8} {'RUNS':>5} {'FINDINGS':>8}  NAME")
                for p in pollers:
                    print(
                        f"  {p['id']:<30} {p['kind']:<26} {p['status']:<13} "
                        f"{p['interval_sec']:>7}s {p['run_count']:>5} {p['counts']['total_findings']:>8}  {p['name']}"
                    )
        return 0

    if action == "detail":
        payload = build_poller_detail_payload(
            db,
            args.id,
            runs_limit=max(1, int(args.runs_limit)),
            findings_limit=max(1, int(args.findings_limit)),
        )
        if payload is None:
            raise SystemExit(f"Poller not found: {normalize_poller_id(args.id)}")
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
        poller = payload["poller"]
        counts = poller["counts"]
        print(f"Poller: {poller['id']}")
        print(f"  name:         {poller['name']}")
        print(f"  kind:         {poller['kind']}")
        print(f"  status:       {poller['status']}")
        print(f"  enabled:      {'yes' if poller['enabled'] else 'no'}")
        print(f"  interval:     {poller['interval_sec']}s")
        print(f"  last_run:     {poller['last_run_at'] or '-'}")
        print(f"  last_summary: {poller['last_summary'] or '-'}")
        print(f"  last_error:   {poller['last_error'] or '-'}")
        print(f"  config:       {json.dumps(poller['config'], ensure_ascii=False, sort_keys=True)}")
        print(
            f"  counts:       total_findings={counts['total_findings']} "
            f"bugs_created={counts['bug_created']} fixing={counts['fixing']} fixed={counts['fixed']}"
        )
        runs = payload["runs"]
        print(f"  runs ({len(runs)}):")
        if not runs:
            print("    (none)")
        for run in runs:
            print(
                f"    #{run['id']} {run['started_at']} status={run['status']} "
                f"duration_ms={run['duration_ms']} scanned={run['items_scanned']} "
                f"matched={run['items_matched']} summary={run['summary']} error={run['error']}"
            )
        findings = payload["findings"]
        print(f"  findings ({len(findings)}):")
        if not findings:
            print("    (none)")
        for finding in findings:
            print(
                f"    #{finding['id']} state={finding['state']} last_seen={finding['last_seen_at']} "
                f"occurrences={finding['occurrence_count']} error_code={finding['error_code']} "
                f"title={finding['title']}"
            )
        return 0

    if action == "delete":
        pid = normalize_poller_id(args.id)
        if not db.delete_poller(pid):
            raise SystemExit(f"Poller not found: {pid}")
        print(json.dumps({"ok": True, "deleted": pid}, ensure_ascii=False, indent=2))
        return 0

    if action in ("start", "stop"):
        pid = normalize_poller_id(args.id)
        updated = db.set_poller_enabled(pid, action == "start")
        if updated is None:
            raise SystemExit(f"Poller not found: {pid}")
        print(
            json.dumps(
                {"ok": True, "poller": get_poller_contract(db, pid)},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if action == "run":
        pid = normalize_poller_id(args.id)
        if db.get_poller(pid) is None:
            raise SystemExit(f"Poller not found: {pid}")
        result = run_poller_once(cfg, db, pid, dry_run=args.dry_run, force=True)
        print(
            json.dumps(
                {"ok": True, "result": result, "poller": get_poller_contract(db, pid)},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if action == "findings":
        pid = normalize_poller_id(args.poller_id) if args.poller_id else None
        rows = db.list_poller_findings(pid, limit=max(1, int(args.limit)))
        if args.json:
            print(json.dumps(rows, ensure_ascii=False, indent=2))
        else:
            if not rows:
                print("(no findings)")
            else:
                print(f"  {'STATE':<12} {'SEEN':<21} {'OCC':>4} {'ERROR_CODE':<16} {'BUG':<18}  TITLE")
                for f in rows:
                    print(
                        f"  {f['state']:<12} {str(f.get('last_seen_at') or '')[:19]:<21} "
                        f"{int(f.get('occurrence_count') or 1):>4} {str(f.get('error_code') or '-'):<16} "
                        f"{str(f.get('bug_record_id') or '-'):<18}  {f.get('title') or ''}"
                    )
        return 0

    if action == "runs":
        pid = normalize_poller_id(args.id)
        if db.get_poller(pid) is None:
            raise SystemExit(f"Poller not found: {pid}")
        rows = db.list_poller_runs(pid, limit=max(1, int(args.limit)))
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return 0

    if action == "heartbeat":
        pid = normalize_poller_id(args.id)
        if db.get_poller(pid) is None:
            raise SystemExit(f"Poller not found: {pid}")
        record_poller_heartbeat(
            db,
            pid,
            status=args.status,
            summary=args.summary,
            error=args.error,
            duration_ms=args.duration_ms,
            items_scanned=args.scanned,
            items_matched=args.matched,
        )
        print(
            json.dumps(
                {"ok": True, "poller": get_poller_contract(db, pid)},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    raise SystemExit(f"Unknown poller action: {action}")


def _qa_target_is_post_design(db: FleetDB, target_id: str) -> bool:
    """Return True if the QA publish target is in post_design verification mode."""
    clean = str(target_id or "").strip()
    if not clean:
        return False
    task = db.get_task(clean)
    if task is not None:
        subs = [s for s in db.list_subtasks(task["id"]) if s.get("subtask_kind", "task") == "task"]
        return any(
            s.get("qa_mode") == "post_design" or s.get("status") == "verifying" for s in subs
        )
    sub = db.get_subtask(clean)
    if sub is not None:
        return sub.get("qa_mode") == "post_design" or sub.get("status") == "verifying"
    return False


def _parse_qa_publish_payload(
    payload: Any,
) -> tuple[list[Any] | None, dict[str, list[Any]] | None]:
    """Split a qa-publish JSON payload into (test_cases, subtask_test_cases) by top-level structure."""
    if isinstance(payload, dict) and isinstance(payload.get("subtasks"), dict):
        mapping: dict[str, list[Any]] = {}
        for raw_sid, raw_cases in payload["subtasks"].items():
            sid = str(raw_sid).strip()
            if not sid:
                continue
            if isinstance(raw_cases, list):
                mapping[sid] = raw_cases
            elif raw_cases is None:
                mapping[sid] = []
            else:
                mapping[sid] = [raw_cases]
        return None, mapping
    if isinstance(payload, dict) and "test_cases" in payload:
        raw_tc = payload.get("test_cases")
        if raw_tc is None:
            return [], None
        return (list(raw_tc) if isinstance(raw_tc, list) else [raw_tc]), None
    if isinstance(payload, list):
        return list(payload), None
    raise ValueError(
        "Unsupported QA design JSON: expected a list, {'test_cases': [...]}, or {'subtasks': {...}}"
    )


def _report_cli_error(exc: ValueError) -> int:
    print(f"Error: {exc}", file=sys.stderr)
    return 2


def _handle_mounted_command(cfg, db: FleetDB, args: argparse.Namespace, *, herdr: HerdrClient | None = None) -> int:
    action = args.mounted_action

    if action == "list":
        agents, summary = build_mounted_agents_payload(db)
        if args.json:
            print(json.dumps({"ok": True, "agents": agents, "summary": summary}, ensure_ascii=False, indent=2))
        else:
            print(
                f"Mounted Agents ({summary['active']} active / {summary['total']} total, "
                f"external={summary['external']}, builtin={summary['builtin']})"
            )
            if not agents:
                print("  (none configured)")
            else:
                print(f"  {'ID':<30} {'KIND':<20} {'STATUS':<12} {'ACTIVE':<6}  NAME")
                for a in agents:
                    print(
                        f"  {a['agent_id']:<30} {a['kind']:<20} {a['status']:<12} "
                        f"{'yes' if a['is_active'] else 'no':<6}  {a['name']}"
                    )
        return 0

    if action == "detail":
        payload = build_mounted_agent_detail_payload(
            db,
            args.agent_id,
            items_limit=args.items_limit,
            runs_limit=args.runs_limit,
        )
        if payload is None:
            raise SystemExit(f"Mounted agent not found: {args.agent_id}")
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if action == "register":
        payload: dict[str, Any] = {
            "agent_id": args.agent_id,
            "name": args.name,
            "kind": args.kind,
            "category": args.category,
            "description": args.description,
            "status": args.status,
            "enabled": not args.disabled,
        }
        if args.ttl is not None:
            payload["heartbeat_ttl_sec"] = args.ttl
        if args.capabilities:
            payload["capabilities"] = [x.strip() for x in args.capabilities.split(",") if x.strip()]
        if args.display:
            payload["display"] = _load_json_dict_arg(args.display)
        agent = register_mounted_agent(db, payload)
        print(json.dumps({"ok": True, "agent": agent}, ensure_ascii=False, indent=2))
        return 0

    if action == "heartbeat":
        payload: dict[str, Any] = {"agent_id": args.agent_id}
        if args.status is not None:
            payload["status"] = args.status
        if args.summary is not None:
            payload["summary"] = args.summary
        if args.ttl is not None:
            payload["heartbeat_ttl_sec"] = args.ttl
        if args.auto_register:
            payload["auto_register"] = True
        if args.name is not None:
            payload["name"] = args.name
        if args.kind is not None:
            payload["kind"] = args.kind
        if args.metrics:
            payload["metrics"] = _load_json_list_arg(args.metrics)
        agent = heartbeat_mounted_agent(db, payload)
        print(json.dumps({"ok": True, "agent": agent}, ensure_ascii=False, indent=2))
        return 0

    if action == "report":
        payload: dict[str, Any] = {"agent_id": args.agent_id}
        if args.status is not None:
            payload["status"] = args.status
        if args.summary is not None:
            payload["summary"] = args.summary
        if args.metrics:
            payload["metrics"] = _load_json_list_arg(args.metrics)
        if args.badges:
            payload["badges"] = _load_json_list_arg(args.badges)
        if args.items:
            payload["items"] = _load_json_list_arg(args.items)
        if args.display:
            payload["display"] = _load_json_dict_arg(args.display)
        payload["replace_items"] = args.replace_items
        agent = report_mounted_agent(db, payload)
        print(json.dumps({"ok": True, "agent": agent}, ensure_ascii=False, indent=2))
        return 0

    if action == "remove":
        aid = normalize_mounted_agent_id(args.agent_id)
        deleted = remove_mounted_agent(db, aid)
        if not deleted:
            raise SystemExit(f"Mounted agent not found: {aid}")
        print(json.dumps({"ok": True, "deleted": aid}, ensure_ascii=False, indent=2))
        return 0

    if action == "repair":
        aid = normalize_mounted_agent_id(args.agent_id)
        repair_action = str(args.action or "ai_task").strip().lower()
        note = str(args.note or "").strip()
        if repair_action == "clear_error":
            updated = clear_mounted_agent_error(db, aid, summary=note)
            print(json.dumps({"ok": True, "action": "clear_error", "agent_id": aid, "agent": updated}, ensure_ascii=False, indent=2))
            return 0
        if repair_action in ("pause", "enable"):
            updated = set_mounted_agent_enabled(db, aid, enabled=(repair_action == "enable"))
            print(json.dumps({"ok": True, "action": repair_action, "agent_id": aid, "agent": updated}, ensure_ascii=False, indent=2))
            return 0
        if repair_action == "retry":
            if db.get_poller(aid) is None:
                if db.get_mounted_agent(aid) is None:
                    raise SystemExit(f"Mounted agent not found: {aid}")
                raise SystemExit("External mounted agent cannot be retried directly; use --action ai_task or clear_error")
            run_res = run_poller_once(cfg, db, aid, dry_run=False, force=True, herdr=herdr)
            print(json.dumps({"ok": True, "action": "retry", "agent_id": aid, "run": run_res}, ensure_ascii=False, indent=2))
            return 0
        spec = build_mounted_repair_task_spec(
            db,
            aid,
            note=note,
            repo=str(args.repo or "").strip(),
            priority=args.priority,
            available_repos=list(cfg.repos.keys()),
        )
        client = herdr or HerdrClient()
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
        print(
            json.dumps(
                {"ok": True, "action": "ai_task", "agent_id": aid, "task_id": tid, "task": task_obj},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    raise SystemExit(f"Unknown mounted action: {action}")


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

    if args.command == "models":
        if args.models_action == "show":
            with FleetDB(cfg.db_path) as db:
                auth_pools_out, profiles_out = collect_pools_and_profiles(cfg, db)
            roles = {
                "coordinator_profile": cfg.coordinator_profile,
                "planner_profile": cfg.planner_profile,
                "simple_planner_profile": cfg.simple_planner_profile,
                "reviewer_profile": cfg.reviewer_profile,
            }
            if args.json:
                print(
                    json.dumps(
                        {"fleet_roles": roles, "auth_pools": auth_pools_out, "profiles": profiles_out},
                        ensure_ascii=False,
                        indent=2,
                    )
                )
            else:
                print("Fleet Roles:")
                for rk, rv in roles.items():
                    print(f"  {rk:<24} = {rv}")
                print()
                print(format_profiles_table(cfg, auth_pools_out, profiles_out))
            return 0
        if args.models_action == "set-role":
            roles_upd = {
                k: v
                for k, v in {
                    "coordinator_profile": args.coordinator,
                    "planner_profile": args.planner,
                    "simple_planner_profile": args.simple_planner,
                    "reviewer_profile": args.reviewer,
                }.items()
                if v
            }
            res = update_models_config(cfg, fleet_roles=roles_upd)
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.models_action == "set-pool":
            pool_upd: dict[str, Any] = {}
            if args.max_concurrent is not None:
                pool_upd["max_concurrent"] = args.max_concurrent
            if args.cooldown_sec is not None:
                pool_upd["cooldown_sec"] = args.cooldown_sec
            if args.priority is not None:
                pool_upd["priority"] = args.priority
            if args.label is not None:
                pool_upd["label"] = args.label
            res = update_models_config(cfg, auth_pools={args.name: pool_upd})
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.models_action == "set-profile":
            prof_upd: dict[str, Any] = {}
            if args.tier is not None:
                prof_upd["tier"] = args.tier
            if args.auth_pool is not None:
                prof_upd["auth_pool"] = args.auth_pool
            if args.max_concurrent is not None:
                prof_upd["max_concurrent"] = args.max_concurrent
            if args.weight is not None:
                prof_upd["weight"] = args.weight
            if args.balance_with is not None:
                prof_upd["balance_with"] = args.balance_with
            if args.balance_strategy is not None:
                prof_upd["balance_strategy"] = args.balance_strategy
            if args.fallback_profiles is not None:
                prof_upd["fallback_profiles"] = args.fallback_profiles
            if args.spillover_from is not None:
                prof_upd["spillover_from"] = args.spillover_from
            if args.description is not None:
                prof_upd["description"] = args.description
            if args.thinking_level is not None:
                prof_upd["thinking_level"] = args.thinking_level
            res = update_models_config(cfg, profiles={args.name: prof_upd})
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.models_action == "reset-usage":
            prof_target = args.profile.strip() or None
            with FleetDB(cfg.db_path) as db:
                cleared = db.reset_profile_usage(prof_target)
            print(json.dumps({"ok": True, "profile": prof_target or "ALL", "cleared": cleared}, ensure_ascii=False, indent=2))
            return 0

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
        repo_cfg = cfg.repos.get(args.repo)
        return run_with_build_lock(
            cfg.locks_dir,
            args.repo,
            cmd,
            repo_env=repo_cfg.env if repo_cfg else None,
            max_concurrent_builds=cfg.max_concurrent_builds,
            pool_root=cfg.pool_root,
        )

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
            _, poller_summary = build_pollers_api_payload(db)
            _, mounted_summary = build_mounted_agents_payload(db)
            mounted_arg = mounted_summary or None
            token_rep = collect_task_token_report(cfg, tasks=view.tasks)
            if args.json:
                data = json.loads(
                    view_to_json(view, poller_summary=poller_summary, mounted_summary=mounted_arg)
                )
                data["token_summary"] = token_rep["summary"]
                data["token_alerts"] = token_rep["alerts"]
                for t in data.get("tasks") or []:
                    tu = (token_rep.get("by_task") or {}).get(t["id"])
                    if tu:
                        t["token_usage"] = {k: v for k, v in tu.items() if k != "agents"}
                print(json.dumps(data, ensure_ascii=False, indent=2))
            else:
                out = format_status_table(view, poller_summary=poller_summary, mounted_summary=mounted_arg)
                t_alerts = token_rep.get("alerts") or []
                if t_alerts:
                    lines = ["", f"Token / 上下文占比告警 ({len(t_alerts)}):"]
                    for a in t_alerts[:8]:
                        lines.append(f"  [{a['severity'].upper()}] {a['task_id']}: {a['reason']}")
                    out += "\n" + "\n".join(lines)
                print(out)
            return 0

        if args.command == "tokens":
            if args.dismiss_all:
                rep = collect_task_token_report(cfg, tasks=db.list_tasks())
                tids = [a["task_id"] for a in (rep.get("alerts") or [])]
                dis = dismiss_token_alerts_batch(cfg.state_dir, tids)
                print(json.dumps({"dismissed_count": len(tids), "all_dismissed": dis}, ensure_ascii=False, indent=2))
                return 0
            if args.dismiss:
                dis = dismiss_token_alert(cfg.state_dir, args.dismiss)
                print(json.dumps({"dismissed_task": args.dismiss.upper(), "all_dismissed": dis}, ensure_ascii=False, indent=2))
                return 0
            rep = collect_task_token_report(cfg, tasks=db.list_tasks(), force_refresh=bool(args.refresh))
            tid = str(args.task_id or "").strip().upper()
            if tid:
                entry = (rep.get("by_task") or {}).get(tid)
                if args.json:
                    print(json.dumps({"task_id": tid, "token_usage": entry}, ensure_ascii=False, indent=2))
                elif not entry:
                    print(f"No token logs found for task {tid}.")
                else:
                    print(
                        f"{tid}: total={entry['total_tokens']:,} (in={entry['input_tokens']:,}, "
                        f"uncached={entry['uncached_input_tokens']:,}, cache={entry['cache_hit_pct']:.1f}%, out={entry['output_tokens']:,}) | "
                        f"ctx_overhead={entry['context_overhead_pct']:.1f}% | uncached_ovh={entry['uncached_overhead_pct']:.1f}% | "
                        f"max_brief={entry['max_brief_chars']:,} chars | max_reads={entry['max_brief_reads']} | level={entry['alert_level']}"
                    )
                    if entry["alert_reasons"]:
                        print("Alerts:", " ; ".join(entry["alert_reasons"]))
                    for a in entry.get("agents") or []:
                        print(
                            f"  - {a['subtask_id']:14s} [{a['harness']}/{a['model']:24s}] turns={a['turns']:2d} "
                            f"in={a['input_tokens']:9,d} new={a['uncached_input_tokens']:7,d} out={a['output_tokens']:6,d} "
                            f"t0={a['t0_tokens']:6,d} brief={a['brief_tokens']:6,d} (reads={a['brief_reads']}) ovh={a['context_overhead_pct']:4.1f}%"
                        )
                return 0
            if args.json:
                print(json.dumps(rep, ensure_ascii=False, indent=2))
            else:
                s = rep["summary"]
                print(
                    f"Tracked tasks: {s['tracked_tasks']} | Total tokens: {s['total_tokens']:,} "
                    f"(in={s['total_input_tokens']:,}, out={s['total_output_tokens']:,}) | "
                    f"Avg context overhead: {s['context_overhead_pct']:.1f}% | Alerts: {s['alert_count']} (crit={s['critical_count']}, warn={s['warn_count']})"
                )
                for a in rep.get("alerts") or []:
                    print(f"  [!] {a['severity'].upper():8s} {a['task_id']}: {a['reason']}")
                for tid_k, entry in list((rep.get("by_task") or {}).items())[:15]:
                    flag = f" [{entry['alert_level'].upper()}]" if entry["alert_level"] != "ok" else ""
                    print(
                        f"  {tid_k}: total={entry['total_tokens']:10,d} in={entry['input_tokens']:10,d} "
                        f"new={entry['uncached_input_tokens']:7,d} ovh={entry['context_overhead_pct']:4.1f}% "
                        f"brief={entry['max_brief_chars']:6,d}c reads={entry['max_brief_reads']}{flag}"
                    )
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
                ref_tasks=args.ref_task,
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

        if args.command == "snapshot-ref":
            res = snapshot_refs_for_task(cfg, db, args.task_id, args.targets)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "delete":
            res = delete_task_and_resources(cfg, db, herdr, args.task_id)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "archive":
            res = archive_task_and_release_space(cfg, db, herdr, args.task_id, force=bool(args.force))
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
            res = resume_stalled_agent(
                cfg,
                db,
                herdr,
                subtask_id=args.subtask_id,
                message=msg,
                grant_full_permission=not bool(getattr(args, "no_grant_permission", False)),
            )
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

        if args.command == "extend":
            req_text = " ".join(args.requirement).strip()
            res = extend_task(
                cfg,
                db,
                herdr,
                args.task_id,
                requirement=req_text,
                attachments=args.attach,
                planner_profile=str(args.planner_profile or "").strip(),
                async_planner=False,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "plan":
            if args.plan_action == "apply":
                if args.plan_file == "-":
                    plan_data = json.load(sys.stdin)
                else:
                    plan_data = json.loads(Path(args.plan_file).read_text(encoding="utf-8"))
                saved = apply_plan(cfg, db, args.task_id, plan_data, append=bool(args.append))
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
            try:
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
            except (AcceptanceGateError, ValueError) as exc:
                return _report_cli_error(exc)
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
            try:
                res = submit_test_plan(
                    cfg,
                    db,
                    herdr,
                    subtask_id=args.subtask_id,
                    test_cases=tcs if isinstance(tcs, list) else [tcs],
                    source=args.source,
                    trigger_review=False if args.no_review else None,
                )
            except (AcceptanceGateError, ValueError) as exc:
                return _report_cli_error(exc)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "test-review":
            if args.trigger:
                try:
                    res = spawn_test_reviewer(cfg, db, herdr, args.subtask_id)
                except (AcceptanceGateError, ValueError) as exc:
                    return _report_cli_error(exc)
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0
            if not args.status:
                raise SystemExit("Specify --status approved|needs_revision (or --trigger to spawn reviewer)")
            extra_tests = _load_json_list_arg(args.add_tests) if args.add_tests else None
            try:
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
            except (AcceptanceGateError, ValueError) as exc:
                return _report_cli_error(exc)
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

        if args.command == "qa-design":
            subtask_ids = [x.strip() for x in args.subtasks.split(",") if x.strip()] if args.subtasks else None
            res = spawn_qa_agent(
                cfg,
                db,
                herdr,
                args.target_id,
                mode=args.mode,
                subtask_ids=subtask_ids,
                profile_name=args.profile,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "qa-publish":
            if args.file and args.json_str:
                raise SystemExit("Provide only one of --file or --json")
            payload: Any = None
            if args.file:
                try:
                    payload = json.loads(args.file.read_text(encoding="utf-8"))
                except OSError as exc:
                    raise SystemExit(f"Failed to read QA design file {args.file}: {exc}")
                except json.JSONDecodeError as exc:
                    raise SystemExit(f"Invalid JSON in QA design file {args.file}: {exc}")
            elif args.json_str:
                try:
                    payload = json.loads(args.json_str)
                except json.JSONDecodeError as exc:
                    raise SystemExit(f"Invalid --json payload: {exc}")
            test_cases: list[Any] | None = None
            subtask_test_cases: dict[str, list[Any]] | None = None
            if payload is not None:
                try:
                    test_cases, subtask_test_cases = _parse_qa_publish_payload(payload)
                except ValueError as exc:
                    raise SystemExit(str(exc))
            elif args.verdict == "approved" and _qa_target_is_post_design(db, args.target_id):
                test_cases = []
            try:
                res = publish_qa_design(
                    cfg,
                    db,
                    herdr,
                    target_id=args.target_id,
                    test_cases=test_cases,
                    subtask_test_cases=subtask_test_cases,
                    summary=args.summary,
                    verdict=args.verdict,
                    close_qa_agent=not args.keep_agent,
                    auto_dispatch=False if args.no_dispatch else None,
                )
            except (AcceptanceGateError, ValueError) as exc:
                return _report_cli_error(exc)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "qa-block":
            res = block_qa_design(
                cfg,
                db,
                herdr,
                target_id=args.target_id,
                summary=args.summary,
                status=args.status,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "qa-skip":
            res = skip_qa_gate(
                cfg,
                db,
                herdr,
                target_id=args.target_id,
                reason=args.reason,
                auto_dispatch=False if args.no_dispatch else None,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.command == "context":
            if args.ctx_action == "sync":
                try:
                    sync_result = sync_builtin_contexts(
                        cfg.contexts_dir,
                        ids=args.id or None,
                        dry_run=args.dry_run,
                    )
                except ValueError as exc:
                    print(f"Error: {exc}", file=sys.stderr)
                    return 2
                if args.json:
                    print(json.dumps(sync_result, ensure_ascii=False, indent=2))
                else:
                    mode = "Dry run" if sync_result["dry_run"] else "Synced"
                    print(f"{mode} builtin contexts in {sync_result['contexts_dir']}")
                    for key in ("created", "updated", "unchanged"):
                        ids = sync_result[key]
                        print(f"  {key}: {', '.join(ids) if ids else '(none)'}")
                return 0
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
                        print(
                            f"[{st}] {d.layer:<6} p={d.priority:<3} {d.id:<22} "
                            f"inject={d.inject_to:<12} repos=[{repos_s}]  {d.title}"
                        )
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
                if args.inject_to is None:
                    inject_to_value = existing.inject_to if existing else "all"
                else:
                    inject_to_value = args.inject_to
                payload = {
                    "id": args.id,
                    "title": args.title or (existing.title if existing else args.id),
                    "layer": args.layer,
                    "summary": args.summary if args.summary else (existing.summary if existing else ""),
                    "repos": [x.strip() for x in args.repos.split(",") if x.strip()] if args.repos else (existing.repos if existing else []),
                    "path_patterns": [x.strip() for x in args.paths.split(",") if x.strip()] if args.paths else (existing.path_patterns if existing else []),
                    "keywords": [x.strip() for x in args.keywords.split(",") if x.strip()] if args.keywords else (existing.keywords if existing else []),
                    "inject_to": inject_to_value,
                    "priority": args.priority,
                    "enabled": not args.disabled,
                    "content": body_text,
                }
                try:
                    saved = save_context(cfg.contexts_dir, payload)
                except ValueError as exc:
                    raise SystemExit(f"Invalid context payload: {exc}")
                audit = audit_contexts(cfg.contexts_dir)
                out_obj = dict(saved.to_dict())
                out_obj["context"] = saved.to_dict()
                out_obj["audit"] = audit
                print(json.dumps(out_obj, ensure_ascii=False, indent=2))
                return 0
            if args.ctx_action == "audit":
                audit = audit_contexts(cfg.contexts_dir)
                if args.json:
                    print(json.dumps(audit, ensure_ascii=False, indent=2))
                else:
                    print(
                        f"Context Hub Audit: score={audit['score']}/100 | enabled={audit['enabled_count']}/{audit['total_count']} | "
                        f"total={audit['total_chars']:,}/{audit['budget_chars']:,} chars | crit={audit['critical_count']} warn={audit['warn_count']}"
                    )
                    for doc in audit["per_doc"]:
                        st = "ON " if doc["enabled"] else "OFF"
                        ov = " [OVER]" if doc["over_budget"] else ""
                        print(f"  [{st}] {doc['id']:22s} ({doc['layer']}/{doc['inject_to']:<7}) {doc['chars']:5,d}/{doc['budget_chars']:,} chars{ov}")
                    for iss in audit["issues"]:
                        print(f"  [{iss['severity'].upper()}] {iss['message']}")
                    for df in audit["dedup_findings"][:10]:
                        print(f"  [DUP {df['similarity']:.2f}] {df['doc_a']}:{df['line_a']} <-> {df['doc_b']}:{df['line_b']}: {df['sample']}")
                return 0
            if args.ctx_action == "optimize":
                if args.ai:
                    focus_tid = str(args.task or "").strip().upper()
                    audit_now = audit_contexts(cfg.contexts_dir)
                    tok_rep = collect_task_token_report(cfg, tasks=db.list_tasks())
                    alert_lines = [
                        f"- [{a['severity'].upper()}] `{a['task_id']}` ({a['total_tokens']:,} tok, 提示词占比 {a['context_overhead_pct']:.1f}%): {a['reason']}"
                        for a in (tok_rep.get("alerts") or [])[:12]
                        if (not focus_tid or a["task_id"] == focus_tid)
                    ]
                    title = f"Token 与上下文消耗优化（聚焦 {focus_tid}）" if focus_tid else f"Token 与上下文消耗全量优化（{len(alert_lines)} 条告警）"
                    desc = (
                        f"基于 Fleet Token 监控告警自动排查并优化系统提示词、任务书模板、上下文库（`{cfg.contexts_dir}`）与 Harness 配置：\n"
                        + ("\n".join(alert_lines) or "- 全量巡检上下文与提示词体积")
                        + f"\n当前静态体检：{audit_now['score']}/100（{audit_now['total_chars']:,}/{audit_now['budget_chars']:,} chars）。"
                        + "\n要求：优先将可机械校验规则下沉为代码/Lint/测试，保持精简后核心任务质量保留率 ≥ 90%，并通过 `python3 tools/check_repo.py --all`。"
                    )
                    target_repo = "herdr-fleet" if "herdr-fleet" in cfg.repos else "CROSS"
                    task_res = submit_task(cfg, db, herdr, title=title, description=desc, repo=target_repo, priority=1)
                    print(json.dumps({"mode": "ai_task", "task": task_res}, ensure_ascii=False, indent=2))
                    return 0
                res = optimize_contexts(
                    cfg.contexts_dir,
                    apply=bool(args.apply),
                    backup_dir=cfg.state_dir / "backups",
                )
                if args.json:
                    print(json.dumps(res, ensure_ascii=False, indent=2))
                else:
                    mode_lbl = "APPLIED" if res["applied"] else "DRY-RUN (pass --apply to write)"
                    print(f"Context Optimize [{mode_lbl}]: changed={res['changed_count']} docs, saved={res['saved_chars']} chars")
                    for ch in res["changes"]:
                        print(f"  - {ch['id']}: {ch['before_chars']} -> {ch['after_chars']} chars ({', '.join(ch['actions'])})")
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
                if args.role == "qa":
                    bundle = build_qa_context_bundle(
                        cfg.contexts_dir,
                        task_repo=args.repo,
                        repo=("" if args.repo == "CROSS" else args.repo),
                        write_scope=ws,
                        declared_modules=mods,
                        explicit_modules=mods,
                        title=args.title,
                        description=args.description,
                        prompt_text=args.description,
                    )
                elif args.role == "worker":
                    bundle = build_worker_context_bundle(
                        cfg.contexts_dir,
                        repo=args.repo,
                        write_scope=ws,
                        declared_modules=mods,
                        title=args.title,
                        prompt_text=args.description,
                    )
                elif args.role in ("qa", "reviewer"):
                    bundle = build_reviewer_context_bundle(
                        cfg.contexts_dir,
                        repo=args.repo,
                        write_scope=ws,
                        declared_modules=mods,
                        title=args.title,
                        description=args.description,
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

        if args.command == "poller":
            try:
                return _handle_poller_command(cfg, db, args)
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc

        if args.command == "mounted":
            try:
                return _handle_mounted_command(cfg, db, args, herdr=herdr)
            except (ValueError, LookupError) as exc:
                raise SystemExit(str(exc)) from exc

        if args.command == "watch":
            ensure_builtin_pollers_registered()
            stop_event = threading.Event()
            _start_poller_scheduler(cfg, stop_event, interval_sec=5.0)
            try:
                watch_loop(cfg, db, herdr, interval=args.interval, auto_dispatch=not args.no_dispatch)
            finally:
                stop_event.set()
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

        if args.command == "pool":
            repo_filter = str(args.repo or "").strip()
            if repo_filter and repo_filter not in cfg.repos:
                raise SystemExit(f"Unknown repository in config: {repo_filter}")

            target_repos = (
                [cfg.repos[repo_filter]]
                if repo_filter
                else [r for r in cfg.repos.values() if r.pool_size > 0]
            )

            for r_cfg in target_repos:
                if r_cfg.pool_size > 0:
                    db.ensure_pool_slots(
                        r_cfg.name,
                        compute_pool_slot_paths(cfg.pool_root, r_cfg.name, r_cfg.pool_size),
                    )

            if args.pool_action == "status":
                slots_raw = db.list_pool_slots(repo_filter or None)
                enriched: list[dict[str, Any]] = []
                for s in slots_raw:
                    p = Path(s["slot_path"]).expanduser()
                    on_disk = p.is_dir() and (p / ".git").exists()
                    r_cfg = cfg.repos.get(s["repo"])
                    cache_bytes = (
                        _estimate_slot_cache_bytes(p, r_cfg.pool_preserve if r_cfg else None)
                        if on_disk
                        else 0
                    )
                    enriched.append(
                        {
                            "slot_id": s["slot_id"],
                            "repo": s["repo"],
                            "slot_path": s["slot_path"],
                            "state": s["state"],
                            "subtask_id": s["subtask_id"],
                            "task_id": s["task_id"],
                            "last_branch": s["last_branch"],
                            "on_disk": on_disk,
                            "cache_bytes": cache_bytes,
                            "cache_mb": round(cache_bytes / (1024 * 1024), 2),
                            "updated_at": s["updated_at"],
                        }
                    )
                payload = {
                    "max_concurrent_builds": cfg.max_concurrent_builds,
                    "pool_root": str(cfg.pool_root),
                    "slots": enriched,
                }
                if args.json:
                    print(json.dumps(payload, ensure_ascii=False, indent=2))
                else:
                    print(
                        f"Worktree Pool (max_concurrent_builds={cfg.max_concurrent_builds}, "
                        f"pool_root={cfg.pool_root})"
                    )
                    if not enriched:
                        print("  (no worktree pool slots configured)")
                    else:
                        print(
                            f"{'SLOT':<18} {'REPO':<16} {'STATE':<14} {'DISK':<6} "
                            f"{'CACHE':>10}  {'TASK':<6} {'SUBTASK':<26} {'LAST_BRANCH'}"
                        )
                        for s in enriched:
                            disk_s = "yes" if s["on_disk"] else "no"
                            cache_s = f"{s['cache_mb']:.1f}MB" if s["on_disk"] else "-"
                            print(
                                f"{s['slot_id']:<18} {s['repo']:<16} {s['state']:<14} {disk_s:<6} "
                                f"{cache_s:>10}  {(s['task_id'] or '-'):<6} "
                                f"{(s['subtask_id'] or '-'):<26} {s['last_branch'] or '-'}"
                            )
                return 0

            if args.pool_action == "init":
                if repo_filter and cfg.repos[repo_filter].pool_size <= 0:
                    raise SystemExit(f"Repository '{repo_filter}' has pool_size=0; set pool_size > 0 in config.toml first")
                results_init: list[dict[str, Any]] = []
                for r_cfg in target_repos:
                    if r_cfg.pool_size <= 0:
                        continue
                    slot_rows = {s["slot_id"]: s for s in db.list_pool_slots(r_cfg.name)}
                    for slot_id, slot_path in compute_pool_slot_paths(cfg.pool_root, r_cfg.name, r_cfg.pool_size):
                        row = slot_rows.get(slot_id)
                        st = row["state"] if row else "idle"
                        if st in ("leased", "paused_pinned"):
                            results_init.append(
                                {
                                    "slot_id": slot_id,
                                    "repo": r_cfg.name,
                                    "slot_path": str(slot_path),
                                    "status": f"skipped ({st})",
                                }
                            )
                            continue
                        already = slot_path.is_dir() and (slot_path / ".git").exists()
                        if already and st != "broken":
                            results_init.append(
                                {
                                    "slot_id": slot_id,
                                    "repo": r_cfg.name,
                                    "slot_path": str(slot_path),
                                    "status": "already_initialized",
                                }
                            )
                            continue
                        info = init_pool_slot(r_cfg, slot_path, cfg.locks_dir)
                        if st == "broken":
                            db.release_slot(slot_id, state="idle")
                        results_init.append(
                            {
                                "slot_id": slot_id,
                                "repo": r_cfg.name,
                                "slot_path": str(slot_path),
                                "status": "initialized" if info.get("created") else "rehydrated",
                                "submodules": info.get("submodules") or [],
                                "seed": info.get("seed"),
                            }
                        )
                payload = {
                    "pool_root": str(cfg.pool_root),
                    "slots": results_init,
                }
                if args.json:
                    print(json.dumps(payload, ensure_ascii=False, indent=2))
                else:
                    if not results_init:
                        print("No repositories with pool_size > 0 to initialize.")
                    else:
                        for item in results_init:
                            print(f"{item['slot_id']:<18} [{item['status']}] {item['slot_path']}")
                return 0

            if args.pool_action == "prune":
                slots_raw = db.list_pool_slots(repo_filter or None)
                pruned_results: list[dict[str, Any]] = []
                skipped_results: list[dict[str, Any]] = []
                total_freed = 0
                for s in slots_raw:
                    st = s["state"]
                    if st == "leased":
                        skipped_results.append({"slot_id": s["slot_id"], "state": st, "reason": "leased"})
                        continue
                    if not args.all and st != "idle":
                        skipped_results.append(
                            {"slot_id": s["slot_id"], "state": st, "reason": "not idle (use --all)"}
                        )
                        continue
                    p = Path(s["slot_path"]).expanduser()
                    if not p.exists():
                        skipped_results.append({"slot_id": s["slot_id"], "state": st, "reason": "not on disk"})
                        continue
                    r_cfg = cfg.repos.get(s["repo"])
                    preserve = r_cfg.pool_preserve if r_cfg else None
                    before_b = _estimate_slot_cache_bytes(p, preserve)
                    removed_items = prune_build_caches(p)
                    after_b = _estimate_slot_cache_bytes(p, preserve)
                    freed_b = max(0, before_b - after_b)
                    total_freed += freed_b
                    pruned_results.append(
                        {
                            "slot_id": s["slot_id"],
                            "repo": s["repo"],
                            "slot_path": s["slot_path"],
                            "state": st,
                            "removed_items": removed_items,
                            "freed_bytes": freed_b,
                            "freed_mb": round(freed_b / (1024 * 1024), 2),
                        }
                    )
                payload = {
                    "pruned": pruned_results,
                    "skipped": skipped_results,
                    "total_freed_bytes": total_freed,
                    "total_freed_mb": round(total_freed / (1024 * 1024), 2),
                }
                if args.json:
                    print(json.dumps(payload, ensure_ascii=False, indent=2))
                else:
                    for item in pruned_results:
                        items_s = ", ".join(item["removed_items"]) if item["removed_items"] else "(none)"
                        print(
                            f"{item['slot_id']:<18} pruned [{items_s}] freed={item['freed_mb']:.2f}MB"
                        )
                    for item in skipped_results:
                        print(f"{item['slot_id']:<18} skipped ({item['reason']})")
                    print(f"Total freed: {payload['total_freed_mb']:.2f}MB")
                return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
