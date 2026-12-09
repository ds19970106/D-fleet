---
name: herdr-fleet
description: Use herdr-fleet to submit, decompose, and dispatch parallel multi-repo development tasks inside Herdr with 3-tier heterogeneous model routing (architect hard-think, think-pro/think-lite dual-pool balanced reasoning, and fast-exec high-concurrency execution), plus live visibility into active/idle agents, auth pool usage/cooldowns, task progress, and digests. Trigger whenever the user asks to orchestrate parallel subagents via herdr-fleet, inspect the fleet dashboard, or coordinate multi-repo work in Herdr.
---

# Herdr Fleet Parallel Development Workflow

`herdr-fleet` is configured via `~/.config/herdr-fleet/config.toml` and integrates directly with Herdr's tab-bar statusline, sidebar metadata (`$task`, `$model`, `$progress`), modal TUI popup (`Ctrl+B` then `Shift+F`), and local Web console (`http://127.0.0.1:8765`).

## Standard Operating Flow

1. **Submit tasks through the unified entry point (parallel per-task planners by default)**
   - Submit a cross-repo task (defaults to `--repo CROSS`, spawns a dedicated ephemeral Planner for this task so multiple tasks plan concurrently, then auto-dispatches and closes the Planner tab; `--attach` accepts any local spec or reference file):
     ```bash
     herdr-fleet submit --title "Short title" --attach /path/to/spec.md "Detailed task requirements"
     # Target a single repo or override the planner profile explicitly:
     herdr-fleet submit --repo backend-svc --planner-profile think-pro --title "Short title" "Detailed task requirements"
     ```
   - Inspect registered repositories and open the Web console:
     - `herdr-fleet repos`
     - `http://127.0.0.1:8765`
   - Or apply a pre-built DAG JSON plan and dispatch immediately:
     ```bash
     herdr-fleet submit --title "Short title" --plan plan.json --auto-dispatch
     ```

2. **DAG decomposition and 3-tier heterogeneous model routing (Coordinator / Planner rules)**
   - Always inspect each target repository's `AGENTS.md` and follow `pstack-workflow`: split work into **serial foundation -> write-disjoint parallel reasoning/implementation -> serial integration & verification**.
   - Every subtask must declare `write_scope` (the dispatcher blocks overlapping write scopes from running concurrently), `depends_on`, and `profile`, routed by complexity:
     - **Hard thinking** (cross-repo architecture/protocol design, tough root-cause investigations, final core integration QA) -> `architect` (label `arch-pro`; lightweight alternative `architect-fast` / `arch-fast`).
     - **Medium/light thinking** (single-repo module design & code audit -> `think-pro` / `codex-pro`; test planning, docs, and routine analysis -> `think-lite` / `codex-lite`) -> simply specify `think-pro` or `think-lite`; the scheduler automatically balances load across the `codex-account` and `openai-api` pools (`think-pro-api` / `think-lite-api`) and fails over cleanly during 429/quota cooldowns.
     - **High-concurrency execution** (well-specified implementation, unit tests, batch edits) -> `fast-exec` (label `fast-exec`), avoiding unnecessary load on high-reasoning pools.
   - Run heavy builds and test suites under the per-repo serial build lock:
     ```bash
     herdr-fleet build-lock core-app -- <build-or-test-command>
     herdr-fleet build-lock backend-svc -- cargo test
     ```
   - Rust repositories configured with `[repos.<name>.env]` (such as `backend-svc`) automatically share `CARGO_TARGET_DIR` across git worktrees.

3. **Dispatch, pool/profile observability, and automatic relay**
   - Check configured auth pools, model profiles, live concurrency, cumulative usage, and cooldown state:
     ```bash
     herdr-fleet profiles
     ```
   - Clear 429 cooldowns manually when credentials recover:
     ```bash
     herdr-fleet profiles --reset-cooldown
     ```
   - Trigger a parallel dispatch pass (or preview with `--dry-run`):
     ```bash
     herdr-fleet dispatch [--task T001] [--dry-run]
     ```
   - Run the background watcher to auto-dispatch downstream subtasks as upstream work completes:
     ```bash
     herdr-fleet watch
     ```
   - Inside a running worker, report structured completion/blockers or pause dynamically on an upstream dependency:
     ```bash
     herdr-fleet report T001-s1 --status done --summary "..." --artifacts "..." --checks "..."
     herdr-fleet wait-for T001-s3 --on T001-s1,T001-s2 --reason "Waiting for upstream schema"
     ```

4. **Live status observation and outcome digests**
   - Herdr tab bar right displays: `W:<working> I:<idle> B:<blocked>/<limit> | T001:<assigned>a`
   - Herdr modal TUI dashboard: press `Ctrl+B` then `Shift+F` (Enter to focus an agent, `p` to dispatch, `d` to toggle digest view).
   - CLI status, host resource guard, and task digests:
     ```bash
     herdr-fleet status
     herdr-fleet resources
     herdr-fleet digest [T001]
     ```

5. **Pause/resume, follow-up, merge-push, and cleanup**
   - Pause an active task (closes running worker/planner tabs while preserving all worktrees and edits) and resume it later:
     ```bash
     herdr-fleet pause T001
     herdr-fleet resume T001 [--no-dispatch]
     ```
   - Open a derived follow-up conversation anchored to a deliverable:
     ```bash
     herdr-fleet followup T001 --doc path/to/output.md "Follow-up question"
     ```
   - Launch a merge-push subagent to merge `fleet/<task_id>-integration` into the target branch and push:
     ```bash
     herdr-fleet merge-push T001
     ```
   - Reclaim Herdr tabs/workspaces and git worktrees after integration:
     ```bash
     herdr-fleet cleanup --task T001
     ```
