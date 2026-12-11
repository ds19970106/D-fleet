# D-fleet (`herdr-fleet`)

Zero-dependency Python (`>= 3.11`) multi-agent orchestrator, DAG scheduler, Context Hub, independent QA & live acceptance gate, mounted/polling agents board, token monitor, and localhost dashboard for [Herdr](https://herdr.dev).

## Key Capabilities

- **DAG Orchestration & Worktree Pool**: Write-scope isolation, auth-pool load balancing/cooldowns, async `merge-push` queue, auto-healing, and followup extension auto-wakeup.
- **Independent QA & Acceptance Gate**: Role-scoped Context Hub (`planner` / `worker` / `qa`), `pre_impl`/`post_design` QA workflows, `replaces` test-case convergence, and task-level live-run acceptance gate.
- **Mounted & Polling Agents**: Generic standing/mounted agent REST/CLI protocol (`docs/mounted-agents-integration.md`) and built-in poller framework.
- **Token Monitor & Context Hygiene**: Incremental Codex/AGY token overhead tracking, static context audit, and deterministic optimization.

## Requirements

- Python `>= 3.11` (stdlib only), Git `>= 2.25`, [Herdr](https://herdr.dev), and at least one Agent CLI (`claude`, `codex`, `agy`, etc.).

## Quickstart

```bash
./scripts/install.sh
herdr-fleet --help
herdr-fleet repos
herdr-fleet profiles
herdr-fleet resources
herdr-fleet web --open   # http://127.0.0.1:8765
```

- **Configuration**: `~/.config/herdr-fleet/config.toml` (initialized from [config/config.example.toml](config/config.example.toml); override via `HERDR_FLEET_CONFIG`).
- **State DB & artifacts**: `~/.local/state/herdr-fleet/` (override via `HERDR_FLEET_STATE_DIR`).
- **Herdr UI integration**: `./scripts/install.sh --print-herdr-snippet` (from [config/herdr.config.snippet.toml](config/herdr.config.snippet.toml)); reload Herdr with `Ctrl+B` then `Shift+R`.
- **macOS background daemon**: `./scripts/install.sh --install-launchd` (from [launchd/com.herdr-fleet.web.plist.example](launchd/com.herdr-fleet.web.plist.example)).

## Security Defaults

- Web dashboard binds `127.0.0.1:8765` by default.
- Artifact preview/reveal endpoints restrict access to `state_dir`, `worktree_root`, and configured repositories, blocking `..` traversal.
- `herdr-fleet repo remove` edits `config.toml` only and never deletes local repository files.

## Development & Verification

```bash
python3 tools/check_repo.py --all
```
