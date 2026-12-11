# AGENTS.md

D-fleet (`herdr-fleet`): stdlib-only Python >= 3.11 Herdr multi-agent orchestrator, DAG scheduler, and localhost dashboard.

## Module Map & Conventions
- `herdr_fleet/db.py`: SQLite WAL store. Add new columns to both `SCHEMA_SQL` and `_migrate_columns()` for idempotent upgrades.
- `herdr_fleet/orchestrator.py`: DAG validation (`validate_dag`), `_dispatch_file_lock`, write-scope checks, auth-pool balancing/cooldowns, and lifecycle actions.
- `herdr_fleet/cli.py` & `herdr_fleet/web_server.py`: Keep user-facing actions in CLI + HTTP parity; parse JSON bools via `_parse_bool_field()`; call `_invalidate_state_cache()` after mutations; return HTTP 400 on `ValueError`.
- `herdr_fleet/config.py` & `herdr_fleet/herdr_client.py`: Centralize `HERDR_FLEET_CONFIG`, `HERDR_FLEET_STATE_DIR`, `HERDR_SOCKET_PATH`; repo removal edits config only.

## Verification & Safety
- Run `python3 tools/check_repo.py --all` before finishing (lints + unit tests).
- Never invoke live `herdr` or touch `~/.config/herdr-fleet` / `~/.local/state/herdr-fleet` in tests; use temp dirs and `FakeHerdrClient`.
