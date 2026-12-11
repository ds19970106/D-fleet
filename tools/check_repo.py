"""Static invariant and hygiene checks replacing unstructured prose rules in D-fleet."""

from __future__ import annotations

import argparse
import ast
import re
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PKG_DIR = ROOT / "herdr_fleet"
TOOLS_DIR = ROOT / "tools"
TESTS_DIR = ROOT / "tests"

# Env vars legitimately read outside their single-owner config/client modules.
ALLOWED_ENV_BY_MODULE: dict[str, set[str]] = {
    "config.py": {"HERDR_FLEET_CONFIG", "HERDR_FLEET_STATE_DIR", "HERDR_FLEET_POOL_SLOT", "HMH_BIN"},
    "herdr_client.py": {"HERDR_SOCKET_PATH"},
}
ALLOWED_PROCESS_ENV_VARS = {"HOME", "PATH", "USER", "TMPDIR", "LANG", "TERM"}

HARDCODED_HOME_RE = re.compile(r"(?:/Users/[A-Za-z0-9_.-]+|/home/[A-Za-z0-9_.-]+|C:\\Users\\[A-Za-z0-9_.-]+)")
SECRET_LITERAL_RE = re.compile(
    r"""(?:sk-[A-Za-z0-9]{20,}|ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|\b(?:cli|oc|ou)_[a-z0-9]{16,}\b|(?:OPENAI_API_KEY|ANTHROPIC_API_KEY|API_KEY)\s*=\s*["']?(?!$|x{6,}|<|your_|dummy|test|placeholder)[A-Za-z0-9_\-]{16,})"""
)

MAX_AGENTS_MD_BYTES = 1200
MAX_README_MD_BYTES = 2500
STALE_DOC_TOKENS = ("legacy-workflow",)


def _iter_python_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return sorted(p for p in directory.glob("*.py") if p.is_file())


def check_stdlib_only(root: Path = ROOT) -> list[str]:
    """Enforce zero third-party Python dependencies across herdr_fleet/ and tools/."""
    errors: list[str] = []
    stdlib = set(sys.stdlib_module_names)
    for folder in (root / "herdr_fleet", root / "tools"):
        for path in _iter_python_files(folder):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        if top not in stdlib and top != "herdr_fleet":
                            errors.append(
                                f"{path.relative_to(root)}:{node.lineno}: non-stdlib import {alias.name!r}"
                            )
                elif isinstance(node, ast.ImportFrom):
                    if node.level == 0 and node.module:
                        top = node.module.split(".")[0]
                        if top not in stdlib and top != "herdr_fleet":
                            errors.append(
                                f"{path.relative_to(root)}:{node.lineno}: non-stdlib import from {node.module!r}"
                            )
    return errors


def _extract_env_key(node: ast.AST) -> str | None:
    if isinstance(node, ast.Call):
        func = node.func
        is_os_getenv = (
            isinstance(func, ast.Attribute)
            and func.attr == "getenv"
            and isinstance(func.value, ast.Name)
            and func.value.id == "os"
        )
        is_environ_get = (
            isinstance(func, ast.Attribute)
            and func.attr in {"get", "pop"}
            and isinstance(func.value, ast.Attribute)
            and func.value.attr == "environ"
            and isinstance(func.value.value, ast.Name)
            and func.value.value.id == "os"
        )
        if (is_os_getenv or is_environ_get) and node.args:
            arg0 = node.args[0]
            if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
                return arg0.value
            return "<dynamic>"
    elif isinstance(node, ast.Subscript):
        if (
            isinstance(node.value, ast.Attribute)
            and node.value.attr == "environ"
            and isinstance(node.value.value, ast.Name)
            and node.value.value.id == "os"
            and isinstance(node.ctx, ast.Load)
        ):
            slc = node.slice
            if isinstance(slc, ast.Constant) and isinstance(slc.value, str):
                return slc.value
            return "<dynamic>"
    return None


def check_env_centralization(root: Path = ROOT) -> list[str]:
    """Enforce that HERDR_* env vars are read only in their owner modules."""
    errors: list[str] = []
    for path in _iter_python_files(root / "herdr_fleet"):
        allowed = ALLOWED_PROCESS_ENV_VARS | ALLOWED_ENV_BY_MODULE.get(path.name, set())
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            key = _extract_env_key(node)
            if key is None:
                continue
            if key not in allowed:
                errors.append(
                    f"{path.relative_to(root)}:{getattr(node, 'lineno', 0)}: "
                    f"env var {key!r} must be read in its owner module (config.py or herdr_client.py)"
                )
    return errors


def _validate_toml_profile_graph(raw: dict, label: str) -> list[str]:
    errors: list[str] = []
    fleet = raw.get("fleet") or {}
    pools = set((raw.get("auth_pools") or {}).keys())
    profiles = raw.get("profiles") or {}
    profile_names = set(profiles.keys())

    for key in ("coordinator_profile", "planner_profile", "simple_planner_profile", "reviewer_profile", "qa_profile"):
        val = fleet.get(key)
        if not val:
            errors.append(f"{label}: [fleet].{key} is missing or empty")
        elif val not in profile_names:
            errors.append(f"{label}: [fleet].{key}={val!r} is not defined in [profiles.*]")

    for pname, sec in profiles.items():
        pool = sec.get("auth_pool") or ""
        if pool and pool not in pools:
            errors.append(f"{label}: [profiles.{pname}].auth_pool={pool!r} not defined in [auth_pools.*]")
        for list_key in ("balance_with", "fallback_profiles", "spillover_from"):
            for target in sec.get(list_key) or []:
                if target not in profile_names:
                    errors.append(
                        f"{label}: [profiles.{pname}].{list_key} references unknown profile {target!r}"
                    )
    return errors


def check_config_templates_and_refs(root: Path = ROOT) -> list[str]:
    """Enforce TOML/plist/shell template validity and DEFAULT_CONFIG_TOML <-> config.example.toml parity."""
    errors: list[str] = []
    example_path = root / "config" / "config.example.toml"
    snippet_path = root / "config" / "herdr.config.snippet.toml"
    plist_path = root / "launchd" / "com.herdr-fleet.web.plist.example"
    install_sh = root / "scripts" / "install.sh"

    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from herdr_fleet.config import DEFAULT_CONFIG_TOML

    try:
        default_raw = tomllib.loads(DEFAULT_CONFIG_TOML)
    except Exception as exc:
        return [f"herdr_fleet/config.py: DEFAULT_CONFIG_TOML invalid TOML: {exc}"]

    if not example_path.is_file():
        errors.append("config/config.example.toml: missing")
        example_raw = None
    else:
        try:
            example_raw = tomllib.loads(example_path.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"config/config.example.toml: invalid TOML: {exc}")
            example_raw = None

    errors.extend(_validate_toml_profile_graph(default_raw, "DEFAULT_CONFIG_TOML"))
    if example_raw is not None:
        errors.extend(_validate_toml_profile_graph(example_raw, "config/config.example.toml"))
        for sec in ("fleet", "guard", "repos", "auth_pools", "profiles"):
            d_keys = set((default_raw.get(sec) or {}).keys())
            e_keys = set((example_raw.get(sec) or {}).keys())
            if d_keys != e_keys:
                errors.append(
                    f"config template drift in [{sec}]: "
                    f"only_in_default={sorted(d_keys - e_keys)} only_in_example={sorted(e_keys - d_keys)}"
                )

    if snippet_path.is_file():
        rendered = snippet_path.read_text(encoding="utf-8").replace("__HOME__", "/tmp/home")
        try:
            tomllib.loads(rendered)
        except Exception as exc:
            errors.append(f"config/herdr.config.snippet.toml: invalid TOML: {exc}")

    if plist_path.is_file():
        try:
            ET.fromstring(plist_path.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"launchd/com.herdr-fleet.web.plist.example: invalid XML: {exc}")

    if install_sh.is_file():
        proc = subprocess.run(["bash", "-n", str(install_sh)], capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            errors.append(f"scripts/install.sh: bash -n failed: {proc.stderr.strip()}")

    return errors


def check_security_boundaries(root: Path = ROOT) -> list[str]:
    """Enforce localhost default bind, path-traversal guards, non-destructive repo removal, and repo hygiene."""
    errors: list[str] = []

    # 1. Default web host must be 127.0.0.1 in web_server.py, cli.py, scripts/install.sh.
    web_path = root / "herdr_fleet" / "web_server.py"
    web_src = web_path.read_text(encoding="utf-8")
    web_tree = ast.parse(web_src, filename=str(web_path))

    for fn_name in ("create_server", "serve_forever"):
        fn = next((n for n in web_tree.body if isinstance(n, ast.FunctionDef) and n.name == fn_name), None)
        if fn is None:
            errors.append(f"herdr_fleet/web_server.py: missing {fn_name}()")
            continue
        kw_defaults = dict(zip([a.arg for a in fn.args.kwonlyargs], fn.args.kw_defaults))
        host_def = kw_defaults.get("host")
        if not (isinstance(host_def, ast.Constant) and host_def.value == "127.0.0.1"):
            errors.append(f"herdr_fleet/web_server.py:{fn.lineno}: {fn_name} default host must be '127.0.0.1'")

    cli_src = (root / "herdr_fleet" / "cli.py").read_text(encoding="utf-8")
    if 'add_argument("--host", default="127.0.0.1"' not in cli_src:
        errors.append("herdr_fleet/cli.py: web --host default must remain '127.0.0.1'")

    install_sh = root / "scripts" / "install.sh"
    if install_sh.is_file() and 'HOST="127.0.0.1"' not in install_sh.read_text(encoding="utf-8"):
        errors.append("scripts/install.sh: default HOST must remain '127.0.0.1'")

    # 2. Artifact access helpers must check _is_allowed_local_path and reject '..'.
    for fn_name in ("read_task_artifact", "resolve_artifact_local_path"):
        fn = next((n for n in web_tree.body if isinstance(n, ast.FunctionDef) and n.name == fn_name), None)
        if fn is None:
            errors.append(f"herdr_fleet/web_server.py: missing {fn_name}()")
            continue
        calls = {
            n.func.id
            for n in ast.walk(fn)
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
        }
        if "_is_allowed_local_path" not in calls:
            errors.append(f"herdr_fleet/web_server.py: {fn_name} must enforce _is_allowed_local_path()")
        has_dotdot = any(
            isinstance(n, ast.Constant) and n.value == ".." for n in ast.walk(fn)
        )
        if not has_dotdot:
            errors.append(f"herdr_fleet/web_server.py: {fn_name} must block '..' path traversal")

    # 3. remove_repo_from_config must never delete local directories/files on disk.
    cfg_path = root / "herdr_fleet" / "config.py"
    cfg_tree = ast.parse(cfg_path.read_text(encoding="utf-8"), filename=str(cfg_path))
    rm_fn = next(
        (n for n in cfg_tree.body if isinstance(n, ast.FunctionDef) and n.name == "remove_repo_from_config"),
        None,
    )
    if rm_fn is None:
        errors.append("herdr_fleet/config.py: missing remove_repo_from_config()")
    else:
        for node in ast.walk(rm_fn):
            if isinstance(node, ast.Attribute) and node.attr in {"rmtree", "rmdir", "unlink"}:
                errors.append(
                    f"herdr_fleet/config.py:{node.lineno}: remove_repo_from_config must never delete local repo files"
                )

    # 4. Merge-push prompt must preserve no-force-push guardrail.
    prompts_src = (root / "herdr_fleet" / "prompts.py").read_text(encoding="utf-8")
    if "--force" not in prompts_src:
        errors.append("herdr_fleet/prompts.py: merge-push prompt must prohibit --force push")

    # 5. Tracked files must not embed personal home paths or real secrets.
    try:
        tracked = subprocess.check_output(
            ["git", "-C", str(root), "ls-files"], text=True, stderr=subprocess.DEVNULL
        ).splitlines()
    except Exception:
        tracked = []

    skip_home_scan = {"tests/test_fleet.py", "tests/test_invariants.py", "tools/check_repo.py"}
    for rel in tracked:
        p = root / rel
        if not p.is_file():
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        if rel not in skip_home_scan and HARDCODED_HOME_RE.search(text):
            errors.append(f"{rel}: hardcoded personal home path detected")
        if rel != "tools/check_repo.py" and SECRET_LITERAL_RE.search(text):
            errors.append(f"{rel}: possible hardcoded API key or secret detected")

    return errors


def check_orchestrator_and_ui_invariants(root: Path = ROOT) -> list[str]:
    """Enforce DAG validation, dispatch locking, UI->server API route parity, and install.sh skill refs."""
    errors: list[str] = []

    orch_path = root / "herdr_fleet" / "orchestrator.py"
    orch_tree = ast.parse(orch_path.read_text(encoding="utf-8"), filename=str(orch_path))
    fns = {n.name: n for n in orch_tree.body if isinstance(n, ast.FunctionDef)}

    apply_fn = fns.get("apply_plan")
    if apply_fn is None:
        errors.append("herdr_fleet/orchestrator.py: missing apply_plan()")
    else:
        called = {
            n.func.id for n in ast.walk(apply_fn) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
        }
        if "validate_dag" not in called:
            errors.append("herdr_fleet/orchestrator.py: apply_plan() must call validate_dag()")

    disp_fn = fns.get("dispatch_ready")
    if disp_fn is None:
        errors.append("herdr_fleet/orchestrator.py: missing dispatch_ready()")
    else:
        called = {
            n.func.id for n in ast.walk(disp_fn) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
        }
        if "_dispatch_file_lock" not in called:
            errors.append("herdr_fleet/orchestrator.py: dispatch_ready() must acquire _dispatch_file_lock()")

    # Web UI /api/... route parity with web_server.py.
    html_path = root / "web" / "dashboard.html"
    ws_src = (root / "herdr_fleet" / "web_server.py").read_text(encoding="utf-8")
    if html_path.is_file():
        html = html_path.read_text(encoding="utf-8")
        ui_routes = sorted(set(re.findall(r"['\"](/api/[a-zA-Z0-9_/-]+)['\"]", html)))
        srv_matches = re.findall(r'path == "(/api/[^"]+)"|path\.startswith\("(/api/[^"]+)"', ws_src)
        srv_routes = {a or b for a, b in srv_matches}
        for route in ui_routes:
            if route not in srv_routes and not any(route.startswith(s) for s in srv_routes):
                errors.append(f"web/dashboard.html: calls unknown API route {route!r}")

    return errors


def check_web_and_code_hygiene(root: Path = ROOT) -> list[str]:
    """Enforce recurring-failure-mode lints: safe JSON bool parsing & no production assert statements."""
    errors: list[str] = []

    web_path = root / "herdr_fleet" / "web_server.py"
    web_src = web_path.read_text(encoding="utf-8")
    web_tree = ast.parse(web_src, filename=str(web_path))
    for node in ast.walk(web_tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "bool"
            and node.args
            and isinstance(node.args[0], ast.Call)
            and isinstance(node.args[0].func, ast.Attribute)
            and node.args[0].func.attr == "get"
            and isinstance(node.args[0].func.value, ast.Name)
            and node.args[0].func.value.id == "body"
        ):
            errors.append(
                f"herdr_fleet/web_server.py:{node.lineno}: use _parse_bool_field(body, ...) instead of bool(body.get(...))"
            )

    for path in _iter_python_files(root / "herdr_fleet"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Assert):
                errors.append(
                    f"{path.relative_to(root)}:{node.lineno}: do not use 'assert' in production code; raise explicit errors"
                )

    return errors


def check_doc_hygiene(root: Path = ROOT) -> list[str]:
    """Enforce agent-facing doc byte budgets, no stale tokens, and install.sh skill directory parity."""
    errors: list[str] = []
    budgets = {
        "AGENTS.md": MAX_AGENTS_MD_BYTES,
        "README.md": MAX_README_MD_BYTES,
    }
    for name, limit in budgets.items():
        doc_path = root / name
        if not doc_path.is_file():
            continue
        raw = doc_path.read_bytes()
        if len(raw) > limit:
            errors.append(f"{name}: {len(raw)} bytes exceeds context budget ({limit} bytes)")
        text = raw.decode("utf-8")
        for token in STALE_DOC_TOKENS:
            if token in text:
                errors.append(f"{name}: contains stale reference {token!r}")

    prompts_path = root / "herdr_fleet" / "prompts.py"
    if prompts_path.is_file():
        p_text = prompts_path.read_text(encoding="utf-8")
        for token in STALE_DOC_TOKENS:
            if token in p_text:
                errors.append(f"herdr_fleet/prompts.py: contains stale reference {token!r}")

    install_sh = root / "scripts" / "install.sh"
    if install_sh.is_file():
        sh_text = install_sh.read_text(encoding="utf-8")
        m = re.search(r"for skill_name in ([^;]+); do", sh_text)
        if m:
            listed = m.group(1).strip().split()
            for skill_name in listed:
                if not (root / "skills" / skill_name / "SKILL.md").is_file():
                    errors.append(
                        f"scripts/install.sh: references missing skill skills/{skill_name}/SKILL.md"
                    )
    return errors


def run_lints(root: Path = ROOT, *, check_docs: bool = True) -> list[str]:
    errors: list[str] = []
    errors.extend(check_stdlib_only(root))
    errors.extend(check_env_centralization(root))
    errors.extend(check_config_templates_and_refs(root))
    errors.extend(check_security_boundaries(root))
    errors.extend(check_orchestrator_and_ui_invariants(root))
    errors.extend(check_web_and_code_hygiene(root))
    if check_docs:
        errors.extend(check_doc_hygiene(root))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run D-fleet static invariant lints and tests.")
    parser.add_argument("--all", action="store_true", help="Run static lints and full unittest suite.")
    parser.add_argument("--no-doc-budget", action="store_true", help="Skip doc byte-budget checks.")
    args = parser.parse_args(argv)

    errors = run_lints(ROOT, check_docs=not args.no_doc_budget)
    if errors:
        for err in errors:
            print(f"[LINT FAIL] {err}", file=sys.stderr)
        return 1
    print("[LINT OK] all static invariant checks passed")

    if args.all:
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
            cwd=str(ROOT),
            check=False,
        )
        return proc.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
