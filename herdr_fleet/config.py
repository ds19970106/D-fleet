"""Configuration loader and defaults for herdr-fleet."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import InitVar, dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile
import json
import os
import re
import tomllib

from .resources import GuardThresholds

DEFAULT_CONFIG_PATH = Path(
    os.environ.get("HERDR_FLEET_CONFIG", Path.home() / ".config" / "herdr-fleet" / "config.toml")
)
DEFAULT_STATE_DIR = Path(
    os.environ.get("HERDR_FLEET_STATE_DIR", Path.home() / ".local" / "state" / "herdr-fleet")
)


def get_pool_slot_env() -> str:
    """Return optional HERDR_FLEET_POOL_SLOT override centralized in config.py."""
    return os.environ.get("HERDR_FLEET_POOL_SLOT", "").strip()


def get_hmh_bin_env() -> str:
    """Return optional HMH_BIN override centralized in config.py."""
    return os.environ.get("HMH_BIN", "").strip()


DEFAULT_CONFIG_TOML = """\
# herdr-fleet configuration
# 修改模型名称、并发上限或仓库配置后立即生效。

[fleet]
# 逻辑并发上限默认放开至 100，配合下方 [guard] 动态水位守卫：
# 能跑就持续加并发；一旦本机内存/磁盘/负载触达红线自动阻塞等待，恢复后立刻继续放行。
max_active_agents = 100
max_planners = 6
worktree_root = "~/.herdr/worktrees/fleet"
coordinator_agent_name = "fleet-coord"
coordinator_profile = "architect"
planner_profile = "architect"
simple_planner_profile = "think-pro"
reviewer_profile = "architect-fast"
qa_profile = "architect"
poll_interval_sec = 5
auto_merge_integration = true
auto_dispatch_on_report = true
auto_close_done_agent = true
auto_cleanup_done_worktree = true
auto_review_test_plan = true
auto_qa_design = true

[guard]
# 动态资源准入红线（防止 Swap 卡死或触发 OOM）
enabled = true
min_free_mem_pct = 15
min_free_disk_gb = 20.0
max_load_per_core = 3.5

[repos.core-app]
path = "~/workspace/core-app"
default_base = "main"
agents_md = "~/workspace/core-app/AGENTS.md"
build_hint = "所有编译/单测建议通过 `herdr-fleet build-lock core-app -- <cmd>` 串行执行"

[repos.backend-svc]
path = "~/workspace/backend-svc"
default_base = "main"
agents_md = "~/workspace/backend-svc/AGENTS.md"
build_hint = "共享 CARGO_TARGET_DIR；所有 cargo build/test 请通过 `herdr-fleet build-lock backend-svc -- <cmd>` 串行执行"

[repos.backend-svc.env]
CARGO_TARGET_DIR = "~/workspace/backend-svc/target"

[repos.client-app]
path = "~/workspace/client-app"
default_base = "main"
build_hint = "如涉及打包/重构建请通过 `herdr-fleet build-lock client-app -- <cmd>` 串行执行"

# 凭证池：控制各账号/API 凭证的共享并发上限、触发 429/限额后的自动冷却时长与优先级
[auth_pools.primary-cli]
label = "Primary CLI"
max_concurrent = 40
cooldown_sec = 600
priority = 10

[auth_pools.codex-account]
label = "Codex Account"
max_concurrent = 6
cooldown_sec = 900
priority = 10

[auth_pools.openai-api]
label = "OpenAI API"
max_concurrent = 20
cooldown_sec = 300
priority = 20

[auth_pools.fast-api]
label = "Fast Exec API"
max_concurrent = 80
cooldown_sec = 300
priority = 10

# 模型档位：按任务复杂度路由；支持同档位多凭证池均衡 (balance_with)、冷却降级 (fallback_profiles) 与空闲兜底 (spillover_from)
[profiles.architect]
label = "arch-pro"
kind = "agy"
tier = "hard-think"
auth_pool = "primary-cli"
args = ["--model", "gemini-2.5-pro", "--dangerously-skip-permissions"]
max_concurrent = 40
fallback_profiles = ["think-pro", "think-pro-api"]
spillover_from = ["fast-exec", "architect-fast"]
description = "高难度架构设计、跨仓协议、复杂疑难排查与最终核心验收"

[profiles.architect-fast]
label = "arch-fast"
kind = "agy"
tier = "think"
auth_pool = "primary-cli"
args = ["--model", "gemini-2.5-flash", "--dangerously-skip-permissions"]
max_concurrent = 40
fallback_profiles = ["think-lite", "think-lite-api"]
spillover_from = ["fast-exec"]
description = "轻量快速思考与方案梳理"

[profiles.think-pro]
label = "codex-pro"
kind = "codex"
tier = "think"
auth_pool = "codex-account"
args = ["-m", "o3", "-c", "model_reasoning_effort=high", "--dangerously-bypass-approvals-and-sandbox"]
max_concurrent = 4
weight = 1
balance_with = ["think-pro-api"]
balance_strategy = "least_loaded"
fallback_profiles = ["think-pro-api", "architect"]
spillover_from = ["think-lite"]
description = "中-高难度单仓方案设计、代码审计与轻中度规划（账号池，自动与 API 均衡）"

[profiles.think-pro.env]
CODEX_HOME = "~/.codex"

[profiles.think-pro-api]
label = "codex-pro-api"
kind = "codex"
tier = "think"
auth_pool = "openai-api"
args = ["-m", "o3", "-c", "model_reasoning_effort=high", "--dangerously-bypass-approvals-and-sandbox"]
max_concurrent = 12
weight = 2
balance_with = ["think-pro"]
balance_strategy = "least_loaded"
fallback_profiles = ["think-pro", "architect"]
spillover_from = ["think-lite-api"]
description = "中-高难度单仓方案设计、代码审计与轻中度规划（OpenAI API 池，弹性承接均衡与限流兜底）"

[profiles.think-pro-api.env]
CODEX_HOME = "~/.codex-api"

[profiles.think-lite]
label = "codex-lite"
kind = "codex"
tier = "think"
auth_pool = "codex-account"
args = ["-m", "gpt-5-mini", "-c", "model_reasoning_effort=high", "--dangerously-bypass-approvals-and-sandbox"]
max_concurrent = 4
weight = 1
balance_with = ["think-lite-api"]
balance_strategy = "least_loaded"
fallback_profiles = ["think-lite-api", "think-pro", "architect-fast"]
spillover_from = []
description = "轻-中度思考、测试方案、文档梳理与常规分析（账号池，自动与 API 均衡）"

[profiles.think-lite.env]
CODEX_HOME = "~/.codex"

[profiles.think-lite-api]
label = "codex-lite-api"
kind = "codex"
tier = "think"
auth_pool = "openai-api"
args = ["-m", "gpt-5-mini", "-c", "model_reasoning_effort=high", "--dangerously-bypass-approvals-and-sandbox"]
max_concurrent = 12
weight = 2
balance_with = ["think-lite"]
balance_strategy = "least_loaded"
fallback_profiles = ["think-lite", "think-pro-api", "architect-fast"]
spillover_from = []
description = "轻-中度思考、测试方案、文档梳理与常规分析（OpenAI API 池，弹性承接均衡与限流兜底）"

[profiles.think-lite-api.env]
CODEX_HOME = "~/.codex-api"

[profiles.fast-exec]
label = "fast-exec"
kind = "codex"
tier = "exec"
auth_pool = "fast-api"
args = ["-m", "deepseek-chat", "--dangerously-bypass-approvals-and-sandbox"]
max_concurrent = 80
spillover_from = []
description = "纯执行、明确规格编码、单测与批量改动"

[profiles.fast-exec.env]
CODEX_HOME = "~/.codex-fast"
"""

VALID_POOL_OVERFLOW_MODES = ("wait", "ephemeral_cow")


@dataclass
class RepoConfig:
    name: str
    path: Path
    default_base: str = "main"
    agents_md: str = ""
    repo_check_cmd: str = ""
    build_hint: str = ""
    env: dict[str, str] = field(default_factory=dict)
    init_submodules: bool = False
    seed_source: str = ""
    seed_copy_cow: list[str] = field(default_factory=list)
    seed_symlinks: list[str] = field(default_factory=list)
    pool_size: int = 0
    pool_overflow: str = "wait"
    pool_preserve: list[str] = field(default_factory=list)


@dataclass
class AuthPoolConfig:
    name: str
    label: str
    max_concurrent: int = 40
    cooldown_sec: int = 900
    priority: int = 10


@dataclass
class ProfileConfig:
    name: str
    label: str
    kind: str  # "agy" | "codex" | any herdr supported kind
    args: list[str] = field(default_factory=list)
    max_concurrent: int = 40
    env: dict[str, str] = field(default_factory=dict)
    spillover_from: list[str] = field(default_factory=list)
    tier: str = ""  # "hard-think" | "think" | "exec"
    auth_pool: str = ""
    balance_with: list[str] = field(default_factory=list)
    balance_strategy: str = "account_first"  # "least_loaded" | "account_first" | "round_robin"
    fallback_profiles: list[str] = field(default_factory=list)
    weight: int = 1
    description: str = ""
    thinking_level: str = ""


_GEMINI_LEVELS = {
    "gemini-4-neon": ("low", "medium", "high", "xhigh"),
    "gemini-4-carbon": ("low", "medium", "high"),
}
_PI_LEVELS = ("off", "minimal", "low", "medium", "high", "xhigh", "max")


def _profile_arg_values(args: list[str], flags: tuple[str, ...]) -> Iterator[tuple[int, int, str, str]]:
    """Yield (start, stop, flag, value) for split and equals-form options."""
    i = 0
    while i < len(args) and args[i] != "--":
        flag, sep, value = args[i].partition("=")
        if flag in flags:
            if sep:
                yield i, i + 1, flag, value
            elif i + 1 < len(args) and not args[i + 1].startswith("-"):
                yield i, i + 2, flag, args[i + 1]
                i += 1
        i += 1


def _last_arg_value(args: list[str], flags: tuple[str, ...]) -> str:
    result = ""
    for _, _, _, value in _profile_arg_values(args, flags):
        result = value
    return result


def _gemini_family(model: str) -> str:
    family, _, suffix = model.rpartition("-")
    if model in _GEMINI_LEVELS:
        return model
    return family if suffix in _GEMINI_LEVELS.get(family, ()) else ""


def _pi_model_without_thinking(model: str) -> str:
    base, _, suffix = model.rpartition(":")
    return base if suffix in _PI_LEVELS else model


def _is_pi_openrouter_deepseek_flash(args: list[str]) -> bool:
    model = _pi_model_without_thinking(_last_arg_value(args, ("--model",)).strip()).lower()
    provider = _last_arg_value(args, ("--provider",)).lower()
    # Pi can resolve the unqualified deepseek/ model ID through multiple providers.
    if not provider and model.startswith("openrouter/"):
        provider = "openrouter"
    return provider == "openrouter" and model.removeprefix("openrouter/") in (
        "deepseek-v4.1-flash", "deepseek/deepseek-v4.1-flash", "deepseek/deepseek-v4.1-flash:batch",
    )


def thinking_level_options(profile: ProfileConfig) -> list[str]:
    """Ordered choices for a new session, using only the loaded profile."""
    model = _last_arg_value(profile.args, ("--model", "-m"))
    if profile.kind == "agy":
        return list(_GEMINI_LEVELS.get(_gemini_family(model), ("none", "low", "medium", "high", "xhigh", "max")))
    if profile.kind not in ("codex", "pi"):
        return []
    if profile.kind == "pi" and _is_pi_openrouter_deepseek_flash(profile.args):
        # Pi's OpenRouter declaration disables minimal, medium, and xhigh.
        return ["off", "low", "high", "max"]
    slug = model.rsplit("/", 1)[-1].split(":", 1)[0]
    if slug in ("gpt-6.2-astra", "gpt-6.2-sol"):
        if profile.kind == "codex":
            return ["low", "medium", "high", "xhigh", "max", "ultra"]
        # The Lumina Pi model declaration clamps requests above high.
        provider = model.partition("/")[0] if "/" in model else _last_arg_value(profile.args, ("--provider",))
        if provider == "lumina":
            return ["low", "medium", "high"]
        return ["low", "medium", "high", "xhigh", "max"]
    if slug == "deepseek-v4.1-flash":
        return ["low", "medium", "high", "max"]
    if profile.kind == "pi":
        return list(_PI_LEVELS)
    return ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"]


def _effort_args(profile: ProfileConfig) -> Iterator[tuple[int, int, str]]:
    flags = {"codex": ("-c", "--config"), "agy": ("--effort",), "pi": ("--thinking",)}
    for start, stop, _, value in _profile_arg_values(profile.args, flags.get(profile.kind, ())):
        if profile.kind == "codex":
            key, sep, value = value.partition("=")
            if not sep or key.strip() != "model_reasoning_effort":
                continue
            value = value.strip().strip("\"'")
        yield start, stop, value


def inherited_thinking_level(profile: ProfileConfig) -> str:
    """Return the level named by the profile's original args, or empty for client default."""
    model = _last_arg_value(profile.args, ("--model", "-m"))
    level = ""
    for _, _, value in _effort_args(profile):
        level = value
    family = _gemini_family(model)
    if profile.kind == "agy" and family and model != family:
        suffix = model.removeprefix(family + "-")
        return suffix if not level or level == suffix else ""
    _, sep, suffix = model.rpartition(":")
    if not level and profile.kind == "pi" and sep and suffix in _PI_LEVELS:
        return suffix
    return level


def _validate_thinking_level(profile: ProfileConfig) -> None:
    level = profile.thinking_level
    if not isinstance(level, str) or (level and level not in thinking_level_options(profile)):
        raise ValueError(f"Unsupported thinking_level {level!r} for profile {profile.name!r}")


def profile_args_with_thinking_level(profile: ProfileConfig) -> list[str]:
    args = list(profile.args)
    level = profile.thinking_level
    if not level:
        return args
    _validate_thinking_level(profile)
    for start, stop, _ in reversed(list(_effort_args(profile))):
        del args[start:stop]
    if profile.kind == "agy":
        # agy rejects a suffixed model paired with a conflicting --effort.
        models = list(_profile_arg_values(args, ("--model",)))
        if models:
            start, stop, flag, model = models[-1]
            family = _gemini_family(model)
            if family:
                selected = f"{family}-{level}"
                args[stop - 1] = selected if stop - start == 2 else f"{flag}={selected}"
        override = ["--effort", level]
    elif profile.kind == "pi":
        # Pi requires split provider/model flags when launching this override.
        split_equals = _is_pi_openrouter_deepseek_flash(args)
        flags = ("--model", "--provider") if split_equals else ("--model",)
        for start, stop, flag, value in reversed(list(_profile_arg_values(args, flags))):
            effective = _pi_model_without_thinking(value) if flag == "--model" else value
            if effective != value or (split_equals and stop - start == 1):
                args[start:stop] = [flag, effective]
        override = ["--thinking", level]
    else:
        override = ["-c", f"model_reasoning_effort={level}"]
    end = args.index("--") if "--" in args else len(args)
    args[end:end] = override
    return args


@dataclass
class FleetConfig:
    max_active_agents: int = 100
    max_planners: int = 6
    max_concurrent_builds: int = 2
    worktree_root: Path = Path.home() / ".herdr" / "worktrees" / "fleet"
    coordinator_agent_name: str = "fleet-coord"
    coordinator_profile: str = "architect"
    planner_profile: str = "architect"
    simple_planner_profile: str = "think-pro"
    reviewer_profile: str = "architect-fast"
    qa_profile: str = "architect"
    poll_interval_sec: int = 5
    auto_merge_integration: bool = True
    auto_dispatch_on_report: bool = True
    auto_close_done_agent: bool = True
    auto_cleanup_done_worktree: bool = True
    auto_review_test_plan: bool = True
    auto_qa_design: bool = True
    guard: GuardThresholds = field(default_factory=GuardThresholds)
    repos: dict[str, RepoConfig] = field(default_factory=dict)
    auth_pools: dict[str, AuthPoolConfig] = field(default_factory=dict)
    profiles: dict[str, ProfileConfig] = field(default_factory=dict)
    state_dir: Path = DEFAULT_STATE_DIR
    config_path: Path = DEFAULT_CONFIG_PATH
    contexts_dir_override: Path | None = None
    pool_root_override: Path | None = None
    pool_root: InitVar[Path | str | None] = None

    def __post_init__(self, pool_root: Path | str | None = None) -> None:
        if pool_root is not None and not isinstance(pool_root, property):
            if self.pool_root_override is None:
                self.pool_root_override = Path(pool_root).expanduser()

    @property
    def pool_root(self) -> Path:  # type: ignore[no-redef]
        if self.pool_root_override is not None:
            return self.pool_root_override
        return self.worktree_root.parent / "pool"

    @pool_root.setter
    def pool_root(self, value: Path | str | None) -> None:
        self.pool_root_override = Path(value).expanduser() if value is not None else None

    @property
    def contexts_dir(self) -> Path:
        if self.contexts_dir_override is not None:
            return self.contexts_dir_override
        return self.config_path.parent / "contexts"

    @property
    def db_path(self) -> Path:
        return self.state_dir / "fleet.db"

    @property
    def locks_dir(self) -> Path:
        return self.state_dir / "locks"

    @property
    def reports_dir(self) -> Path:
        return self.state_dir / "reports"

    @property
    def briefs_dir(self) -> Path:
        return self.state_dir / "briefs"

    @property
    def artifacts_dir(self) -> Path:
        return self.state_dir / "artifacts"

    @property
    def tasks_dir(self) -> Path:
        return self.state_dir / "tasks"

    @property
    def plans_dir(self) -> Path:
        return self.state_dir / "plans"

    @property
    def archives_dir(self) -> Path:
        return self.state_dir / "archives"


def ensure_default_config(config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    if not config_path.exists():
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(DEFAULT_CONFIG_TOML, encoding="utf-8")
    return config_path


def load_config(
    config_path: Path | None = None,
    state_dir: Path | None = None,
) -> FleetConfig:
    cfg_path = config_path or DEFAULT_CONFIG_PATH
    st_dir = state_dir or DEFAULT_STATE_DIR
    ensure_default_config(cfg_path)
    st_dir.mkdir(parents=True, exist_ok=True)

    with cfg_path.open("rb") as fh:
        raw = tomllib.load(fh)

    fleet_sec = raw.get("fleet", {})
    repos: dict[str, RepoConfig] = {}
    for name, sec in raw.get("repos", {}).items():
        raw_overflow = str(sec.get("pool_overflow", "wait") or "wait").strip().lower()
        if raw_overflow not in VALID_POOL_OVERFLOW_MODES:
            raw_overflow = "wait"
        repos[name] = RepoConfig(
            name=name,
            path=Path(sec["path"]).expanduser(),
            default_base=str(sec.get("default_base", "main")),
            agents_md=str(sec.get("agents_md", "")),
            repo_check_cmd=str(sec.get("repo_check_cmd", "")),
            build_hint=str(sec.get("build_hint", "")),
            env={str(k): str(v) for k, v in (sec.get("env") or {}).items()},
            init_submodules=bool(sec.get("init_submodules", False)),
            seed_source=str(sec.get("seed_source", "")).strip(),
            seed_copy_cow=[str(x).strip() for x in (sec.get("seed_copy_cow") or []) if str(x).strip()],
            seed_symlinks=[str(x).strip() for x in (sec.get("seed_symlinks") or []) if str(x).strip()],
            pool_size=max(0, int(sec.get("pool_size", 0) or 0)),
            pool_overflow=raw_overflow,
            pool_preserve=[str(x).strip() for x in (sec.get("pool_preserve") or []) if str(x).strip()],
        )

    auth_pools: dict[str, AuthPoolConfig] = {}
    for name, sec in raw.get("auth_pools", {}).items():
        auth_pools[name] = AuthPoolConfig(
            name=name,
            label=str(sec.get("label", name)),
            max_concurrent=int(sec.get("max_concurrent", 40)),
            cooldown_sec=int(sec.get("cooldown_sec", 900)),
            priority=int(sec.get("priority", 10)),
        )

    profiles: dict[str, ProfileConfig] = {}
    for name, sec in raw.get("profiles", {}).items():
        profiles[name] = ProfileConfig(
            name=name,
            label=str(sec.get("label", name)),
            kind=str(sec.get("kind", "agy")),
            args=[str(a) for a in (sec.get("args") or [])],
            max_concurrent=int(sec.get("max_concurrent", 40)),
            env={str(k): str(v) for k, v in (sec.get("env") or {}).items()},
            spillover_from=[str(x) for x in (sec.get("spillover_from") or [])],
            tier=str(sec.get("tier", "")),
            auth_pool=str(sec.get("auth_pool", "")),
            balance_with=[str(x) for x in (sec.get("balance_with") or [])],
            balance_strategy=str(sec.get("balance_strategy", "account_first")),
            fallback_profiles=[str(x) for x in (sec.get("fallback_profiles") or [])],
            weight=max(1, int(sec.get("weight", 1))),
            description=str(sec.get("description", "")),
            thinking_level=sec.get("thinking_level", ""),
        )
        _validate_thinking_level(profiles[name])

    guard_sec = raw.get("guard", {})
    guard = GuardThresholds(
        enabled=bool(guard_sec.get("enabled", True)),
        min_free_mem_pct=int(guard_sec.get("min_free_mem_pct", 15)),
        min_free_disk_gb=float(guard_sec.get("min_free_disk_gb", 20.0)),
        max_load_per_core=float(guard_sec.get("max_load_per_core", 3.5)),
    )

    raw_ctx_dir = str(fleet_sec.get("contexts_dir") or "").strip()
    contexts_dir_override = Path(raw_ctx_dir).expanduser() if raw_ctx_dir else None
    raw_pool_root = str(fleet_sec.get("pool_root") or "").strip()
    pool_root_override = Path(raw_pool_root).expanduser() if raw_pool_root else None

    return FleetConfig(
        max_active_agents=int(fleet_sec.get("max_active_agents", 100)),
        max_planners=int(fleet_sec.get("max_planners", 6)),
        max_concurrent_builds=max(0, int(fleet_sec.get("max_concurrent_builds", 2))),
        worktree_root=Path(
            fleet_sec.get("worktree_root", Path.home() / ".herdr" / "worktrees" / "fleet")
        ).expanduser(),
        coordinator_agent_name=str(fleet_sec.get("coordinator_agent_name", "fleet-coord")),
        coordinator_profile=str(fleet_sec.get("coordinator_profile", "architect")),
        planner_profile=str(fleet_sec.get("planner_profile", "architect")),
        simple_planner_profile=str(fleet_sec.get("simple_planner_profile", "think-pro")),
        reviewer_profile=str(fleet_sec.get("reviewer_profile", "architect-fast")),
        qa_profile=str(fleet_sec.get("qa_profile", "architect")).strip() or "architect",
        poll_interval_sec=int(fleet_sec.get("poll_interval_sec", 5)),
        auto_merge_integration=bool(fleet_sec.get("auto_merge_integration", True)),
        auto_dispatch_on_report=bool(fleet_sec.get("auto_dispatch_on_report", True)),
        auto_close_done_agent=bool(fleet_sec.get("auto_close_done_agent", True)),
        auto_cleanup_done_worktree=bool(fleet_sec.get("auto_cleanup_done_worktree", True)),
        auto_review_test_plan=bool(fleet_sec.get("auto_review_test_plan", True)),
        auto_qa_design=bool(fleet_sec.get("auto_qa_design", True)),
        guard=guard,
        repos=repos,
        auth_pools=auth_pools,
        profiles=profiles,
        state_dir=st_dir,
        config_path=cfg_path,
        contexts_dir_override=contexts_dir_override,
        pool_root_override=pool_root_override,
    )


_TOML_BARE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_TOML_SECTION_RE = re.compile(r"^\s*\[([^\[\]]+)\]\s*(?:#.*)?$")


def _format_toml_key(key: str) -> str:
    return key if _TOML_BARE_KEY_RE.match(key) else json.dumps(key, ensure_ascii=False)


def _split_toml_table_path(header: str) -> list[str]:
    """Parse a TOML table header like `repos.\"my.repo\".env` into path segments."""
    parts: list[str] = []
    cur: list[str] = []
    in_quote: str | None = None
    escaped = False
    for ch in header.strip():
        if escaped:
            cur.append(ch)
            escaped = False
            continue
        if in_quote:
            if ch == "\\" and in_quote == '"':
                escaped = True
            elif ch == in_quote:
                in_quote = None
            else:
                cur.append(ch)
        else:
            if ch in ('"', "'"):
                in_quote = ch
            elif ch == ".":
                seg = "".join(cur).strip()
                if seg:
                    parts.append(seg)
                cur = []
            else:
                cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_toml_blocks(text: str) -> list[tuple[list[str], list[str]]]:
    """Split TOML text into (table_path, lines) blocks preserving all comments and formatting."""
    blocks: list[tuple[list[str], list[str]]] = []
    cur_path: list[str] = []
    cur_lines: list[str] = []
    for line in text.splitlines(keepends=True):
        m = _TOML_SECTION_RE.match(line)
        if m:
            if cur_lines or cur_path:
                blocks.append((cur_path, cur_lines))
            cur_path = _split_toml_table_path(m.group(1))
            cur_lines = [line]
        else:
            cur_lines.append(line)
    if cur_lines or cur_path:
        blocks.append((cur_path, cur_lines))
    return blocks


def _render_repo_toml_block(repo: RepoConfig) -> str:
    k = _format_toml_key(repo.name)
    lines = [
        f"[repos.{k}]\n",
        f"path = {json.dumps(str(repo.path), ensure_ascii=False)}\n",
        f"default_base = {json.dumps(repo.default_base or 'main', ensure_ascii=False)}\n",
    ]
    if repo.agents_md:
        lines.append(f"agents_md = {json.dumps(repo.agents_md, ensure_ascii=False)}\n")
    if repo.repo_check_cmd:
        lines.append(f"repo_check_cmd = {json.dumps(repo.repo_check_cmd, ensure_ascii=False)}\n")
    if repo.build_hint:
        lines.append(f"build_hint = {json.dumps(repo.build_hint, ensure_ascii=False)}\n")
    if repo.init_submodules:
        lines.append("init_submodules = true\n")
    if repo.seed_source:
        lines.append(f"seed_source = {json.dumps(repo.seed_source, ensure_ascii=False)}\n")
    if repo.seed_copy_cow:
        lines.append(f"seed_copy_cow = {json.dumps(list(repo.seed_copy_cow), ensure_ascii=False)}\n")
    if repo.seed_symlinks:
        lines.append(f"seed_symlinks = {json.dumps(list(repo.seed_symlinks), ensure_ascii=False)}\n")
    if repo.pool_size > 0:
        lines.append(f"pool_size = {int(repo.pool_size)}\n")
    if repo.pool_size > 0 or (repo.pool_overflow and repo.pool_overflow != "wait"):
        lines.append(f"pool_overflow = {json.dumps(repo.pool_overflow or 'wait', ensure_ascii=False)}\n")
    if repo.pool_preserve:
        lines.append(f"pool_preserve = {json.dumps(list(repo.pool_preserve), ensure_ascii=False)}\n")
    if repo.env:
        lines.append("\n")
        lines.append(f"[repos.{k}.env]\n")
        for ek, ev in repo.env.items():
            lines.append(f"{_format_toml_key(ek)} = {json.dumps(str(ev), ensure_ascii=False)}\n")
    lines.append("\n")
    return "".join(lines)


def _write_validated_config(cfg: FleetConfig, new_text: str) -> None:
    cfg.config_path.parent.mkdir(parents=True, exist_ok=True)
    # Validate the final args and level together before publishing either change.
    with NamedTemporaryFile(dir=cfg.config_path.parent, delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        tmp_path.write_text(new_text, encoding="utf-8")
        fresh = load_config(tmp_path, cfg.state_dir)
        tmp_path.chmod(cfg.config_path.stat().st_mode & 0o777)
        tmp_path.replace(cfg.config_path)
    finally:
        tmp_path.unlink(missing_ok=True)
    cfg.repos = fresh.repos
    cfg.auth_pools = fresh.auth_pools
    cfg.profiles = fresh.profiles
    cfg.coordinator_profile = fresh.coordinator_profile
    cfg.planner_profile = fresh.planner_profile
    cfg.simple_planner_profile = fresh.simple_planner_profile
    cfg.reviewer_profile = fresh.reviewer_profile
    cfg.qa_profile = fresh.qa_profile
    cfg.max_active_agents = fresh.max_active_agents
    cfg.max_planners = fresh.max_planners
    cfg.max_concurrent_builds = fresh.max_concurrent_builds


def remove_repo_from_config(cfg: FleetConfig, repo_name: str) -> bool:
    """Remove `[repos.<repo_name>]` (and sub-tables like `.env`) from config.toml and hot-reload cfg.repos."""
    target = str(repo_name or "").strip()
    if not target:
        raise ValueError("Repo name is required")
    ensure_default_config(cfg.config_path)
    raw = cfg.config_path.read_text(encoding="utf-8")
    blocks = _parse_toml_blocks(raw)

    removed = False
    kept: list[str] = []
    for path, lines in blocks:
        if len(path) >= 2 and path[0] == "repos" and path[1] == target:
            removed = True
            continue
        kept.append("".join(lines))

    if not removed:
        return False

    new_text = re.sub(r"\n{3,}", "\n\n", "".join(kept)).rstrip() + "\n"
    _write_validated_config(cfg, new_text)
    return True


def upsert_repo_in_config(
    cfg: FleetConfig,
    *,
    name: str,
    path: str,
    default_base: str = "main",
    agents_md: str = "",
    repo_check_cmd: str = "",
    build_hint: str = "",
    env: dict[str, str] | None = None,
    original_name: str = "",
    init_submodules: bool | None = None,
    seed_source: str | None = None,
    seed_copy_cow: list[str] | None = None,
    seed_symlinks: list[str] | None = None,
    pool_size: int | None = None,
    pool_overflow: str | None = None,
    pool_preserve: list[str] | None = None,
) -> RepoConfig:
    """Add or update a `[repos.<name>]` section in config.toml and hot-reload cfg.repos."""
    clean_name = str(name or "").strip()
    if not clean_name:
        raise ValueError("Repo name is required")
    if clean_name.upper() == "CROSS":
        raise ValueError("'CROSS' is reserved for multi-repo tasks")
    if any(ch in clean_name for ch in ("\n", "\r", "[", "]")):
        raise ValueError(f"Invalid repo name: {clean_name!r}")

    clean_path = str(path or "").strip()
    if not clean_path:
        raise ValueError("Repo local path is required")

    old_name = str(original_name or "").strip()
    ensure_default_config(cfg.config_path)

    existing = cfg.repos.get(clean_name)
    if existing is None and old_name:
        existing = cfg.repos.get(old_name)
    if existing is None and cfg.config_path.exists():
        try:
            disk_repos = load_config(cfg.config_path, cfg.state_dir).repos
            existing = disk_repos.get(clean_name) or (disk_repos.get(old_name) if old_name else None)
        except Exception:
            existing = None

    if env is None:
        clean_env = dict(existing.env) if existing is not None else {}
    else:
        clean_env = {str(k).strip(): str(v) for k, v in env.items() if str(k).strip()}

    eff_init_submodules = (
        existing.init_submodules if (init_submodules is None and existing is not None) else bool(init_submodules)
    )
    eff_seed_source = (
        existing.seed_source
        if (seed_source is None and existing is not None)
        else str(seed_source or "").strip()
    )
    eff_seed_copy_cow = (
        list(existing.seed_copy_cow)
        if (seed_copy_cow is None and existing is not None)
        else [str(x).strip() for x in (seed_copy_cow or []) if str(x).strip()]
    )
    eff_seed_symlinks = (
        list(existing.seed_symlinks)
        if (seed_symlinks is None and existing is not None)
        else [str(x).strip() for x in (seed_symlinks or []) if str(x).strip()]
    )
    if pool_size is None:
        eff_pool_size = existing.pool_size if existing is not None else 0
    else:
        eff_pool_size = int(pool_size)
        if eff_pool_size < 0:
            raise ValueError(f"pool_size must be >= 0, got {eff_pool_size}")
    if pool_overflow is None:
        eff_pool_overflow = existing.pool_overflow if existing is not None else "wait"
    else:
        eff_pool_overflow = str(pool_overflow).strip().lower()
        if eff_pool_overflow not in VALID_POOL_OVERFLOW_MODES:
            raise ValueError(
                f"Invalid pool_overflow {pool_overflow!r}. Expected one of {VALID_POOL_OVERFLOW_MODES}"
            )
    eff_pool_preserve = (
        list(existing.pool_preserve)
        if (pool_preserve is None and existing is not None)
        else [str(x).strip() for x in (pool_preserve or []) if str(x).strip()]
    )

    repo_obj = RepoConfig(
        name=clean_name,
        path=Path(clean_path).expanduser(),
        default_base=str(default_base or "main").strip() or "main",
        agents_md=str(agents_md or "").strip(),
        repo_check_cmd=str(repo_check_cmd or "").strip(),
        build_hint=str(build_hint or "").strip(),
        env=clean_env,
        init_submodules=eff_init_submodules,
        seed_source=eff_seed_source,
        seed_copy_cow=eff_seed_copy_cow,
        seed_symlinks=eff_seed_symlinks,
        pool_size=eff_pool_size,
        pool_overflow=eff_pool_overflow,
        pool_preserve=eff_pool_preserve,
    )

    raw = cfg.config_path.read_text(encoding="utf-8")
    blocks = _parse_toml_blocks(raw)

    names_to_replace = {clean_name}
    if old_name:
        names_to_replace.add(old_name)

    new_block_text = _render_repo_toml_block(repo_obj)
    out_chunks: list[str] = []
    inserted = False
    last_repo_idx = -1

    for path_segs, lines in blocks:
        if len(path_segs) >= 2 and path_segs[0] == "repos" and path_segs[1] in names_to_replace:
            if not inserted:
                out_chunks.append(new_block_text)
                last_repo_idx = len(out_chunks) - 1
                inserted = True
            continue
        out_chunks.append("".join(lines))
        if len(path_segs) >= 2 and path_segs[0] == "repos":
            last_repo_idx = len(out_chunks) - 1

    if not inserted:
        if last_repo_idx >= 0:
            if not out_chunks[last_repo_idx].endswith("\n\n"):
                out_chunks[last_repo_idx] = out_chunks[last_repo_idx].rstrip("\n") + "\n\n"
            out_chunks.insert(last_repo_idx + 1, new_block_text)
        else:
            out_chunks.append("\n" + new_block_text)

    new_text = re.sub(r"\n{3,}", "\n\n", "".join(out_chunks)).rstrip() + "\n"
    _write_validated_config(cfg, new_text)
    return cfg.repos[clean_name]


VALID_BALANCE_STRATEGIES = ("least_loaded", "round_robin", "account_first")
VALID_PROFILE_TIERS = ("", "hard-think", "think", "exec")
EDITABLE_FLEET_ROLE_KEYS = (
    "coordinator_profile",
    "planner_profile",
    "simple_planner_profile",
    "reviewer_profile",
    "qa_profile",
)
_TOML_KV_LINE_RE = re.compile(r"^(\s*)([A-Za-z0-9_-]+)\s*=(.*)$")


def _format_toml_value(val: object) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return str(val)
    if isinstance(val, list):
        return json.dumps([str(x) for x in val], ensure_ascii=False)
    return json.dumps(str(val), ensure_ascii=False)


def _bracket_delta(text: str) -> int:
    """Count unbalanced square brackets outside strings/comments for multiline TOML arrays."""
    delta = 0
    in_quote: str | None = None
    escaped = False
    for ch in text:
        if escaped:
            escaped = False
            continue
        if in_quote:
            if ch == "\\" and in_quote == '"':
                escaped = True
            elif ch == in_quote:
                in_quote = None
            continue
        if ch == "#":
            break
        if ch in ('"', "'"):
            in_quote = ch
        elif ch == "[":
            delta += 1
        elif ch == "]":
            delta -= 1
    return delta


def _upsert_toml_kv_in_block(lines: list[str], updates: dict[str, object]) -> list[str]:
    """Update or insert key = value pairs inside a single TOML table block while preserving comments."""
    if not updates:
        return list(lines)
    pending = dict(updates)
    out: list[str] = []
    skip_bracket_depth = 0
    for idx, line in enumerate(lines):
        if skip_bracket_depth > 0:
            skip_bracket_depth += _bracket_delta(line)
            continue
        if idx == 0 and _TOML_SECTION_RE.match(line):
            out.append(line)
            continue
        m = _TOML_KV_LINE_RE.match(line)
        if m and m.group(2) in pending:
            key = m.group(2)
            val = pending.pop(key)
            indent = m.group(1)
            out.append(f"{indent}{key} = {_format_toml_value(val)}\n")
            depth = _bracket_delta(m.group(3))
            if depth > 0:
                skip_bracket_depth = depth
            continue
        out.append(line)

    if pending:
        # Insert missing keys before trailing blank lines
        insert_at = len(out)
        while insert_at > 1 and not out[insert_at - 1].strip():
            insert_at -= 1
        if insert_at > 0 and not out[insert_at - 1].endswith("\n"):
            out[insert_at - 1] = out[insert_at - 1] + "\n"
        extra = [f"{k} = {_format_toml_value(v)}\n" for k, v in pending.items()]
        out[insert_at:insert_at] = extra
    return out


def _clean_str_list(raw: object, *, exclude: str = "") -> list[str]:
    if isinstance(raw, str):
        items = [x.strip() for x in re.split(r"[\s,]+", raw) if x.strip()]
    elif isinstance(raw, (list, tuple)):
        items = [str(x).strip() for x in raw if str(x).strip()]
    else:
        items = []
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item == exclude or item in seen:
            continue
        seen.add(item)
        out.append(item)
    return out


def _coerce_nonneg_int(val: object, field_name: str, *, minimum: int = 0) -> int:
    if isinstance(val, bool):
        raise ValueError(f"{field_name} must be an integer >= {minimum}")
    try:
        num = int(val)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be an integer >= {minimum}") from exc
    if num < minimum:
        raise ValueError(f"{field_name} must be >= {minimum}, got {num}")
    return num


def update_models_config(
    cfg: FleetConfig,
    *,
    fleet_roles: dict[str, str] | None = None,
    auth_pools: dict[str, dict[str, object]] | list[dict[str, object]] | None = None,
    profiles: dict[str, dict[str, object]] | list[dict[str, object]] | None = None,
) -> dict[str, object]:
    """Update [fleet] role profiles, [auth_pools.*], and [profiles.*] in config.toml and hot-reload cfg."""
    ensure_default_config(cfg.config_path)
    raw = cfg.config_path.read_text(encoding="utf-8")
    blocks = _parse_toml_blocks(raw)

    # Normalize auth_pools updates into {name: updates_dict}
    pool_updates: dict[str, dict[str, object]] = {}
    if isinstance(auth_pools, list):
        pool_items = [(str(item.get("name") or item.get("pool") or "").strip(), item) for item in auth_pools if isinstance(item, dict)]
    elif isinstance(auth_pools, dict):
        pool_items = [(str(k).strip(), v) for k, v in auth_pools.items() if isinstance(v, dict)]
    else:
        pool_items = []

    for pname, pdata in pool_items:
        if not pname or any(ch in pname for ch in ("\n", "\r", "[", "]")):
            raise ValueError(f"Invalid auth_pool name: {pname!r}")
        upd: dict[str, object] = {}
        if "label" in pdata and pdata["label"] is not None:
            upd["label"] = str(pdata["label"]).strip() or pname
        if "max_concurrent" in pdata and pdata["max_concurrent"] is not None:
            upd["max_concurrent"] = _coerce_nonneg_int(pdata["max_concurrent"], f"auth_pools.{pname}.max_concurrent", minimum=0)
        if "cooldown_sec" in pdata and pdata["cooldown_sec"] is not None:
            upd["cooldown_sec"] = _coerce_nonneg_int(pdata["cooldown_sec"], f"auth_pools.{pname}.cooldown_sec", minimum=0)
        if "priority" in pdata and pdata["priority"] is not None:
            if isinstance(pdata["priority"], bool):
                raise ValueError(f"auth_pools.{pname}.priority must be an integer")
            try:
                upd["priority"] = int(pdata["priority"])  # type: ignore[arg-type]
            except (TypeError, ValueError) as exc:
                raise ValueError(f"auth_pools.{pname}.priority must be an integer") from exc
        if upd:
            pool_updates[pname] = upd

    # Normalize profiles updates into {name: updates_dict}
    profile_updates: dict[str, dict[str, object]] = {}
    if isinstance(profiles, list):
        prof_items = [(str(item.get("name") or "").strip(), item) for item in profiles if isinstance(item, dict)]
    elif isinstance(profiles, dict):
        prof_items = [(str(k).strip(), v) for k, v in profiles.items() if isinstance(v, dict)]
    else:
        prof_items = []

    known_pools = set(cfg.auth_pools.keys()) | set(pool_updates.keys())
    known_profiles = set(cfg.profiles.keys())

    for pr_name, pr_data in prof_items:
        if not pr_name or pr_name not in known_profiles:
            raise ValueError(f"Unknown model profile: {pr_name!r}")
        upd = {}
        if "label" in pr_data and pr_data["label"] is not None:
            lbl = str(pr_data["label"]).strip()
            if not lbl:
                raise ValueError(f"profiles.{pr_name}.label cannot be empty")
            upd["label"] = lbl
        if "tier" in pr_data and pr_data["tier"] is not None:
            tier = str(pr_data["tier"]).strip().lower()
            if tier not in VALID_PROFILE_TIERS:
                raise ValueError(f"Invalid tier for {pr_name!r}: {tier!r}. Expected one of {VALID_PROFILE_TIERS}")
            upd["tier"] = tier
        if "auth_pool" in pr_data and pr_data["auth_pool"] is not None:
            ap = str(pr_data["auth_pool"]).strip()
            if ap and ap not in known_pools:
                raise ValueError(f"Unknown auth_pool {ap!r} referenced by profile {pr_name!r}")
            upd["auth_pool"] = ap
        if "max_concurrent" in pr_data and pr_data["max_concurrent"] is not None:
            upd["max_concurrent"] = _coerce_nonneg_int(pr_data["max_concurrent"], f"profiles.{pr_name}.max_concurrent", minimum=0)
        if "weight" in pr_data and pr_data["weight"] is not None:
            upd["weight"] = _coerce_nonneg_int(pr_data["weight"], f"profiles.{pr_name}.weight", minimum=1)
        if "balance_strategy" in pr_data and pr_data["balance_strategy"] is not None:
            strat = str(pr_data["balance_strategy"]).strip().lower()
            if strat not in VALID_BALANCE_STRATEGIES:
                raise ValueError(
                    f"Invalid balance_strategy for {pr_name!r}: {strat!r}. Expected one of {VALID_BALANCE_STRATEGIES}"
                )
            upd["balance_strategy"] = strat
        for list_field in ("balance_with", "fallback_profiles", "spillover_from"):
            if list_field in pr_data and pr_data[list_field] is not None:
                cleaned = _clean_str_list(pr_data[list_field], exclude=pr_name)
                unknown_refs = [x for x in cleaned if x not in known_profiles]
                if unknown_refs:
                    raise ValueError(
                        f"Profile {pr_name!r} {list_field} references unknown profile(s): {', '.join(unknown_refs)}"
                    )
                upd[list_field] = cleaned
        if "description" in pr_data and pr_data["description"] is not None:
            upd["description"] = str(pr_data["description"]).strip()
        if "args" in pr_data and pr_data["args"] is not None:
            if not isinstance(pr_data["args"], list):
                raise ValueError(f"profiles.{pr_name}.args must be a list of strings")
            upd["args"] = [str(x) for x in pr_data["args"]]
        if "thinking_level" in pr_data:
            if not isinstance(pr_data["thinking_level"], str):
                raise ValueError(f"profiles.{pr_name}.thinking_level must be a string")
            upd["thinking_level"] = pr_data["thinking_level"]
        if upd:
            profile_updates[pr_name] = upd

    # Normalize fleet role updates
    role_updates: dict[str, object] = {}
    if isinstance(fleet_roles, dict):
        for rk, rv in fleet_roles.items():
            key = str(rk).strip()
            if key not in EDITABLE_FLEET_ROLE_KEYS:
                raise ValueError(f"Unsupported fleet role key: {key!r}")
            val = str(rv or "").strip()
            if not val:
                continue
            if val not in known_profiles:
                raise ValueError(f"Fleet role {key!r} references unknown profile: {val!r}")
            role_updates[key] = val

    # Apply updates across parsed TOML blocks
    seen_pools: set[str] = set()
    fleet_found = False
    out_chunks: list[str] = []
    last_pool_idx = -1

    for path_segs, lines in blocks:
        if path_segs == ["fleet"] and role_updates:
            fleet_found = True
            out_chunks.append("".join(_upsert_toml_kv_in_block(lines, role_updates)))
            continue
        if len(path_segs) == 2 and path_segs[0] == "auth_pools":
            pname = path_segs[1]
            if pname in pool_updates:
                seen_pools.add(pname)
                out_chunks.append("".join(_upsert_toml_kv_in_block(lines, pool_updates[pname])))
            else:
                out_chunks.append("".join(lines))
            last_pool_idx = len(out_chunks) - 1
            continue
        if len(path_segs) == 2 and path_segs[0] == "profiles":
            pr_name = path_segs[1]
            if pr_name in profile_updates:
                out_chunks.append("".join(_upsert_toml_kv_in_block(lines, profile_updates[pr_name])))
            else:
                out_chunks.append("".join(lines))
            continue
        out_chunks.append("".join(lines))

    # Append any newly declared auth_pools that were not yet in config.toml
    missing_pools = [p for p in pool_updates if p not in seen_pools]
    for pname in missing_pools:
        upd = pool_updates[pname]
        k = _format_toml_key(pname)
        blk_lines = [
            f"[auth_pools.{k}]\n",
            f"label = {_format_toml_value(upd.get('label', pname))}\n",
            f"max_concurrent = {_format_toml_value(upd.get('max_concurrent', 20))}\n",
            f"cooldown_sec = {_format_toml_value(upd.get('cooldown_sec', 600))}\n",
            f"priority = {_format_toml_value(upd.get('priority', 10))}\n\n",
        ]
        blk_text = "".join(blk_lines)
        if last_pool_idx >= 0:
            if not out_chunks[last_pool_idx].endswith("\n\n"):
                out_chunks[last_pool_idx] = out_chunks[last_pool_idx].rstrip("\n") + "\n\n"
            out_chunks.insert(last_pool_idx + 1, blk_text)
            last_pool_idx += 1
        else:
            out_chunks.append("\n" + blk_text)

    if role_updates and not fleet_found:
        blk = ["[fleet]\n", *(f"{k} = {_format_toml_value(v)}\n" for k, v in role_updates.items()), "\n"]
        out_chunks.insert(0, "".join(blk))

    new_text = re.sub(r"\n{3,}", "\n\n", "".join(out_chunks)).rstrip() + "\n"
    _write_validated_config(cfg, new_text)
    return {
        "fleet_roles": {
            "coordinator_profile": cfg.coordinator_profile,
            "planner_profile": cfg.planner_profile,
            "simple_planner_profile": cfg.simple_planner_profile,
            "reviewer_profile": cfg.reviewer_profile,
            "qa_profile": cfg.qa_profile,
        },
        "updated_pools": sorted(pool_updates.keys()),
        "updated_profiles": sorted(profile_updates.keys()),
    }
