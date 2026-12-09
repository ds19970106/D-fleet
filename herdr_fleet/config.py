"""Configuration loader and defaults for herdr-fleet."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import os
import tomllib

from .resources import GuardThresholds

DEFAULT_CONFIG_PATH = Path(
    os.environ.get("HERDR_FLEET_CONFIG", Path.home() / ".config" / "herdr-fleet" / "config.toml")
)
DEFAULT_STATE_DIR = Path(
    os.environ.get("HERDR_FLEET_STATE_DIR", Path.home() / ".local" / "state" / "herdr-fleet")
)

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
poll_interval_sec = 5
auto_merge_integration = true
auto_dispatch_on_report = true
auto_close_done_agent = true
auto_cleanup_done_worktree = true

[guard]
# macOS 动态资源准入红线（防止疯狂 Swap 卡死或触发 OOM 误杀 Herdr）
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
max_concurrent = 20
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
max_concurrent = 40
cooldown_sec = 300
priority = 10

# 模型档位：按任务复杂度路由；支持同档位多凭证池均衡 (balance_with)、冷却降级 (fallback_profiles) 与空闲兜底 (spillover_from)
[profiles.architect]
label = "arch-pro"
kind = "agy"
tier = "hard-think"
auth_pool = "primary-cli"
args = ["--model", "gemini-2.5-pro", "--dangerously-skip-permissions"]
max_concurrent = 20
fallback_profiles = ["think-pro", "think-pro-api"]
spillover_from = ["fast-exec", "architect-fast"]
description = "高难度架构设计、跨仓协议、复杂疑难排查与最终核心验收"

[profiles.architect-fast]
label = "arch-fast"
kind = "agy"
tier = "think"
auth_pool = "primary-cli"
args = ["--model", "gemini-2.5-flash", "--dangerously-skip-permissions"]
max_concurrent = 20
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
max_concurrent = 40
spillover_from = []
description = "纯执行、明确规格编码、单测与批量改动"

[profiles.fast-exec.env]
CODEX_HOME = "~/.codex-fast"
"""


@dataclass
class RepoConfig:
    name: str
    path: Path
    default_base: str = "main"
    agents_md: str = ""
    repo_check_cmd: str = ""
    build_hint: str = ""
    env: dict[str, str] = field(default_factory=dict)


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


@dataclass
class FleetConfig:
    max_active_agents: int = 100
    max_planners: int = 6
    worktree_root: Path = Path("~/.herdr/worktrees/fleet").expanduser()
    coordinator_agent_name: str = "fleet-coord"
    coordinator_profile: str = "architect"
    planner_profile: str = "architect"
    simple_planner_profile: str = "think-pro"
    poll_interval_sec: int = 5
    auto_merge_integration: bool = True
    auto_dispatch_on_report: bool = True
    auto_close_done_agent: bool = True
    auto_cleanup_done_worktree: bool = True
    guard: GuardThresholds = field(default_factory=GuardThresholds)
    repos: dict[str, RepoConfig] = field(default_factory=dict)
    auth_pools: dict[str, AuthPoolConfig] = field(default_factory=dict)
    profiles: dict[str, ProfileConfig] = field(default_factory=dict)
    state_dir: Path = DEFAULT_STATE_DIR
    config_path: Path = DEFAULT_CONFIG_PATH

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


def ensure_default_config(config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    if not config_path.exists():
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(DEFAULT_CONFIG_TOML, encoding="utf-8")
    return config_path


def _expand_tilde_path(value: str) -> str:
    if value == "~" or value.startswith("~/"):
        return os.path.expanduser(value)
    return value


def _expand_env_map(raw_env: dict[object, object] | None) -> dict[str, str]:
    expanded: dict[str, str] = {}
    for k, v in (raw_env or {}).items():
        expanded[str(k)] = _expand_tilde_path(str(v))
    return expanded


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
        raw_agents_md = str(sec.get("agents_md", ""))
        agents_md = os.path.expanduser(raw_agents_md) if raw_agents_md else ""
        repos[name] = RepoConfig(
            name=name,
            path=Path(sec["path"]).expanduser(),
            default_base=str(sec.get("default_base", "main")),
            agents_md=agents_md,
            repo_check_cmd=str(sec.get("repo_check_cmd", "")),
            build_hint=str(sec.get("build_hint", "")),
            env=_expand_env_map(sec.get("env")),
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
            env=_expand_env_map(sec.get("env")),
            spillover_from=[str(x) for x in (sec.get("spillover_from") or [])],
            tier=str(sec.get("tier", "")),
            auth_pool=str(sec.get("auth_pool", "")),
            balance_with=[str(x) for x in (sec.get("balance_with") or [])],
            balance_strategy=str(sec.get("balance_strategy", "account_first")),
            fallback_profiles=[str(x) for x in (sec.get("fallback_profiles") or [])],
            weight=max(1, int(sec.get("weight", 1))),
            description=str(sec.get("description", "")),
        )

    guard_sec = raw.get("guard", {})
    guard = GuardThresholds(
        enabled=bool(guard_sec.get("enabled", True)),
        min_free_mem_pct=int(guard_sec.get("min_free_mem_pct", 15)),
        min_free_disk_gb=float(guard_sec.get("min_free_disk_gb", 20.0)),
        max_load_per_core=float(guard_sec.get("max_load_per_core", 3.5)),
    )

    return FleetConfig(
        max_active_agents=int(fleet_sec.get("max_active_agents", 100)),
        max_planners=int(fleet_sec.get("max_planners", 6)),
        worktree_root=Path(
            fleet_sec.get("worktree_root", "~/.herdr/worktrees/fleet")
        ).expanduser(),
        coordinator_agent_name=str(fleet_sec.get("coordinator_agent_name", "fleet-coord")),
        coordinator_profile=str(fleet_sec.get("coordinator_profile", "architect")),
        planner_profile=str(fleet_sec.get("planner_profile", "architect")),
        simple_planner_profile=str(fleet_sec.get("simple_planner_profile", "think-pro")),
        poll_interval_sec=int(fleet_sec.get("poll_interval_sec", 5)),
        auto_merge_integration=bool(fleet_sec.get("auto_merge_integration", True)),
        auto_dispatch_on_report=bool(fleet_sec.get("auto_dispatch_on_report", True)),
        auto_close_done_agent=bool(fleet_sec.get("auto_close_done_agent", True)),
        auto_cleanup_done_worktree=bool(fleet_sec.get("auto_cleanup_done_worktree", True)),
        guard=guard,
        repos=repos,
        auth_pools=auth_pools,
        profiles=profiles,
        state_dir=st_dir,
        config_path=cfg_path,
    )
