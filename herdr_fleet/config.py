"""Configuration loader and defaults for herdr-fleet."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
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
    reviewer_profile: str = "architect-fast"
    poll_interval_sec: int = 5
    auto_merge_integration: bool = True
    auto_dispatch_on_report: bool = True
    auto_close_done_agent: bool = True
    auto_cleanup_done_worktree: bool = True
    auto_review_test_plan: bool = True
    guard: GuardThresholds = field(default_factory=GuardThresholds)
    repos: dict[str, RepoConfig] = field(default_factory=dict)
    auth_pools: dict[str, AuthPoolConfig] = field(default_factory=dict)
    profiles: dict[str, ProfileConfig] = field(default_factory=dict)
    state_dir: Path = DEFAULT_STATE_DIR
    config_path: Path = DEFAULT_CONFIG_PATH
    contexts_dir_override: Path | None = None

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

    raw_ctx_dir = str(fleet_sec.get("contexts_dir") or "").strip()
    contexts_dir_override = Path(raw_ctx_dir).expanduser() if raw_ctx_dir else None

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
        reviewer_profile=str(fleet_sec.get("reviewer_profile", "architect-fast")),
        poll_interval_sec=int(fleet_sec.get("poll_interval_sec", 5)),
        auto_merge_integration=bool(fleet_sec.get("auto_merge_integration", True)),
        auto_dispatch_on_report=bool(fleet_sec.get("auto_dispatch_on_report", True)),
        auto_close_done_agent=bool(fleet_sec.get("auto_close_done_agent", True)),
        auto_cleanup_done_worktree=bool(fleet_sec.get("auto_cleanup_done_worktree", True)),
        auto_review_test_plan=bool(fleet_sec.get("auto_review_test_plan", True)),
        guard=guard,
        repos=repos,
        auth_pools=auth_pools,
        profiles=profiles,
        state_dir=st_dir,
        config_path=cfg_path,
        contexts_dir_override=contexts_dir_override,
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
    if repo.env:
        lines.append("\n")
        lines.append(f"[repos.{k}.env]\n")
        for ek, ev in repo.env.items():
            lines.append(f"{_format_toml_key(ek)} = {json.dumps(str(ev), ensure_ascii=False)}\n")
    lines.append("\n")
    return "".join(lines)


def _write_validated_config(cfg: FleetConfig, new_text: str) -> None:
    tomllib.loads(new_text)
    cfg.config_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = cfg.config_path.with_suffix(".toml.tmp")
    tmp_path.write_text(new_text, encoding="utf-8")
    tmp_path.replace(cfg.config_path)
    fresh = load_config(cfg.config_path, cfg.state_dir)
    cfg.repos = fresh.repos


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

    clean_env = {str(k).strip(): str(v) for k, v in (env or {}).items() if str(k).strip()}
    repo_obj = RepoConfig(
        name=clean_name,
        path=Path(clean_path).expanduser(),
        default_base=str(default_base or "main").strip() or "main",
        agents_md=str(agents_md or "").strip(),
        repo_check_cmd=str(repo_check_cmd or "").strip(),
        build_hint=str(build_hint or "").strip(),
        env=clean_env,
    )

    ensure_default_config(cfg.config_path)
    raw = cfg.config_path.read_text(encoding="utf-8")
    blocks = _parse_toml_blocks(raw)

    old_name = str(original_name or "").strip()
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
