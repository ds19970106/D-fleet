"""Hierarchical Context Hub (Global + Module guidelines) for herdr-fleet.

Contexts are stored as human-readable, AI-optimized Markdown files with a minimal
YAML-style frontmatter inside `~/.config/herdr-fleet/contexts/`.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from fnmatch import fnmatch
import json
from pathlib import Path
import re
from typing import Any


VALID_LAYERS = ("global", "module")
VALID_ROLES = ("planner", "worker", "qa")
VALID_INJECT_TARGETS = ("all", "both", "planner", "worker", "qa")


def _global_matches_repo(doc: ContextDoc, repo: str, *, is_cross: bool = False) -> bool:
    if not doc.repos:
        return True
    if is_cross or not repo:
        return True
    return repo in doc.repos

_SLUG_RE = re.compile(r"[^a-z0-9_-]+")


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sanitize_context_id(raw: str) -> str:
    s = str(raw or "").strip().lower()
    s = s.replace(" ", "-").replace("/", "-").replace(".", "-")
    s = _SLUG_RE.sub("-", s)
    s = re.sub(r"-{2,}", "-", s).strip("-_")
    return s[:64]


def _normalize_str_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        parts = re.split(r"[\n,，]+", raw)
        return [p.strip() for p in parts if p.strip()]
    if isinstance(raw, (list, tuple, set)):
        out: list[str] = []
        seen: set[str] = set()
        for item in raw:
            s = str(item or "").strip()
            if s and s not in seen:
                seen.add(s)
                out.append(s)
        return out
    return []


def parse_inject_targets(raw: Any, *, strict: bool = False) -> tuple[str, ...]:
    """Parse inject_to target specification into a canonical, deduplicated tuple of VALID_ROLES."""
    if raw is None or isinstance(raw, bool):
        if strict:
            raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
        return VALID_ROLES

    raw_tokens: list[str] = []
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            if strict:
                raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
            return VALID_ROLES
        if s.startswith("[") and s.endswith("]"):
            parsed_list: Any = None
            try:
                parsed_list = json.loads(s)
            except json.JSONDecodeError:
                parsed_list = None
            if isinstance(parsed_list, list):
                return parse_inject_targets(parsed_list, strict=strict)
            inner = s[1:-1].strip()
            if not inner:
                if strict:
                    raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
                return VALID_ROLES
            for part in re.split(r"[,，]+", inner):
                tok = part.strip().strip("\"'").strip()
                if tok:
                    raw_tokens.append(tok)
        else:
            for part in re.split(r"[,，]+", s):
                tok = part.strip()
                if tok:
                    raw_tokens.append(tok)
    elif isinstance(raw, (list, tuple, set)):
        for item in raw:
            if item is None or isinstance(item, (bool, dict, list, tuple, set)):
                if strict:
                    raise ValueError(f"Invalid inject_to item {item!r}. Expected one of {VALID_INJECT_TARGETS}")
                continue
            s_item = str(item).strip()
            if not s_item:
                if strict:
                    raise ValueError(f"Invalid empty inject_to item in {raw!r}")
                continue
            for part in re.split(r"[,，]+", s_item):
                tok = part.strip()
                if tok:
                    raw_tokens.append(tok)
    else:
        if strict:
            raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
        return VALID_ROLES

    if not raw_tokens:
        if strict:
            raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
        return VALID_ROLES

    role_set: set[str] = set()
    for tok in raw_tokens:
        low = tok.lower()
        if low in ("all", "both"):
            role_set.update(VALID_ROLES)
        elif low in VALID_ROLES:
            role_set.add(low)
        elif strict:
            raise ValueError(f"Invalid inject_to '{tok}'. Expected one of {VALID_INJECT_TARGETS}")

    if not role_set:
        if strict:
            raise ValueError(f"Invalid inject_to value {raw!r}. Expected one of {VALID_INJECT_TARGETS}")
        return VALID_ROLES

    return tuple(r for r in VALID_ROLES if r in role_set)


def normalize_inject_to(raw: Any, *, strict: bool = False) -> str:
    """Normalize inject_to into canonical string form while keeping exact 'both' backward-compatible."""
    if isinstance(raw, str) and raw.strip().lower() == "both":
        return "both"
    roles = parse_inject_targets(raw, strict=strict)
    if roles == VALID_ROLES:
        return "all"
    if len(roles) == 1:
        return roles[0]
    return ",".join(roles)


def matches_inject_role(inject_to: Any, role: str) -> bool:
    """Return True if the given role ('planner' | 'worker' | 'qa') matches inject_to."""
    target = str(role or "").strip().lower()
    if target == "reviewer":
        target = "qa"
    if not target:
        return False
    return target in parse_inject_targets(inject_to, strict=False)


@dataclass
class ContextDoc:
    id: str
    title: str
    layer: str = "module"  # "global" | "module"
    summary: str = ""
    repos: list[str] = field(default_factory=list)
    path_patterns: list[str] = field(default_factory=list)
    keywords: list[str] = field(default_factory=list)
    inject_to: str = "all"  # "all" | "both" | "planner" | "worker" | "qa" | comma-separated roles
    priority: int = 50  # lower runs/appears first
    enabled: bool = True
    content: str = ""
    updated_at: str = ""
    file_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["inject_roles"] = list(parse_inject_targets(self.inject_to, strict=False))
        return data


def _serialize_context_md(doc: ContextDoc) -> str:
    """Serialize ContextDoc into AI-optimized Markdown with JSON-compatible YAML frontmatter."""
    meta_lines = [
        "---",
        f"id: {json.dumps(doc.id, ensure_ascii=False)}",
        f"title: {json.dumps(doc.title, ensure_ascii=False)}",
        f"layer: {json.dumps(doc.layer, ensure_ascii=False)}",
        f"summary: {json.dumps(doc.summary, ensure_ascii=False)}",
        f"repos: {json.dumps(doc.repos, ensure_ascii=False)}",
        f"path_patterns: {json.dumps(doc.path_patterns, ensure_ascii=False)}",
        f"keywords: {json.dumps(doc.keywords, ensure_ascii=False)}",
        f"inject_to: {json.dumps(doc.inject_to, ensure_ascii=False)}",
        f"priority: {int(doc.priority)}",
        f"enabled: {'true' if doc.enabled else 'false'}",
        f"updated_at: {json.dumps(doc.updated_at or _utc_now(), ensure_ascii=False)}",
        "---",
        "",
    ]
    body = (doc.content or "").rstrip()
    return "\n".join(meta_lines) + (body + "\n" if body else "")


def _parse_frontmatter_value(raw_val: str) -> Any:
    val = raw_val.strip()
    if not val:
        return ""
    if val.lower() == "true":
        return True
    if val.lower() == "false":
        return False
    if re.fullmatch(r"-?\d+", val):
        try:
            return int(val)
        except ValueError:
            pass
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("[") and val.endswith("]")):
        try:
            return json.loads(val)
        except json.JSONDecodeError:
            pass
    if val.startswith("'") and val.endswith("'") and len(val) >= 2:
        return val[1:-1]
    return val


def _parse_context_md(path: Path) -> ContextDoc:
    text = path.read_text(encoding="utf-8")
    meta: dict[str, Any] = {}
    body = text
    if text.startswith("---\n") or text.startswith("---\r\n"):
        lines = text.splitlines()
        end_idx = None
        for idx in range(1, len(lines)):
            if lines[idx].strip() == "---":
                end_idx = idx
                break
        if end_idx is not None:
            for ln in lines[1:end_idx]:
                if ":" not in ln:
                    continue
                k, v = ln.split(":", 1)
                meta[k.strip()] = _parse_frontmatter_value(v)
            body = "\n".join(lines[end_idx + 1 :]).lstrip("\n")

    cid = sanitize_context_id(str(meta.get("id") or path.stem)) or path.stem
    layer = str(meta.get("layer") or "module").strip().lower()
    if layer not in VALID_LAYERS:
        layer = "module"
    raw_inject = meta.get("inject_to")
    if raw_inject is None or raw_inject == "":
        inject_to = "all"
    else:
        inject_to = normalize_inject_to(raw_inject, strict=False)
    try:
        priority = int(meta.get("priority", 50))
    except Exception:
        priority = 50
    enabled = bool(meta.get("enabled", True))
    return ContextDoc(
        id=cid,
        title=str(meta.get("title") or cid),
        layer=layer,
        summary=str(meta.get("summary") or ""),
        repos=_normalize_str_list(meta.get("repos")),
        path_patterns=_normalize_str_list(meta.get("path_patterns")),
        keywords=_normalize_str_list(meta.get("keywords")),
        inject_to=inject_to,
        priority=priority,
        enabled=enabled,
        content=body.rstrip(),
        updated_at=str(meta.get("updated_at") or ""),
        file_path=str(path),
    )


def default_starter_contexts() -> list[ContextDoc]:
    """Starter AI-optimized context templates for multi-repo architecture governance (pruned & scoped)."""
    now = _utc_now()
    sample_repos = ["core-app", "backend-svc", "client-app"]
    return [
        ContextDoc(
            id="global-principles",
            title="全局研发红线",
            layer="global",
            summary="所有任务与子 Agent 必守的顶层不可自动化判断准则：实码高于纲领、体验 P0、分层验收与任务级实盘红线、范围隔离与决策消歧。",
            repos=[],
            path_patterns=[],
            keywords=[],
            inject_to="all",
            priority=10,
            enabled=True,
            updated_at=now,
            content=(
                "- **反权威偏误（实码高于文档）**：若真实源码/部署配置与纲领冲突，以实码为准并在交付说明纲领滞后项。\n"
                "- **用户体验第一（感知缺陷 = P0）**：黑屏/卡死/流程中断/遮挡/假成功/异常不可恢复一票否决；单测全绿不代替用户可用。\n"
                "- **分层验收原则与任务级验收实盘红线**：单元子任务（`unit`）允许 `L1/L2` 与局部故障注入；任务级收口（`task_acceptance`/Integrator）必须实盘驱动真实进程/容器/客户端/协议全链路，严禁用 `LoopbackAdminStub`/`FakeContainerRuntime`/Mock/Stub/回环桩替代可实跑核心链路；**唯一隔离例外**仅限不可逆外部生产写副作用（测试表/`dry_run`/`external_write_isolation:*`）；**缺环境硬约束**——缺必要实盘环境严禁标 `done`，必须报 `blocked`。\n"
                "- **严格遵守范围边界与最小改动**：严守 `write_scope`，只做需求以内的事，不顺手重构无关逻辑，不提交临时脚本/日志；需越界时直接报 `blocked`（一句写清文件与原因）。\n"
                "- **自主决策，只问缺失上下文**：工程方案自主拍板，禁抛「A 还是 B」选择题；仅缺外部业务规则/归属/环境事实时精准上报缺失上下文。\n"
                "- **跨仓先定契约再并行**：跨仓联动先串行锁定协议/数据结构，再并行实现。\n"
            ),
        ),
        ContextDoc(
            id="project-architecture",
            title="多仓总体架构与运行环境纲领",
            layer="global",
            summary="示例多仓职责地图、控制面与隔离执行环境拓扑与跨仓硬约束（仅对声明的业务仓与 CROSS 注入）。",
            repos=sample_repos,
            path_patterns=[],
            keywords=[],
            inject_to="all",
            priority=12,
            enabled=True,
            updated_at=now,
            content=(
                "### 多仓职责地图（请按团队真实仓库替换）\n"
                "- `core-app`：核心框架/引擎与共享协议底座，负责核心数据结构、状态机与公共 SDK。\n"
                "- `backend-svc`：业务控制面服务与网关（鉴权、持久化、任务调度、隔离执行编排与管理诊断）。\n"
                "- `client-app`：跨平台前端/客户端工程，只消费后端已声明的版本化契约接口。\n\n"
                "### 拓扑与跨仓红线\n"
                "- **隔离执行边界**：控制面与隔离计算/沙箱环境职责分离，大对象直连对象存储不经 API 内存，测试与生产环境物理隔离。\n"
                "- **安全与演进红线**：密钥统一受保护封装且严禁日志/响应回显；生产缺失关键配置启动即 fail-closed；跨仓协议按版本同步演进，禁止 `_v2` 过渡壳。\n"
            ),
        ),
        ContextDoc(
            id="qa-test-framework",
            title="资深 QA 分层验收与决策消歧纲领",
            layer="global",
            summary="仅注入独立资深 QA Agent（与 Reviewer）：用户体验第一（P0）、分层验收与实盘门禁、资深 QA 5 步分析法与决策消歧铁律。",
            repos=[],
            path_patterns=[],
            keywords=[],
            inject_to="qa",
            priority=15,
            enabled=True,
            updated_at=now,
            content=(
                "### 一、分层验收与 P0 一票否决红线（任务级收口验收必须实盘，禁止模拟替代真实全链路）\n"
                "- **用户体验是第一红线**：用户可感知缺陷（黑屏/卡死/无响应/流程中断/遮挡/假成功/异常不可恢复）一票否决。\n"
                "- **单元子任务（`unit`）**：聚焦局部不变量与 `L1/L2`，不强凑重型 E2E。\n"
                "- **任务级收口（`task_acceptance`/Integrator/合并解冲突后的终态复测红线）**：必须实盘驱动真实进程/容器/客户端全链路，严禁用 `LoopbackAdminStub`/`FakeContainerRuntime`/回环桩替代可实跑核心链路；**唯一允许的外部副作用隔离白名单**仅限不可逆外部生产写（测试表/`dry_run`）；**缺环境 fail-closed**——严禁以 `INCONCLUSIVE`/诚实盲区放行，必须报 `blocked`；**自动化门禁**已在 `test-plan`/`qa-publish`/`test-review`/`report --status done` 生效。\n"
                "- **客户端消费面与最低真实度**：触及 UI/渲染/服务端下发前端可视化数据必达 **`L4`**（真渲染 + PNG 截图，禁 `--headless`/Dummy）；后端/多端主链路至少 **`L3`**；纯内部/CLI 走 **`L2/L3`** 集成回归。\n\n"
                "### 二、资深 QA 5 步分析法（`L0–L5` 与 6 维覆盖）\n"
                "1. 先立用户旅程（Task 级，含**反孤立态**用户可恢复出口）与系统不变量（一致性/幂等/权限隔离/资源不泄漏/失败不毁旧态）。\n"
                "2. 审跨边界风险与**数据全生命周期与 SRE 韧性必查**（写入→读取→GC 引用闭包、坏档自愈、滚动升级兼容）。\n"
                "3. **Mock 铁律**：Mock 不得抹掉待证伪风险。标尺：`L0` 静态/`L1` 单元桩/`L2` 单仓真进程无头/`L3` 多仓真二进制无头/`L4` 真可见渲染+PNG 截图/`L5` 真测试环境全栈。\n"
                "4. **6 维正交覆盖**：`happy` / `state` / `boundary` / `fault`（必含至少 1 条负向恢复）/ `lifecycle` / `ux_sec`。\n"
                "5. **反作弊与决策消歧铁律**：禁 `set`/`emit` 跳步或弱断言；E2E/视觉须附《测试真实度声明卡》并保留物证（禁 `rm -rf`）；工程方案自主拍板，仅缺失客观业务/环境事实时精准索要缺失上下文。\n"
            ),
        ),
        ContextDoc(
            id="backend-runtime",
            title="后端服务架构与隔离运行时边界",
            layer="module",
            summary="控制面服务与隔离执行沙箱职责、锁/超时红线与真实度边界。",
            repos=["backend-svc"],
            path_patterns=[],
            keywords=["backend-svc", "sandbox", "沙箱", "control-plane", "workqueue"],
            inject_to="both",
            priority=20,
            enabled=True,
            updated_at=now,
            content=(
                "- **控制面职责**：严守分层边界（`core -> db/provider -> service -> api`），外部网络调用不占 DB 长事务；内部管理接口禁止暴露至公网。\n"
                "- **隔离运行时 / 沙箱职责**：无状态计算节点按需启停并只读挂载所需数据，支持原地热更新与空闲自动回收。\n"
                "- **锁与性能红线**：严禁持业务互斥锁期间执行跨网探活或长耗时 I/O；探活须使用独立短超时与受限并发池。\n"
                "- **测试与安全核验**：本地内存桩/伪运行时严禁冒充真实容器或云端沙箱 `L5` 验收；沙箱出站与元数据访问隔离须实码核验。\n"
            ),
        ),
        ContextDoc(
            id="frontend-client",
            title="前端与客户端交互模块纲领",
            layer="module",
            summary="client-app 架构边界、主线程隔离、状态同步屏障与 L4 视觉红线。",
            repos=["client-app"],
            path_patterns=[],
            keywords=["client-app", "渲染", "遮罩", "断线重连", "客户端"],
            inject_to="both",
            priority=30,
            enabled=True,
            updated_at=now,
            content=(
                "- **契约与状态边界**：客户端只消费后端已声明的版本化契约接口；跨源 CDN/存储的 `401`/`403` 绝不误清主站登录态。\n"
                "- **线程与同步安全**：UI/渲染主线程与后台网络/异步线程严格隔离，经有序消息队列派发；资产同步遵循下载校验后再原子切换。\n"
                "- **L4 视觉红线**：涉及画面、热更、UI 布局/遮罩/断线提示，严禁仅凭 `--headless` 或手工注入事件宣称通过，须走 `L4` 真渲染采集关键状态 PNG 截图留证。\n"
            ),
        ),
        ContextDoc(
            id="core-engine",
            title="核心框架 / 引擎模块纲领",
            layer="module",
            summary="core-app 接口稳定性、构建锁与反假绿验证红线。",
            repos=["core-app"],
            path_patterns=[],
            keywords=["core-app", "sdk", "protocol", "构建锁", "热重载"],
            inject_to="both",
            priority=40,
            enabled=True,
            updated_at=now,
            content=(
                "- **核心底座边界**：保持公共协议、数据模型与状态机接口向后兼容，变更须同步更新契约与回归测试。\n"
                "- **构建锁与门禁**：严格遵守仓库根目录 `AGENTS.md` 与校验脚本；重型编译与测试必须通过 `herdr-fleet build-lock <REPO> -- <cmd>` 串行执行。\n"
                "- **反假绿红线**：涉及向客户端下发状态/渲染数据的改动，任务级验收须执行双端新鲜构建与真渲染视觉对照；冲突合入主干后须重跑终态复验。\n"
            ),
        ),
    ]


def ensure_default_contexts(contexts_dir: Path, *, seed_if_missing: bool = True) -> Path:
    if not contexts_dir.exists():
        contexts_dir.mkdir(parents=True, exist_ok=True)
        if seed_if_missing:
            for doc in default_starter_contexts():
                save_context(contexts_dir, doc)
    return contexts_dir


def _builtin_matches_existing(existing: ContextDoc, builtin: ContextDoc) -> bool:
    """Return True when an on-disk context is semantically identical to a builtin template."""
    try:
        existing_inject = normalize_inject_to(existing.inject_to, strict=True)
        builtin_inject = normalize_inject_to(builtin.inject_to, strict=True)
    except ValueError:
        return False
    return (
        existing.title.strip() == builtin.title.strip()
        and existing.layer == builtin.layer
        and existing.summary.strip() == builtin.summary.strip()
        and _normalize_str_list(existing.repos) == _normalize_str_list(builtin.repos)
        and _normalize_str_list(existing.path_patterns) == _normalize_str_list(builtin.path_patterns)
        and _normalize_str_list(existing.keywords) == _normalize_str_list(builtin.keywords)
        and existing_inject == builtin_inject
        and int(existing.priority) == int(builtin.priority)
        and bool(existing.enabled) == bool(builtin.enabled)
        and existing.content.rstrip() == builtin.content.rstrip()
    )


def sync_builtin_contexts(
    contexts_dir: Path,
    *,
    ids: list[str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Idempotently sync builtin context templates into ``contexts_dir``.

    By default only builtin templates with ``layer == "global"`` are synced. When
    ``ids`` is provided, only those builtin templates are targeted. Existing files
    that already match (ignoring ``updated_at``) are left untouched, and files not
    owned by the selected builtin IDs are never created, overwritten, or deleted.
    """
    base = Path(contexts_dir)
    builtin_docs = default_starter_contexts()
    builtin_by_id = {doc.id: doc for doc in builtin_docs}
    global_docs = [doc for doc in builtin_docs if doc.layer == "global"]

    if ids is None:
        targets = list(global_docs)
        synced_ids = [doc.id for doc in targets]
    else:
        raw_ids: list[Any]
        if isinstance(ids, str):
            raw_ids = [part for part in re.split(r"[,，]+", ids) if part.strip()]
        else:
            raw_ids = list(ids)

        requested: list[str] = []
        unknown: list[str] = []
        for raw in raw_ids:
            cid = sanitize_context_id(str(raw or ""))
            if cid and cid in builtin_by_id:
                if cid not in requested:
                    requested.append(cid)
            else:
                unknown.append(str(raw))
        if unknown:
            available = ", ".join(sorted(builtin_by_id))
            raise ValueError(
                "Unknown built-in context id(s): "
                + ", ".join(unknown)
                + f". Available built-in context IDs: {available}"
            )

        if requested:
            targets = [builtin_by_id[cid] for cid in requested]
            synced_ids = requested
        else:
            targets = list(global_docs)
            synced_ids = [doc.id for doc in targets]

    result: dict[str, Any] = {
        "contexts_dir": str(base),
        "dry_run": bool(dry_run),
        "created": [],
        "updated": [],
        "unchanged": [],
        "synced_ids": synced_ids,
    }

    for doc in targets:
        target = base / f"{doc.id}.md"
        if not target.exists():
            result["created"].append(doc.id)
            if not dry_run:
                save_context(base, doc)
            continue
        if not target.is_file():
            raise ValueError(f"Cannot sync builtin context '{doc.id}': {target} is not a regular file")

        try:
            existing = _parse_context_md(target)
        except Exception:
            existing = None

        if existing is not None and _builtin_matches_existing(existing, doc):
            result["unchanged"].append(doc.id)
            continue

        result["updated"].append(doc.id)
        if not dry_run:
            save_context(base, doc)

    return result


def list_contexts(
    contexts_dir: Path,
    *,
    include_disabled: bool = True,
    layer: str | None = None,
    seed_if_missing: bool = True,
) -> list[ContextDoc]:
    ensure_default_contexts(contexts_dir, seed_if_missing=seed_if_missing)
    docs: list[ContextDoc] = []
    for path in sorted(contexts_dir.glob("*.md")):
        if not path.is_file():
            continue
        try:
            doc = _parse_context_md(path)
        except Exception:
            continue
        if not include_disabled and not doc.enabled:
            continue
        if layer and doc.layer != layer:
            continue
        docs.append(doc)
    docs.sort(key=lambda d: (0 if d.layer == "global" else 1, d.priority, d.id))
    return docs


def get_context(contexts_dir: Path, context_id: str) -> ContextDoc | None:
    cid = sanitize_context_id(context_id)
    if not cid:
        return None
    ensure_default_contexts(contexts_dir, seed_if_missing=True)
    direct = contexts_dir / f"{cid}.md"
    if direct.exists() and direct.is_file():
        return _parse_context_md(direct)
    for doc in list_contexts(contexts_dir, include_disabled=True):
        if doc.id == cid:
            return doc
    return None


def save_context(
    contexts_dir: Path,
    doc: ContextDoc | dict[str, Any],
    *,
    original_id: str = "",
) -> ContextDoc:
    contexts_dir.mkdir(parents=True, exist_ok=True)
    if isinstance(doc, dict):
        raw_id = str(doc.get("id") or doc.get("title") or "").strip()
        cid = sanitize_context_id(raw_id)
        if not cid:
            raise ValueError("Context id (or title) must contain valid slug characters")
        layer = str(doc.get("layer") or "module").strip().lower()
        if layer not in VALID_LAYERS:
            raise ValueError(f"Invalid layer '{layer}'. Expected one of {VALID_LAYERS}")
        if "inject_to" not in doc or doc.get("inject_to") is None:
            inject_to = "all"
        else:
            inject_to = normalize_inject_to(doc.get("inject_to"), strict=True)
        try:
            priority = int(doc.get("priority", 50))
        except Exception:
            priority = 50
        obj = ContextDoc(
            id=cid,
            title=str(doc.get("title") or cid).strip(),
            layer=layer,
            summary=str(doc.get("summary") or "").strip(),
            repos=_normalize_str_list(doc.get("repos")),
            path_patterns=_normalize_str_list(doc.get("path_patterns")),
            keywords=_normalize_str_list(doc.get("keywords")),
            inject_to=inject_to,
            priority=priority,
            enabled=bool(doc.get("enabled", True)),
            content=str(doc.get("content") or "").rstrip(),
            updated_at=_utc_now(),
        )
    else:
        cid = sanitize_context_id(doc.id)
        if not cid:
            raise ValueError("Context id is required")
        inject_to = normalize_inject_to(doc.inject_to, strict=True)
        obj = ContextDoc(
            id=cid,
            title=doc.title.strip() or cid,
            layer=doc.layer if doc.layer in VALID_LAYERS else "module",
            summary=doc.summary.strip(),
            repos=_normalize_str_list(doc.repos),
            path_patterns=_normalize_str_list(doc.path_patterns),
            keywords=_normalize_str_list(doc.keywords),
            inject_to=inject_to,
            priority=int(doc.priority),
            enabled=bool(doc.enabled),
            content=(doc.content or "").rstrip(),
            updated_at=doc.updated_at or _utc_now(),
        )

    old_cid = sanitize_context_id(original_id) if original_id else ""
    if old_cid and old_cid != obj.id:
        old_path = contexts_dir / f"{old_cid}.md"
        if old_path.exists():
            old_path.unlink()

    target = contexts_dir / f"{obj.id}.md"
    target.write_text(_serialize_context_md(obj), encoding="utf-8")
    obj.file_path = str(target)
    return obj


def delete_context(contexts_dir: Path, context_id: str) -> bool:
    cid = sanitize_context_id(context_id)
    if not cid:
        return False
    target = contexts_dir / f"{cid}.md"
    if target.exists() and target.is_file():
        target.unlink()
        return True
    return False


def _path_matches_pattern(path_str: str, pattern: str) -> bool:
    p = str(path_str or "").strip().strip("/")
    pat = str(pattern or "").strip().strip("/")
    if not p or not pat:
        return False
    if fnmatch(p, pat):
        return True
    # Handle prefix patterns like "crates/runtime" or "crates/runtime/**"
    base = pat[:-3] if pat.endswith("/**") else (pat[:-2] if pat.endswith("/*") else pat)
    base = base.rstrip("/")
    if base and (p == base or p.startswith(base + "/") or base.startswith(p + "/")):
        return True
    return False


def _keyword_matches(text_lower: str, keywords: list[str]) -> list[str]:
    if not text_lower or not keywords:
        return []
    hits: list[str] = []
    for kw in keywords:
        k = kw.strip().lower()
        if not k:
            continue
        if len(k) <= 3 and k.isascii() and k.isalnum():
            if re.search(rf"\b{re.escape(k)}\b", text_lower):
                hits.append(kw)
        elif k in text_lower:
            hits.append(kw)
    return hits


def _format_context_block(doc: ContextDoc, *, reason: str = "") -> str:
    meta_bits: list[str] = [f"`{doc.id}`"]
    if doc.repos:
        meta_bits.append("repos=" + ",".join(doc.repos))
    if reason:
        meta_bits.append(reason)
    header = f"### {doc.title} ({' | '.join(meta_bits)})"
    body = doc.content.strip() or "（暂无正文）"
    return f"{header}\n{body}"


def build_planner_context_bundle(
    contexts_dir: Path,
    *,
    task_repo: str = "CROSS",
    title: str = "",
    description: str = "",
    explicit_modules: list[str] | None = None,
) -> dict[str, Any]:
    """Assemble scoped Global + Module context bundle for Planner."""
    docs = list_contexts(contexts_dir, include_disabled=False)
    applicable = [d for d in docs if matches_inject_role(d.inject_to, "planner")]
    is_cross = str(task_repo or "CROSS").strip().upper() == "CROSS"
    globals_docs = [
        d for d in applicable if d.layer == "global" and _global_matches_repo(d, task_repo, is_cross=is_cross)
    ]
    module_docs = [d for d in applicable if d.layer == "module"]

    text_lower = f"{title}\n{description}".lower()
    explicit_set = {sanitize_context_id(m) for m in (explicit_modules or []) if sanitize_context_id(m)}

    selected_modules: list[tuple[ContextDoc, str]] = []
    index_lines: list[str] = []

    for mod in module_docs:
        repo_excluded = bool(not is_cross and mod.repos and task_repo not in mod.repos)
        if not repo_excluded or mod.id in explicit_set:
            repos_str = ",".join(mod.repos) if mod.repos else "通用"
            index_lines.append(f"- `{mod.id}` ({repos_str}): {mod.summary or mod.title}")

        reasons: list[str] = []
        if mod.id in explicit_set:
            reasons.append("显式指定")
        if not is_cross and mod.repos and task_repo in mod.repos:
            reasons.append(f"仓库={task_repo}")
        kw_hits = _keyword_matches(text_lower, mod.keywords)
        if kw_hits and not repo_excluded:
            reasons.append(f"关键词={','.join(kw_hits[:3])}")
        # For CROSS-repo tasks with compact module sets, include all enabled modules if none matched keywords
        if not reasons and is_cross and len(module_docs) <= 8:
            reasons.append("跨仓架构上下文")

        if reasons:
            selected_modules.append((mod, "; ".join(reasons)))

    sections: list[str] = []
    injected_meta: list[dict[str, Any]] = []

    if globals_docs:
        blocks = [_format_context_block(d, reason="global") for d in globals_docs]
        sections.append("## 全局架构与研发纲领\n\n" + "\n\n".join(blocks))
        for d in globals_docs:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": "全局必注"})

    if index_lines and (is_cross or len(index_lines) > 1):
        sections.append("## 可用模块 ID 目录\n" + "\n".join(index_lines))

    if selected_modules:
        blocks = [_format_context_block(d, reason=reason) for d, reason in selected_modules]
        sections.append("## 命中的模块纲领\n\n" + "\n\n".join(blocks))
        for d, reason in selected_modules:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": reason})

    return {
        "markdown": "\n\n".join(sections),
        "injected": injected_meta,
        "module_ids": [m.id for m in module_docs],
    }


def build_reviewer_context_bundle(
    contexts_dir: Path,
    *,
    repo: str = "",
    write_scope: list[str] | None = None,
    declared_modules: list[str] | None = None,
    title: str = "",
    description: str = "",
) -> dict[str, Any]:
    """Assemble lean QA / Test-Case Reviewer context: QA globals + only target subtask's matched modules."""
    docs = list_contexts(contexts_dir, include_disabled=False)
    is_cross = str(repo or "").strip().upper() == "CROSS"
    globals_docs = [
        d
        for d in docs
        if d.layer == "global"
        and matches_inject_role(d.inject_to, "qa")
        and _global_matches_repo(d, repo, is_cross=is_cross)
    ]
    module_docs = [
        d
        for d in docs
        if d.layer == "module"
        and (matches_inject_role(d.inject_to, "qa") or matches_inject_role(d.inject_to, "worker"))
    ]

    declared_set = {sanitize_context_id(m) for m in (declared_modules or []) if sanitize_context_id(m)}
    scopes = [str(s).strip() for s in (write_scope or []) if str(s).strip()]
    text_lower = f"{title}\n{description}".lower()

    matched_modules: list[tuple[ContextDoc, str]] = []
    for mod in module_docs:
        reasons: list[str] = []
        if mod.id in declared_set:
            reasons.append("指定模块")
        repo_ok = bool(repo and mod.repos and repo in mod.repos)
        repo_excluded = bool(repo and not is_cross and mod.repos and not repo_ok)
        path_hits = [
            pat for pat in mod.path_patterns if any(_path_matches_pattern(sc, pat) for sc in scopes)
        ]
        if mod.path_patterns:
            if path_hits and not repo_excluded:
                reasons.append(f"路径({path_hits[0]})")
        elif repo_ok:
            reasons.append(f"仓库({repo})")
        kw_hits = _keyword_matches(text_lower, mod.keywords)
        if kw_hits and not repo_excluded:
            reasons.append(f"关键词({','.join(kw_hits[:2])})")
        if reasons:
            matched_modules.append((mod, "; ".join(reasons)))

    sections: list[str] = []
    injected_meta: list[dict[str, Any]] = []
    if globals_docs:
        blocks = [_format_context_block(d, reason="qa-global") for d in globals_docs]
        sections.append("## QA 与架构审查红线\n\n" + "\n\n".join(blocks))
        for d in globals_docs:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": "全局必注"})
    if matched_modules:
        blocks = [_format_context_block(d, reason=reason) for d, reason in matched_modules]
        sections.append("## 本子任务命中模块纲领\n\n" + "\n\n".join(blocks))
        for d, reason in matched_modules:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": reason})

    return {
        "markdown": "\n\n".join(sections),
        "injected": injected_meta,
    }


def build_worker_context_bundle(
    contexts_dir: Path,
    *,
    repo: str = "",
    write_scope: list[str] | None = None,
    declared_modules: list[str] | None = None,
    title: str = "",
    prompt_text: str = "",
) -> dict[str, Any]:
    """Assemble targeted Global + Module context bundle for a specific Worker subtask."""
    docs = list_contexts(contexts_dir, include_disabled=False)
    applicable = [d for d in docs if matches_inject_role(d.inject_to, "worker")]
    globals_docs = [
        d for d in applicable if d.layer == "global" and _global_matches_repo(d, repo, is_cross=False)
    ]
    module_docs = [d for d in applicable if d.layer == "module"]

    declared_set = {sanitize_context_id(m) for m in (declared_modules or []) if sanitize_context_id(m)}
    scopes = [str(s).strip() for s in (write_scope or []) if str(s).strip()]
    text_lower = f"{title}\n{prompt_text}".lower()

    matched_modules: list[tuple[ContextDoc, str]] = []
    for mod in module_docs:
        reasons: list[str] = []
        if mod.id in declared_set:
            reasons.append("Planner指定模块")

        repo_ok = bool(repo and mod.repos and repo in mod.repos)
        path_hits = [
            pat for pat in mod.path_patterns if any(_path_matches_pattern(sc, pat) for sc in scopes)
        ]
        if mod.path_patterns:
            if path_hits and (not mod.repos or repo_ok):
                reasons.append(f"路径命中({path_hits[0]})")
        elif repo_ok:
            reasons.append(f"仓库匹配({repo})")

        kw_hits = _keyword_matches(text_lower, mod.keywords)
        if kw_hits and (not mod.repos or repo_ok or not repo):
            reasons.append(f"关键词({','.join(kw_hits[:3])})")

        if reasons:
            matched_modules.append((mod, "; ".join(reasons)))

    sections: list[str] = []
    injected_meta: list[dict[str, Any]] = []

    if globals_docs:
        blocks = [_format_context_block(d, reason="全局必注") for d in globals_docs]
        sections.append("### 全局纲领（Global）\n\n" + "\n\n".join(blocks))
        for d in globals_docs:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": "全局必注"})

    if matched_modules:
        blocks = [_format_context_block(d, reason=reason) for d, reason in matched_modules]
        sections.append("### 命中的业务模块纲领（Module）\n\n" + "\n\n".join(blocks))
        for d, reason in matched_modules:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": reason})

    return {
        "markdown": "\n\n".join(sections),
        "injected": injected_meta,
    }


def select_qa_contexts(
    contexts_dir: Path,
    *,
    task_repo: str = "CROSS",
    repo: str = "",
    write_scope: list[str] | None = None,
    declared_modules: list[str] | None = None,
    explicit_modules: list[str] | None = None,
    title: str = "",
    description: str = "",
    prompt_text: str = "",
) -> dict[str, Any]:
    """Select enabled QA-applicable Global and Module contexts for an independent QA Agent."""
    docs = list_contexts(contexts_dir, include_disabled=False)
    applicable = [d for d in docs if matches_inject_role(d.inject_to, "qa")]
    _qa_repo = str(repo or task_repo or "").strip()
    _qa_cross = str(task_repo or "CROSS").strip().upper() == "CROSS" and not str(repo or "").strip()
    globals_docs = [
        d for d in applicable if d.layer == "global" and _global_matches_repo(d, _qa_repo, is_cross=_qa_cross)
    ]
    module_docs = [d for d in applicable if d.layer == "module"]

    explicit_set = {sanitize_context_id(m) for m in (explicit_modules or []) if sanitize_context_id(m)}
    declared_set = {sanitize_context_id(m) for m in (declared_modules or []) if sanitize_context_id(m)}
    scopes = [str(s).strip() for s in (write_scope or []) if str(s).strip()]
    clean_repo = str(repo or "").strip()
    clean_task_repo = str(task_repo or "CROSS").strip()
    is_cross = clean_task_repo.upper() == "CROSS"

    effective_repos: list[str] = []
    for candidate in (clean_repo, clean_task_repo):
        if candidate and candidate.upper() != "CROSS" and candidate not in effective_repos:
            effective_repos.append(candidate)

    text_lower = f"{title}\n{description}\n{prompt_text}".lower()

    selected_modules: list[tuple[ContextDoc, str]] = []
    for mod in module_docs:
        reasons: list[str] = []
        if mod.id in explicit_set:
            reasons.append("显式指定")
        if mod.id in declared_set and mod.id not in explicit_set:
            reasons.append("Planner指定模块")

        repo_hits = [r for r in effective_repos if mod.repos and r in mod.repos]
        path_hits = [
            pat for pat in mod.path_patterns if any(_path_matches_pattern(sc, pat) for sc in scopes)
        ]
        if mod.path_patterns:
            if path_hits and (not mod.repos or repo_hits or not effective_repos):
                reasons.append(f"路径命中({path_hits[0]})")
            elif not scopes and repo_hits:
                reasons.append(f"仓库={','.join(repo_hits)}")
        elif repo_hits:
            reasons.append(f"仓库={','.join(repo_hits)}")

        kw_hits = _keyword_matches(text_lower, mod.keywords)
        if kw_hits and (not mod.repos or repo_hits or not effective_repos or is_cross):
            reasons.append(f"关键词={','.join(kw_hits[:3])}")

        if not reasons and is_cross and len(module_docs) <= 8:
            reasons.append("跨仓全量架构上下文")

        if reasons:
            selected_modules.append((mod, "; ".join(reasons)))

    return {
        "globals": globals_docs,
        "selected_modules": selected_modules,
        "all_modules": module_docs,
    }


def render_qa_context(selection: dict[str, Any]) -> dict[str, Any]:
    """Render select_qa_contexts() result into Markdown and injected metadata for QA Agent."""
    globals_docs: list[ContextDoc] = list(selection.get("globals") or [])
    selected_modules: list[tuple[ContextDoc, str]] = list(selection.get("selected_modules") or [])
    all_modules: list[ContextDoc] = list(selection.get("all_modules") or [])

    sections: list[str] = []
    injected_meta: list[dict[str, Any]] = []

    if globals_docs:
        blocks = [_format_context_block(d, reason="QA 全局必注") for d in globals_docs]
        sections.append(
            "## QA 全局架构与测试纲领（QA Context — 最高优先级验收依据）\n\n" + "\n\n".join(blocks)
        )
        for d in globals_docs:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": "QA 全局必注"})

    if selected_modules:
        blocks = [_format_context_block(d, reason=reason) for d, reason in selected_modules]
        sections.append(
            "## 命中的业务模块纲领（模块边界依据 — 设计反作弊用例与核验真实度门禁时必查）\n\n"
            + "\n\n".join(blocks)
        )
        for d, reason in selected_modules:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": reason})

    module_ids = [m.id for m in all_modules] if all_modules else [d.id for d, _ in selected_modules]
    return {
        "markdown": "\n\n".join(sections),
        "injected": injected_meta,
        "module_ids": module_ids,
    }


def build_qa_context_bundle(
    contexts_dir: Path,
    *,
    task_repo: str = "CROSS",
    repo: str = "",
    write_scope: list[str] | None = None,
    declared_modules: list[str] | None = None,
    explicit_modules: list[str] | None = None,
    title: str = "",
    description: str = "",
    prompt_text: str = "",
) -> dict[str, Any]:
    """Select and render QA-role Global + Module context bundle for independent QA Agent."""
    selection = select_qa_contexts(
        contexts_dir,
        task_repo=task_repo,
        repo=repo,
        write_scope=write_scope,
        declared_modules=declared_modules,
        explicit_modules=explicit_modules,
        title=title,
        description=description,
        prompt_text=prompt_text,
    )
    return render_qa_context(selection)


def check_scope_violations(write_scope: list[str], changed_files: list[str]) -> list[str]:
    """Return changed file paths that fall outside the declared write_scope (empty if write_scope is unrestricted)."""
    scopes = [str(s).strip().strip("/") for s in (write_scope or []) if str(s).strip()]
    if not scopes:
        return []
    violations: list[str] = []
    for raw_f in changed_files or []:
        f = str(raw_f or "").strip().strip("/")
        if not f:
            continue
        allowed = False
        for sc in scopes:
            if sc in ("*", "**", "."):
                allowed = True
                break
            if _path_matches_pattern(f, sc):
                allowed = True
                break
            if f == sc or f.startswith(sc + "/"):
                allowed = True
                break
        if not allowed:
            violations.append(f)
    return violations


CONTEXT_TOTAL_CHAR_BUDGET = 9000
CONTEXT_GLOBAL_DOC_BUDGET = 2500
CONTEXT_MODULE_DOC_BUDGET = 2000
GENERIC_MODULE_KEYWORDS = {
    "api",
    "server",
    "cli",
    "ui",
    "web",
    "client",
    "runtime",
    "backend",
    "frontend",
    "后端",
    "前端",
    "页面",
}
STALE_CONTEXT_TOKENS: tuple[str, ...] = ("legacy-workflow",)


def _norm_bullet(line: str) -> str:
    s = line.strip()
    s = re.sub(r"^[-*+]\s+", "", s)
    s = re.sub(r"^\d+\.\s+", "", s)
    s = re.sub(r"[`*_\[\]()（）「」《》“”\"'：:;；，,。.!！?？\s]+", "", s).lower()
    return s


def _char_ngrams(s: str, n: int = 3) -> set[str]:
    if len(s) < n:
        return {s} if s else set()
    return {s[i : i + n] for i in range(len(s) - n + 1)}


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    if inter == 0:
        return 0.0
    return inter / float(len(a | b))


def audit_contexts(
    contexts_dir: Path,
    *,
    total_budget: int = CONTEXT_TOTAL_CHAR_BUDGET,
) -> dict[str, Any]:
    """Run static hygiene, scope-leak, budget, and cross-doc deduplication checks on Context Hub."""
    docs = list_contexts(contexts_dir, include_disabled=True)
    enabled_docs = [d for d in docs if d.enabled]

    issues: list[dict[str, Any]] = []
    dedup_findings: list[dict[str, Any]] = []
    per_doc: list[dict[str, Any]] = []

    total_chars = 0
    total_bytes = 0
    # Collect normalized bullet entries for cross-doc dedup detection
    bullet_entries: list[tuple[str, int, str, str, set[str]]] = []

    for d in docs:
        c_len = len(d.content or "")
        b_len = len((d.content or "").encode("utf-8"))
        doc_budget = CONTEXT_GLOBAL_DOC_BUDGET if d.layer == "global" else CONTEXT_MODULE_DOC_BUDGET
        doc_issues: list[str] = []

        if d.enabled:
            total_chars += c_len
            total_bytes += b_len

            if c_len > doc_budget:
                msg = f"正文 {c_len:,} chars 超过单文档预算 ({doc_budget:,})"
                doc_issues.append(msg)
                issues.append({"severity": "warn", "doc_id": d.id, "code": "doc_budget", "message": f"[{d.id}] {msg}"})

            if d.id == "qa-test-framework" and d.inject_to not in ("qa", "reviewer"):
                msg = f"QA 框架 inject_to='{d.inject_to}' 会泄漏到 Worker/Planner，建议设为 'qa'"
                doc_issues.append(msg)
                issues.append({"severity": "critical", "doc_id": d.id, "code": "qa_scope_leak", "message": f"[{d.id}] {msg}"})

            if d.layer == "global" and not d.repos:
                known_scoped_repos = sorted(
                    {r for other in docs if other.repos for r in other.repos}
                    | {"core-app", "backend-svc", "client-app"}
                )
                repo_hits = [r for r in known_scoped_repos if r in (d.content or "")]
                if len(repo_hits) >= 2:
                    msg = f"全局文档包含特定业务仓 ({', '.join(repo_hits[:3])}) 但未限定 repos，会误注入无关仓库"
                    doc_issues.append(msg)
                    issues.append({"severity": "critical", "doc_id": d.id, "code": "global_repo_leak", "message": f"[{d.id}] {msg}"})

            if d.layer == "module" and d.repos:
                bad_kws = [k for k in d.keywords if k.strip().lower() in GENERIC_MODULE_KEYWORDS]
                if bad_kws:
                    msg = f"含宽泛误命中关键词 {bad_kws}，易导致无关任务误注入"
                    doc_issues.append(msg)
                    issues.append({"severity": "warn", "doc_id": d.id, "code": "generic_keywords", "message": f"[{d.id}] {msg}"})

            for stale in STALE_CONTEXT_TOKENS:
                if stale in (d.content or ""):
                    msg = f"包含过期引用 '{stale}'"
                    doc_issues.append(msg)
                    issues.append({"severity": "warn", "doc_id": d.id, "code": "stale_ref", "message": f"[{d.id}] {msg}"})

            # Extract bullets for intra- and cross-doc dedup
            seen_local: dict[str, int] = {}
            for lno, raw_ln in enumerate((d.content or "").splitlines(), start=1):
                norm = _norm_bullet(raw_ln)
                if len(norm) < 18:
                    continue
                if norm in seen_local:
                    dedup_findings.append(
                        {
                            "kind": "intra_doc",
                            "doc_a": d.id,
                            "line_a": seen_local[norm],
                            "doc_b": d.id,
                            "line_b": lno,
                            "similarity": 1.0,
                            "sample": raw_ln.strip()[:100],
                        }
                    )
                else:
                    seen_local[norm] = lno
                bullet_entries.append((d.id, lno, raw_ln.strip(), norm, _char_ngrams(norm)))

        per_doc.append(
            {
                "id": d.id,
                "title": d.title,
                "layer": d.layer,
                "inject_to": d.inject_to,
                "repos": list(d.repos),
                "enabled": d.enabled,
                "chars": c_len,
                "bytes": b_len,
                "budget_chars": doc_budget,
                "over_budget": d.enabled and c_len > doc_budget,
                "issues": doc_issues,
            }
        )

    # Cross-doc duplicate / near-duplicate bullet scan
    seen_pairs: set[tuple[str, int, str, int]] = set()
    for i in range(len(bullet_entries)):
        da, la, raw_a, na, ga = bullet_entries[i]
        for j in range(i + 1, len(bullet_entries)):
            db, lb, raw_b, nb, gb = bullet_entries[j]
            if da == db:
                continue
            sim = 1.0 if na == nb else _jaccard(ga, gb)
            if sim >= 0.65:
                key = (da, la, db, lb)
                if key not in seen_pairs:
                    seen_pairs.add(key)
                    dedup_findings.append(
                        {
                            "kind": "cross_doc",
                            "doc_a": da,
                            "line_a": la,
                            "doc_b": db,
                            "line_b": lb,
                            "similarity": round(sim, 2),
                            "sample": raw_a[:90],
                        }
                    )

    if total_chars > total_budget:
        issues.append(
            {
                "severity": "critical" if total_chars > int(total_budget * 1.4) else "warn",
                "doc_id": "*",
                "code": "total_budget",
                "message": f"启用上下文总量 {total_chars:,} chars 超过预算 ({total_budget:,})",
            }
        )
    if dedup_findings:
        issues.append(
            {
                "severity": "warn",
                "doc_id": "*",
                "code": "duplicate_rules",
                "message": f"检测到 {len(dedup_findings)} 处跨文档/文档内重复或高相似规则条目",
            }
        )

    # Simulate realistic injections
    sim_generic_worker = build_worker_context_bundle(contexts_dir, repo="herdr-fleet", title="修改 db.py 和 web api")
    sim_scoped_worker = build_worker_context_bundle(contexts_dir, repo="backend-svc", title="服务探活与回收")
    sim_cross_planner = build_planner_context_bundle(contexts_dir, task_repo="CROSS", title="跨仓联调", description="backend-svc 与 client-app 联调")
    sim_reviewer = build_reviewer_context_bundle(contexts_dir, repo="herdr-fleet", title="测试用例验收")
    simulated = {
        "generic_worker": {"chars": len(sim_generic_worker["markdown"]), "injected": [c["id"] for c in sim_generic_worker["injected"]]},
        "scoped_worker": {"chars": len(sim_scoped_worker["markdown"]), "injected": [c["id"] for c in sim_scoped_worker["injected"]]},
        "cross_planner": {"chars": len(sim_cross_planner["markdown"]), "injected": [c["id"] for c in sim_cross_planner["injected"]]},
        "reviewer": {"chars": len(sim_reviewer["markdown"]), "injected": [c["id"] for c in sim_reviewer["injected"]]},
    }
    if simulated["generic_worker"]["chars"] > 3500:
        issues.append(
            {
                "severity": "warn",
                "doc_id": "*",
                "code": "worker_injection_bloat",
                "message": f"通用单仓 Worker 注入上下文达 {simulated['generic_worker']['chars']:,} chars (>3,500)",
            }
        )

    crit_cnt = sum(1 for x in issues if x["severity"] == "critical")
    warn_cnt = sum(1 for x in issues if x["severity"] == "warn")
    score = max(0, 100 - crit_cnt * 20 - warn_cnt * 8)

    return {
        "ok": crit_cnt == 0 and warn_cnt == 0,
        "score": score,
        "critical_count": crit_cnt,
        "warn_count": warn_cnt,
        "enabled_count": len(enabled_docs),
        "total_count": len(docs),
        "total_chars": total_chars,
        "total_bytes": total_bytes,
        "budget_chars": total_budget,
        "per_doc": per_doc,
        "issues": issues,
        "dedup_findings": dedup_findings[:20],
        "simulated_injections": simulated,
    }


def optimize_contexts(
    contexts_dir: Path,
    *,
    apply: bool = False,
    backup_dir: Path | None = None,
) -> dict[str, Any]:
    """Deterministic safe cleanup & deduplication for Context Hub (preview or apply)."""
    docs = list_contexts(contexts_dir, include_disabled=True)
    before_audit = audit_contexts(contexts_dir)

    # Collect canonical normalized bullets from highest-priority global-principles
    global_norm_bullets: set[str] = set()
    for d in docs:
        if d.enabled and d.id == "global-principles":
            for ln in (d.content or "").splitlines():
                nb = _norm_bullet(ln)
                if len(nb) >= 18:
                    global_norm_bullets.add(nb)

    changes: list[dict[str, Any]] = []
    updated_docs: list[ContextDoc] = []

    for d in docs:
        orig_content = d.content or ""
        orig_inject = d.inject_to
        orig_kws = list(d.keywords)
        actions: list[str] = []

        # 1. Line cleanup + intra-doc & verbatim global-duplicate bullet removal
        cleaned_lines: list[str] = []
        seen_local: set[str] = set()
        blank_run = 0
        removed_dups = 0
        for raw_ln in orig_content.splitlines():
            ln = raw_ln.rstrip()
            if not ln.strip():
                blank_run += 1
                if blank_run <= 1 and cleaned_lines:
                    cleaned_lines.append("")
                continue
            blank_run = 0
            nb = _norm_bullet(ln)
            if len(nb) >= 18:
                if nb in seen_local:
                    removed_dups += 1
                    continue
                if d.id != "global-principles" and nb in global_norm_bullets:
                    removed_dups += 1
                    continue
                seen_local.add(nb)
            cleaned_lines.append(ln)
        new_content = "\n".join(cleaned_lines).strip()
        if removed_dups:
            actions.append(f"移除 {removed_dups} 条重复规则")
        elif new_content != orig_content.strip():
            actions.append("清理多余空行与尾随空白")

        # 2. Scope & generic keyword hygiene
        new_inject = orig_inject
        if d.id == "qa-test-framework" and orig_inject not in ("qa", "reviewer"):
            new_inject = "qa"
            actions.append(f"收紧 inject_to: {orig_inject} -> qa")

        new_kws = list(orig_kws)
        if d.layer == "module" and d.repos:
            filtered_kws = [k for k in orig_kws if k.strip().lower() not in GENERIC_MODULE_KEYWORDS]
            if len(filtered_kws) < len(orig_kws):
                dropped = [k for k in orig_kws if k not in filtered_kws]
                new_kws = filtered_kws
                actions.append(f"移除宽泛误命中关键词: {', '.join(dropped)}")

        changed = (new_content != orig_content.strip()) or (new_inject != orig_inject) or (new_kws != orig_kws)
        if changed:
            new_doc = ContextDoc(
                id=d.id,
                title=d.title,
                layer=d.layer,
                summary=d.summary,
                repos=list(d.repos),
                path_patterns=list(d.path_patterns),
                keywords=new_kws,
                inject_to=new_inject,
                priority=d.priority,
                enabled=d.enabled,
                content=new_content,
                updated_at=_utc_now(),
                file_path=d.file_path,
            )
            updated_docs.append(new_doc)
            changes.append(
                {
                    "id": d.id,
                    "before_chars": len(orig_content),
                    "after_chars": len(new_content),
                    "saved_chars": len(orig_content) - len(new_content),
                    "actions": actions,
                }
            )

    if apply and updated_docs:
        if backup_dir is not None:
            import shutil as _shutil

            ts_dir = backup_dir / f"contexts-opt-{_utc_now().replace(':', '').replace('-', '')}"
            ts_dir.parent.mkdir(parents=True, exist_ok=True)
            if contexts_dir.is_dir() and not ts_dir.exists():
                _shutil.copytree(contexts_dir, ts_dir)
        for nd in updated_docs:
            save_context(contexts_dir, nd)

    after_audit = audit_contexts(contexts_dir) if apply else before_audit
    return {
        "applied": bool(apply),
        "changed_count": len(changes),
        "saved_chars": sum(c["saved_chars"] for c in changes),
        "changes": changes,
        "before_audit": before_audit,
        "after_audit": after_audit,
    }
