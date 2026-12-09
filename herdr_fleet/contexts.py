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
VALID_INJECT_TARGETS = ("both", "planner", "worker")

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


@dataclass
class ContextDoc:
    id: str
    title: str
    layer: str = "module"  # "global" | "module"
    summary: str = ""
    repos: list[str] = field(default_factory=list)
    path_patterns: list[str] = field(default_factory=list)
    keywords: list[str] = field(default_factory=list)
    inject_to: str = "both"  # "both" | "planner" | "worker"
    priority: int = 50  # lower runs/appears first
    enabled: bool = True
    content: str = ""
    updated_at: str = ""
    file_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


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
    inject_to = str(meta.get("inject_to") or "both").strip().lower()
    if inject_to not in VALID_INJECT_TARGETS:
        inject_to = "both"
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
    """Starter AI-optimized context templates for multi-repo architecture governance."""
    now = _utc_now()
    return [
        ContextDoc(
            id="global-principles",
            title="全局多仓架构与研发总纲",
            layer="global",
            summary="适用于所有任务拆解与子 Agent 的顶层红线：范围隔离、越界极简上报、测试先行与跨仓契约。",
            repos=[],
            path_patterns=[],
            keywords=[],
            inject_to="both",
            priority=10,
            enabled=True,
            updated_at=now,
            content=(
                "## 核心总纲（所有任务与子 Agent 必守）\n"
                "- **严格遵守范围边界**：只修改分配给当前子任务的 `write_scope` 与职责边界内的代码；发现相邻模块需要联动改动时，不得越界代写。\n"
                "- **范围越界阻塞极简上报**：若修复阻塞问题必须改动范围外文件，直接上报 `blocked`，只用一句话写清「`范围越界：需改 <文件>；原因：<要改什么>`」，严禁写冗长排查过程或技术细节。\n"
                "- **测试用例先行约束**：编码前先明确本模块的核心测试用例（正常路径、关键边界、错误恢复），用测试用例锚定改动内容。\n"
                "- **跨仓先定契约再并行**：涉及前后端或核心运行时跨仓联动时，先串行锁定协议/数据结构，再并行实现。\n"
                "- **最小必要改动**：只做本次需求范围内的事，不顺手重构无关代码，不提交临时验证脚本或调试日志。\n"
            ),
        ),
        ContextDoc(
            id="backend-architecture",
            title="后端服务架构与运行环境边界",
            layer="module",
            summary="定义后端控制面服务、网关、持久化层与独立隔离执行环境/沙箱之间的职责边界。",
            repos=["backend-svc"],
            path_patterns=[],
            keywords=["后端", "backend", "api", "service", "runtime", "sandbox", "container", "worker", "server"],
            inject_to="both",
            priority=20,
            enabled=True,
            updated_at=now,
            content=(
                "## 职责边界（请按团队架构补充具体红线）\n"
                "### 1. 控制面服务职责\n"
                "- [待补充] 例如：长生命周期网关、统一鉴权、核心业务状态持久化、调度与编排入口。\n\n"
                "### 2. 独立运行时 / 隔离执行环境职责\n"
                "- [待补充] 例如：隔离工作区执行、用户代码构建/运行、按会话生命周期启停的计算逻辑。\n\n"
                "### 3. 严禁事项（DON'T）\n"
                "- [待补充] 禁止把应属于隔离运行时的执行逻辑硬编码进控制面服务（反之亦然）。\n"
                "- 涉及后端边界改动时，测试用例必须显式覆盖目标运行环境归属与接口契约。\n"
            ),
        ),
        ContextDoc(
            id="frontend-client",
            title="前端与客户端交互模块纲领",
            layer="module",
            summary="规范前端页面与客户端工程的模块职责、API 契约与可测性约束。",
            repos=["client-app"],
            path_patterns=[],
            keywords=["前端", "frontend", "ui", "client", "客户端", "页面", "交互", "web"],
            inject_to="both",
            priority=30,
            enabled=True,
            updated_at=now,
            content=(
                "## 职责边界（请按需补充）\n"
                "- 前端与客户端只消费后端已声明的契约接口，不绕过网关直接耦合内部实现细节。\n"
                "- UI/状态流改动需配套覆盖关键交互路径与异常态（加载失败、空态、权限/超时）的测试用例。\n"
            ),
        ),
        ContextDoc(
            id="core-engine",
            title="核心框架 / 引擎模块纲领",
            layer="module",
            summary="规范核心底座仓库的接口稳定性、构建锁与回归验证要求。",
            repos=["core-app"],
            path_patterns=[],
            keywords=["core", "engine", "runtime", "核心", "引擎", "sdk"],
            inject_to="both",
            priority=40,
            enabled=True,
            updated_at=now,
            content=(
                "## 职责边界（请按需补充）\n"
                "- 严格遵守仓库根目录下 `AGENTS.md` 与提交门禁规范。\n"
                "- 所有重型编译与测试必须通过 `herdr-fleet build-lock <REPO> -- <cmd>` 串行执行，避免并发污染共享缓存。\n"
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
        inject_to = str(doc.get("inject_to") or "both").strip().lower()
        if inject_to not in VALID_INJECT_TARGETS:
            raise ValueError(f"Invalid inject_to '{inject_to}'. Expected one of {VALID_INJECT_TARGETS}")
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
        obj = ContextDoc(
            id=cid,
            title=doc.title.strip() or cid,
            layer=doc.layer if doc.layer in VALID_LAYERS else "module",
            summary=doc.summary.strip(),
            repos=_normalize_str_list(doc.repos),
            path_patterns=_normalize_str_list(doc.path_patterns),
            keywords=_normalize_str_list(doc.keywords),
            inject_to=doc.inject_to if doc.inject_to in VALID_INJECT_TARGETS else "both",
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
    meta_bits: list[str] = [f"id=`{doc.id}`", f"层级=`{doc.layer}`"]
    if doc.repos:
        meta_bits.append("关联仓库=" + ", ".join(f"`{r}`" for r in doc.repos))
    if doc.path_patterns:
        meta_bits.append("路径范围=" + ", ".join(f"`{p}`" for p in doc.path_patterns))
    if reason:
        meta_bits.append(f"命中原因={reason}")
    header = f"### [{doc.id}] {doc.title} ({' | '.join(meta_bits)})"
    summary_line = f"> 摘要：{doc.summary}\n" if doc.summary else ""
    body = doc.content.strip() or "（暂无正文）"
    return f"{header}\n{summary_line}\n{body}"


def build_planner_context_bundle(
    contexts_dir: Path,
    *,
    task_repo: str = "CROSS",
    title: str = "",
    description: str = "",
    explicit_modules: list[str] | None = None,
) -> dict[str, Any]:
    """Assemble AI-optimized Global + Module context bundle for Planner / Test Reviewer."""
    docs = list_contexts(contexts_dir, include_disabled=False)
    applicable = [d for d in docs if d.inject_to in ("both", "planner")]
    globals_docs = [d for d in applicable if d.layer == "global"]
    module_docs = [d for d in applicable if d.layer == "module"]

    text_lower = f"{title}\n{description}".lower()
    explicit_set = {sanitize_context_id(m) for m in (explicit_modules or []) if sanitize_context_id(m)}
    is_cross = str(task_repo or "CROSS").strip().upper() == "CROSS"

    selected_modules: list[tuple[ContextDoc, str]] = []
    index_lines: list[str] = []

    for mod in module_docs:
        repos_str = ", ".join(f"`{r}`" for r in mod.repos) if mod.repos else "全仓通用"
        paths_str = f" | 路径: {', '.join(f'`{p}`' for p in mod.path_patterns)}" if mod.path_patterns else ""
        index_lines.append(
            f"- `{mod.id}` — **{mod.title}**（仓库: {repos_str}{paths_str}）: {mod.summary or '（无摘要）'}"
            + (f" [文件: `{mod.file_path}`]" if mod.file_path else "")
        )

        reasons: list[str] = []
        if mod.id in explicit_set:
            reasons.append("显式指定")
        if not is_cross and mod.repos and task_repo in mod.repos:
            reasons.append(f"仓库={task_repo}")
        kw_hits = _keyword_matches(text_lower, mod.keywords)
        if kw_hits:
            reasons.append(f"关键词={','.join(kw_hits[:3])}")
        if not reasons and is_cross and len(module_docs) <= 8:
            reasons.append("跨仓全量架构上下文")

        if reasons:
            selected_modules.append((mod, "; ".join(reasons)))

    sections: list[str] = []
    injected_meta: list[dict[str, Any]] = []

    if globals_docs:
        blocks = [_format_context_block(d, reason="全局必注") for d in globals_docs]
        sections.append("## 全局架构与研发纲领（Global Context — 最高优先级约束）\n\n" + "\n\n".join(blocks))
        for d in globals_docs:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": "全局必注"})

    if index_lines:
        sections.append(
            "## 已注册业务模块目录（拆解子任务时请在每个子任务的 `modules` 字段中准确标注归属模块 ID）\n"
            + "\n".join(index_lines)
        )

    if selected_modules:
        blocks = [_format_context_block(d, reason=reason) for d, reason in selected_modules]
        sections.append("## 本次任务命中的模块纲领详情（划分范围与编写验收用例时必须严格遵守）\n\n" + "\n\n".join(blocks))
        for d, reason in selected_modules:
            injected_meta.append({"id": d.id, "title": d.title, "layer": d.layer, "reason": reason})

    return {
        "markdown": "\n\n".join(sections),
        "injected": injected_meta,
        "module_ids": [m.id for m in module_docs],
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
    applicable = [d for d in docs if d.inject_to in ("both", "worker")]
    globals_docs = [d for d in applicable if d.layer == "global"]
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
