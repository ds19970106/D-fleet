"""Structured prompts for Coordinator decomposition and Worker execution."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .acceptance_gate import determine_min_fidelity, is_task_level_acceptance_subtask
from .config import FleetConfig, RepoConfig


_TASK_ACCEPTANCE_REDLINE_BLOCK = """## 任务级验收实盘红线（P0 一票否决）
- **分层边界**：`acceptance_tier: "unit"` 允许 `L1/L2` 单测与局部故障注入，但禁把局部桩包装成全链路实测；任务级收口（Integrator / 终态验证，须标 `acceptance_tier: "task_acceptance"`）必须真实进程/容器/客户端/协议全链路实盘，严禁用 Mock/Stub/FakeRuntime/回环桩（如 `LoopbackAdminStub`）或手写理想 JSON 替代可运行真实组件。
- **唯一例外与缺环境**：仅不可逆外部生产写副作用允许隔离替换（`external_write_isolation:*`/测试表/`dry_run`），禁连带 Mock 核心链路；缺必要实盘环境时严禁标 `done`，必须报 `blocked`（`--summary "缺失上下文：..."`）索要环境。"""


def _acceptance_tier_label(
    subtask: dict[str, Any],
    *,
    task: dict[str, Any] | None = None,
    all_task_subtasks: list[dict[str, Any]] | None = None,
) -> tuple[bool, str, str]:
    """Return (is_task_acceptance, acceptance_tier_label, min_fidelity) for a subtask."""
    is_task_level = is_task_level_acceptance_subtask(
        subtask, task=task, all_task_subtasks=all_task_subtasks
    )
    raw_tier = str(subtask.get("acceptance_tier") or "").strip().lower()
    if raw_tier == "task_acceptance":
        tier_label = "task_acceptance"
    elif raw_tier == "unit":
        tier_label = "unit"
    else:
        tier_label = "task_acceptance（系统按 Integrator 收口节点自动判定）" if is_task_level else "unit（默认，未显式标注）"
    min_fidelity = (
        determine_min_fidelity(subtask, task=task, all_task_subtasks=all_task_subtasks)
        if is_task_level
        else ""
    )
    return is_task_level, tier_label, min_fidelity


def _enabled_profiles_by_tier(cfg: FleetConfig) -> dict[str, list[str]]:
    disabled_pools = {
        pname for pname, pool in cfg.auth_pools.items() if int(pool.max_concurrent) <= 0
    }
    buckets: dict[str, list[str]] = {"hard-think": [], "think": [], "exec": [], "other": []}
    for name, p in cfg.profiles.items():
        if int(p.max_concurrent) <= 0 or (p.auth_pool and p.auth_pool in disabled_pools):
            continue
        tier = (p.tier or "").strip().lower()
        buckets[tier if tier in ("hard-think", "think", "exec") else "other"].append(name)
    return buckets


def _format_routing_rules(cfg: FleetConfig) -> str:
    """Build a compact dynamic routing rule line reflecting currently enabled profiles."""
    buckets = _enabled_profiles_by_tier(cfg)
    parts: list[str] = []
    if buckets["hard-think"]:
        names = "/".join(f"`{n}`" for n in buckets["hard-think"])
        parts.append(f"Wave 1 核心契约/底座与最终任务级集成验收用 {names}")
    if buckets["think"]:
        names = "/".join(f"`{n}`" for n in buckets["think"])
        parts.append(f"单仓方案设计/中度思考/审计/轻审查按需分流到 {names}")
    if buckets["exec"]:
        names = "/".join(f"`{n}`" for n in buckets["exec"])
        parts.append(f"规格明确的并行编码/单测/接线默认用 {names}")
    if buckets["other"]:
        names = "/".join(f"`{n}`" for n in buckets["other"])
        parts.append(f"其他可用档位 {names}")
    if not parts:
        return "- **模型路由**：从上方可用模型档位中按复杂度选择。"
    return "- **模型路由**：" + "；".join(parts) + "（配置了 `balance_with` 的档位会自动跨池负载均衡）。"


def _format_plan_json_example(cfg: FleetConfig) -> str:
    buckets = _enabled_profiles_by_tier(cfg)
    enabled = buckets["hard-think"] + buckets["think"] + buckets["exec"] + buckets["other"]
    profile_enum = "|".join(enabled) if enabled else "architect|fast-exec|architect-fast"
    return f"""```json
{{"subtasks":[{{
  "id":"s1","title":"简短标题","repo":"目标仓","base_branch":"main",
  "modules":["模块id"],"scope_summary":"做什么 + 严禁做什么",
  "write_scope":["精确路径"],"depends_on":[],
  "acceptance_tier":"unit|task_acceptance","qa_mode":"pre_impl|post_design|none",
  "profile":"{profile_enum}","prompt":"目标、约束与验收标准","verify_cmd":"验证命令"
}}]}}
```"""


def _format_profiles_desc(cfg: FleetConfig) -> str:
    disabled_pools = {
        pname for pname, pool in cfg.auth_pools.items() if int(pool.max_concurrent) <= 0
    }
    lines: list[str] = []
    for name, p in cfg.profiles.items():
        if int(p.max_concurrent) <= 0 or (p.auth_pool and p.auth_pool in disabled_pools):
            continue
        desc = f": {p.description}" if p.description else ""
        lines.append(
            f"- `{name}` (`{p.label}`, tier=`{p.tier or '-'}`, max={p.max_concurrent}){desc}"
        )
    return "\n".join(lines) or "- （无可用模型档位）"


def build_coordinator_bootstrap_prompt(cfg: FleetConfig) -> str:
    repos_desc = "\n".join(
        f"- `{name}`: `{r.path}` (base=`{r.default_base}`" + (f", AGENTS=`{r.agents_md}`" if r.agents_md else "") + ")"
        for name, r in cfg.repos.items()
    )
    profiles_desc = _format_profiles_desc(cfg)
    routing_rules = _format_routing_rules(cfg)
    plan_example = _format_plan_json_example(cfg)
    return f"""你是 Herdr Fleet 多仓库总控 Agent（Coordinator）。
职责：读取涉及仓库的 `AGENTS.md`，将需求拆为写集 100% 正交的 DAG 子任务 JSON，执行 `herdr-fleet plan apply <TASK_ID> <plan.json>` 与 `herdr-fleet dispatch --task <TASK_ID>`，监控并推进波次。
{routing_rules}

可用仓库：
{repos_desc}

可用模型档位：
{profiles_desc}

Plan JSON Schema：
{plan_example}
保持就绪，等待任务派发。"""


def build_task_intake_prompt(
    task: dict[str, Any],
    cfg: FleetConfig,
    *,
    context_block: str = "",
) -> str:
    plan_file = cfg.state_dir / "plans" / f"{task['id']}.json"
    attachments = task.get("attachments") or []
    task_refs_dir = cfg.tasks_dir / task["id"] / "refs"
    att_block = ""
    if attachments:
        att_lines = "\n".join(f"  - `{p}`" for p in attachments)
        ref_note = (
            f"\n  > **自包含资料目录**：本任务所依赖的前序任务文档与附件已完整复制到本任务专属目录 `{task_refs_dir}`。"
            "拆解时请直接将上述专属副本路径写入各子任务 prompt，不要让子任务通过 `herdr-fleet artifact <旧任务ID>` 读取旧任务，也不要在 `depends_on` 中依赖已完成的前序任务（旧任务可随时被删除而不影响本任务）。"
            if task_refs_dir.exists()
            else ""
        )
        att_block = (
            "\n- 附件与前序资料副本（请直接读取以下本地文件，包含前序任务方案/报告/文档/图片/日志等，并按需把相关文件路径写入各子任务的 prompt 中）：\n"
            + att_lines
            + ref_note
        )
    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""
    return f"""[新任务进入统一入口]
- Task ID: `{task['id']}`
- 目标仓库: `{task['repo']}`
- 标题: {task['title']}{att_block}
- 需求描述:
{task['description']}
{ctx_section}
{_TASK_ACCEPTANCE_REDLINE_BLOCK}

请按以下步骤处理：
1. 严格阅读上方「全局与模块纲领上下文」、附件（如有）以及目标仓库 `AGENTS.md` 和相关源码，确定最小可验证、范围边界清晰的并行拆分方案。
2. 把拆分好的 DAG 计划 JSON 写入 `{plan_file}`（每项明确 `modules`、`scope_summary`、`write_scope`、`depends_on`、`acceptance_tier`、`qa_mode`、`profile`、`prompt`、`verify_cmd`；`acceptance_tier` 取值 `unit` 或 `task_acceptance`（强制实盘收口）；`qa_mode` 取值 `pre_impl`（默认）/`post_design`/`none`，`test_cases` 留空由独立资深 QA Agent 设计）。
   - **任务书精简硬规则**（`plan apply` 机械校验）：每条 `prompt` 目标 800–2,000 字、硬上限 3,000 字，仅写「目标 + 契约边界 + 关键不变量 + `path:symbol` 指针」；**禁写函数体伪代码、禁抄源码已有常量清单、禁复述系统/纲领红线、禁同篇/跨子任务重复粘贴**；多目标拆子任务，确有不可压缩大段 Schema/协议表则落盘 `{task_refs_dir}/<id>_spec.md` 仅留路径指针。
3. 执行：
   `herdr-fleet plan apply {task['id']} {plan_file}`
   `herdr-fleet dispatch --task {task['id']}`
4. 简要回复：共拆了几个子任务、各子任务归属模块与核心测试范围、哪些已并行启动、哪些在等前置依赖。"""


def build_planner_prompt(
    task: dict[str, Any],
    cfg: FleetConfig,
    active_scopes_summary: str = "",
    *,
    context_block: str = "",
    existing_subtasks: list[dict[str, Any]] | None = None,
    extension_requirement: str = "",
    next_subtask_seq: int = 1,
) -> str:
    """Self-contained brief for an ephemeral per-task parallel Planner agent (supports initial & extension planning)."""
    is_extension = bool(existing_subtasks)
    plan_file = cfg.state_dir / "plans" / (
        f"{task['id']}-ext-{next_subtask_seq}.json" if is_extension else f"{task['id']}.json"
    )
    is_single_repo = str(task.get("repo") or "CROSS").strip().upper() != "CROSS" and task.get("repo") in cfg.repos
    target_repos = (
        {task["repo"]: cfg.repos[task["repo"]]}
        if is_single_repo
        else cfg.repos
    )
    repos_desc = "\n".join(
        f"- `{name}`: `{r.path}` (base=`{r.default_base}`" + (f", AGENTS=`{r.agents_md}`" if r.agents_md else "") + ")"
        for name, r in target_repos.items()
    )
    profiles_desc = _format_profiles_desc(cfg)
    attachments = task.get("attachments") or []
    task_refs_dir = cfg.tasks_dir / task["id"] / "refs"
    att_block = ""
    if attachments:
        att_lines = "\n".join(f"  - `{p}`" for p in attachments)
        ref_note = (
            f"\n  - 自包含副本在 `{task_refs_dir}`，子任务直接引用此路径，不要跨任务 `artifact` 或依赖已完成前序任务。"
            if task_refs_dir.exists()
            else ""
        )
        att_block = "\n- 附件（直接读取并按需写入子任务 prompt）：\n" + att_lines + ref_note

    active_txt = active_scopes_summary.strip()
    if active_txt and len(active_txt) > 1800:
        active_txt = active_txt[:1800].rstrip() + "\n...（其余写集已截断，完整列表可查 `herdr-fleet status`）"
    active_block = (
        f"\n## 其他活跃任务占用写集（避免冲突，必要时在 `depends_on` 填对方完整子任务 ID）\n{active_txt}\n"
        if active_txt
        else ""
    )

    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""

    ext_block = ""
    apply_flags = ""
    if is_extension:
        apply_flags = " --append"
        task_subs = [s for s in (existing_subtasks or []) if s.get("subtask_kind", "task") == "task"]
        existing_lines: list[str] = []
        # Keep recent 10 subtasks with concise summaries; compact older ones to 1-line index to prevent ext-brief bloat
        older_cutoff = max(0, len(task_subs) - 10)
        if older_cutoff > 0:
            older_ids = ", ".join(f"`{s['id']}`({s['repo']})" for s in task_subs[:older_cutoff])
            existing_lines.append(f"- 早期已完成子任务 ({older_cutoff} 个，均已合入集成分支): {older_ids}")
        for s in task_subs[older_cutoff:]:
            arts = ", ".join((s.get("artifacts") or [])[:2])
            art_s = f" | 产物: {arts}" if arts else ""
            raw_sum = str(s.get("summary") or "").strip().replace("\n", " ")
            sum_s = f" — {raw_sum[:100]}{'…' if len(raw_sum) > 100 else ''}" if raw_sum else ""
            existing_lines.append(
                f"- `{s['id']}` [{s['status']} | {s['repo']}] {s['title']}{sum_s}{art_s}"
            )
        ext_req_section = (
            f"\n### 本次追加延展需求\n{extension_requirement.strip()}\n"
            if extension_requirement.strip()
            else ""
        )
        ext_block = (
            f"\n## 已有子任务（延展模式：禁覆盖已完成项，新 ID 从 `s{next_subtask_seq}` 递增，基于 `fleet/{task['id'].lower()}-integration`）\n"
            + "\n".join(existing_lines)
            + f"{ext_req_section}\n"
        )

    raw_task_desc = str(task.get("description") or "").strip()
    if is_extension and len(raw_task_desc) > 2500:
        task_desc_display = raw_task_desc[:2500].rstrip() + "…（历史任务描述已截断）"
    else:
        task_desc_display = raw_task_desc

    return f"""你是任务 `{task['id']}` 的只读并行拆解 Planner{'（延展模式）' if is_extension else ''}，**严禁修改任何仓库源码**。

## 任务
- Task: `{task['id']}` (`{task['repo']}`) — {task['title']}{att_block}
- 需求：
{task_desc_display}
{ext_block}{ctx_section}{active_block}
## 仓库与可用档位
{repos_desc}
{profiles_desc}

{_TASK_ACCEPTANCE_REDLINE_BLOCK}

## 拆解规则
1. 先读涉及仓库的 `AGENTS.md`、附件与关键源码；如依赖前序任务文档，先 `herdr-fleet snapshot-ref {task['id']} <旧任务ID或路径>` 复制到专属 `refs/` 再引用。
2. 遵循「串行契约底座 → 写集 100% 正交并行实现 → 串行任务级集成验收（标 `acceptance_tier: "task_acceptance"`）」拆分；工程方案自主收敛，禁抛「方案选择题」；严守上方纲领职责边界。
3. 专注拆解与契约边界，**不自行堆砌 `test_cases`**（留空由独立资深 QA Agent 基于源码设计）；每项明确 `modules`、`scope_summary`（≤260 字）、`write_scope`（同仓并行零重叠）、`acceptance_tier`（`unit`/`task_acceptance`）与 `qa_mode`（`pre_impl` 编码前出题 / `post_design` 纯设计文档实码对抗审计 / `none`）。
4. **任务书精简四段式（`plan apply` 硬门禁）**：每条 `prompt` 目标 800–2,000 字（硬上限 **3,000 字**），只写「目标(1-2句) + 对外契约/边界 + 关键不变量/禁区 + 必读 `path:symbol` 指针」；**禁写函数体 `if/else` 伪代码、禁抄源码已有常量/正则清单、禁复述系统简报与全局纲领红线、禁同篇反复复读或跨子任务复制粘贴**；多目标请拆子任务，确有不可压缩的大段 Schema/协议表请落盘 `{task_refs_dir}/<id>_spec.md` 后在 `prompt` 仅留路径指针。
{_format_routing_rules(cfg)}
5. 写入 `{plan_file}` 并执行：
{_format_plan_json_example(cfg)}
```bash
python3 -m json.tool {plan_file} > /dev/null
herdr-fleet plan apply {task['id']} {plan_file}{apply_flags}
herdr-fleet dispatch --task {task['id']}
herdr-fleet planner-done {task['id']}
```"""


def build_followup_prompt(
    task: dict[str, Any],
    subtask: dict[str, Any],
    *,
    deliverable_name: str = "",
    deliverable_path: str = "",
    question: str = "",
    attachments: list[str] | None = None,
    parent_summaries: list[str] | None = None,
    repo: RepoConfig | None = None,
    task_description: str = "",
    task_attachments: list[str] | None = None,
    involved_repos: list[dict[str, str]] | None = None,
    cfg: FleetConfig | None = None,
    context_block: str = "",
    next_subtask_seq: int = 1,
) -> str:
    """Self-contained interactive brief for a task-wide or deliverable-anchored derived conversation agent."""
    is_task_wide = not str(deliverable_path or "").strip()
    target_doc_line = (
        f"- 对话范围：**整个任务 `{task['id']}` 全量上下文**（原始需求、全部子任务进展与交付产物、相关仓库与集成分支）"
        if is_task_wide
        else f"- 重点展开的成果文件：`{deliverable_path}`（{deliverable_name}）（同时继承整个任务 `{task['id']}` 的上下文）"
    )
    repo_lines = (
        f"- 主工作仓库：`{repo.name}`（隔离 worktree：`{subtask.get('worktree_path', '')}`，分支：`{subtask.get('branch', '')}`，已继承集成分支最新成果）\n"
        f"- 规范参考：`{repo.agents_md or '（无）'}`；如需编译/测试请走 `herdr-fleet build-lock {repo.name} -- <cmd>`"
        if repo
        else f"- 工作目录：`{subtask.get('worktree_path', '')}`"
    )
    involved_block = ""
    if involved_repos:
        inv_lines = [
            f"- `{r['name']}`: 路径=`{r['path']}`，集成分支=`{r['integration_branch']}`"
            + (f"，AGENTS.md=`{r['agents_md']}`" if r.get("agents_md") else "")
            for r in involved_repos
        ]
        involved_block = "## 本任务涉及的全部仓库与集成分支\n" + "\n".join(inv_lines)

    desc_text = (task_description or task.get("description") or "").strip()
    desc_block = f"## 原任务需求描述\n{desc_text}" if desc_text else ""

    orig_atts = [str(a).strip() for a in (task_attachments or task.get("attachments") or []) if str(a).strip()]
    orig_att_block = (
        "## 原任务附件\n" + "\n".join(f"- `{a}`" for a in orig_atts)
        if orig_atts
        else ""
    )

    parent_block = (
        "## 原任务子单元状态与交付摘要\n" + "\n".join(f"- {ln}" for ln in parent_summaries)
        if parent_summaries
        else ""
    )
    att_block = ""
    if attachments:
        att_block = "## 用户本次附带文件\n" + "\n".join(f"- `{a}`" for a in attachments)

    ctx_block = context_block.strip()
    fleet_caps_block = ""
    if cfg is not None:
        all_repos_lines = "\n".join(f"- `{name}`: `{r.path}` (base=`{r.default_base}`)" for name, r in cfg.repos.items())
        fleet_caps_block = (
            "## 可用仓库与模型档位（用于任务延展拆解）\n"
            f"{all_repos_lines}\n\n"
            f"{_format_profiles_desc(cfg)}"
        )

    if question.strip():
        user_opening = f"## 用户的首轮问题 / 展开方向\n{question}"
    elif is_task_wide:
        user_opening = (
            f"## 用户的首轮指令\n"
            f"请先通读任务 `{task['id']}` 的原始需求、全部子任务进展与关键交付产物，"
            f"用简洁要点总结整体现状、关键改动与潜在问题，然后保持交互待命，等待我围绕整个任务继续讨论、追问或下达延展需求。"
        )
    else:
        user_opening = (
            "## 用户的首轮指令\n"
            "请先精读上述重点成果文件，用简洁要点总结核心结论与关键决策点，"
            "然后保持交互待命，等待我继续深入追问或下达延展需求。"
        )

    sections = [
        s
        for s in (desc_block, orig_att_block, involved_block, parent_block, ctx_block, fleet_caps_block, att_block, user_opening)
        if s
    ]
    body_sections = "\n\n".join(sections)
    tid = task["id"]
    ext_plan_file = (
        str(cfg.state_dir / "plans" / f"{tid}-ext-{next_subtask_seq}.json")
        if cfg is not None
        else f"/tmp/{tid}-ext-{next_subtask_seq}.json"
    )

    return f"""[Herdr Fleet 任务衍生对话子 Agent]
- 来源任务：`{task['id']}` — {task['title']}（`{task['repo']}`，当前状态：`{task.get('status', '')}`）
- 衍生会话 ID：`{subtask['id']}`
{target_doc_line}
{repo_lines}

{body_sections}

## 交互工作模式与任务延展协议（重要）
1. **纯讨论 / 调研 / 解释 / 极小单行文档微调**：直接在本会话回复或在当前隔离分支处理即可；回答完每轮问题后自然等待用户下一轮输入，**不要自行退出**。
2. **一旦用户在对话中提出新的开发、功能追加、跨模块/跨仓修复、系统改造或需要多步执行与验证的实质任务（任务延展）**：
   - **严禁把延展开发/改造任务塞在当前单一衍生窗口里闷头写完，也严禁调用自身内置子 Agent（如 `invoke_subagent` 等）绕过 Herdr Fleet 看板偷偷执行**！必须转化为 `{task['id']}` 的正式增量 DAG 子任务，让 Fleet 集群并行派发、自动更新看板总子任务数（如 `4/4 → 4/N`）并将 `{task['id']}` 状态从「已完成」切回执行中。
   - **延展方式 A（推荐，直接触发专属延展 Planner 自动拆分并派发）**：
     ```bash
     herdr-fleet extend {task['id']} "用清晰要点写明本次延展的新增需求、涉及仓库与验收目标"
     ```
   - **延展方式 B（你已掌握全部代码细节、直接拆分增量 DAG 并派发）**：
     将新增子任务（编号从 `s{next_subtask_seq}` 起递增，含 `modules`、`scope_summary`、`write_scope`、`depends_on`、`acceptance_tier`、`profile`、`prompt`、`test_cases`、`verify_cmd`）写入 `{ext_plan_file}`，然后执行：
     ```bash
     python3 -m json.tool {ext_plan_file} > /dev/null
     herdr-fleet plan apply {task['id']} {ext_plan_file} --append
     herdr-fleet dispatch --task {task['id']}
     ```
   - 触发延展后向用户简短汇报「已为 `{task['id']}` 追加延展任务（新子任务或延展 Planner 已启动，看板任务总数与状态已同步更新）」，并继续保持待命。
   - **延展子任务自动监听与唤醒（无需轮询等待）**：触发 `extend` 或 `plan apply --append` 追加延展子任务后，系统会自动为当前活跃衍生会话挂接监听；待延展子任务全部完成，或任一出现 `blocked`/`failed` 时，会自动向本会话推送结构化通知/唤醒。你无需轮询等待，收到唤醒后及时汇总延展结果并向用户汇报，或同步阻塞/失败情况并协助排查决策。
   - **若用户明确要求「基于当前对话 / 当前方案另开一个独立新任务」**（而非延展 `{task['id']}`）：不要让用户手动挑选引用资料，直接自主整理本次对话沉淀的需求与关键结论（如有新整理的文档先写盘保存），然后执行：
     ```bash
     herdr-fleet submit --ref-task {task['id']} --title "新任务标题" "完整需求、技术方案与验收标准"
     ```
     （如对话中新生成了方案/规格文件，追加 `--attach <文件路径>`）。系统会自动把 `{task['id']}` 的报告、产物文档与附件复制到新任务自己的 `refs/` 目录，之后随时删除 `{task['id']}` 也不会影响新任务。
3. **提交文件自动筛选规范（重要）**：在执行 `git commit` 或帮用户整理提交内容时，**严禁使用 `git add -A` / `git add .` 盲目全量暂存**。提交前必须逐项审查 `git status`，自动筛除并忽略临时测试/验证脚本（如 `local/`、`tmp/`、`scratch/`、`tmp_*`、`repro_*`、`probe_*`、`debug_*`、`verify_*`、`smoke_*`、`test_tmp*`、`test_manual*`、`*.log`、`*.bak`、`*.orig`、`__pycache__/`、临时排查报告等），仅暂存与正式需求直接相关的源码、配置与长期保留的回归测试。
4. 当用户明确表示本次衍生对话可以收口归档时，如有代码/文档改动先按上述规范精准 `git commit`，再执行：
```bash
herdr-fleet report {subtask['id']} \\
  --status done \\
  --summary "一句话总结本次衍生讨论/补充产出的结论" \\
  --artifacts "新增或修改的文件路径（逗号分隔，无改动可省略）"
```"""


def _format_artifact_list(value: Any) -> str:
    """Render artifacts/scope lists as a stable comma-joined string."""
    if not value:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (list, tuple, set)):
        return ", ".join(str(x).strip() for x in value if str(x).strip())
    return str(value).strip()


def _format_test_case_stats(test_cases: Any) -> str:
    """Render pass statistics for a subtask's test case list."""
    if not isinstance(test_cases, list) or not test_cases:
        return ""
    passed = sum(
        1
        for tc in test_cases
        if isinstance(tc, dict) and str(tc.get("status") or "").strip().lower() in ("pass", "passed")
    )
    return f"用例 {passed}/{len(test_cases)} pass"


def _format_watched_sub_line(sub: dict[str, Any]) -> str:
    """Single-line summary of a watched extension subtask for wakeup messages."""
    sid = str(sub.get("id") or "?")
    repo = str(sub.get("repo") or "-")
    status = str(sub.get("status") or "unknown").strip().lower() or "unknown"
    commit = str(sub.get("merged_commit") or "").strip()
    summary = str(sub.get("summary") or sub.get("title") or "（无摘要）").strip()
    line = f"- `{sid}` ({repo}) 状态=`{status}`"
    if commit:
        line += f" commit=`{commit}`"
    line += f": {summary}"
    arts = _format_artifact_list(sub.get("artifacts"))
    if arts:
        line += f" | 产物: {arts}"
    stats = _format_test_case_stats(sub.get("test_cases"))
    if stats:
        line += f" | {stats}"
    return line


def build_followup_extension_wakeup_prompt(
    followup_sub: dict[str, Any],
    watched_subs: list[dict[str, Any]],
    *,
    outcome: str = "done",
    alerted_subtasks: list[dict[str, Any]] | None = None,
    integration_branches: list[str] | None = None,
) -> str:
    """Structured wakeup message for a derived followup chat watching extension subtasks."""
    fid = str(followup_sub.get("id") or "followup")
    task_id = str(followup_sub.get("task_id") or "").strip()
    watched = [s for s in (watched_subs or []) if isinstance(s, dict)]
    if not task_id and watched:
        task_id = str(watched[0].get("task_id") or "").strip()
    task_line = f"- 衍生会话：`{fid}`" + (f"（来源任务：`{task_id}`）" if task_id else "")

    if str(outcome or "").strip().lower() != "done":
        alerted = [s for s in (alerted_subtasks or []) if isinstance(s, dict)]
        if not alerted:
            alerted = [
                s
                for s in watched
                if str(s.get("status") or "").strip().lower() in ("blocked", "failed")
            ]
        if alerted:
            alerted_lines: list[str] = []
            for sub in alerted:
                status = str(sub.get("status") or "unknown").strip().lower() or "unknown"
                summary = str(sub.get("summary") or sub.get("title") or "（无摘要）").strip()
                line = f"- `{sub.get('id', '?')}` ({sub.get('repo', '-')}) 状态=`{status}`: {summary}"
                scope = _format_artifact_list(sub.get("scope_violations"))
                if scope:
                    line += f"\n  - 范围越界：{scope}"
                alerted_lines.append(line)
            alerted_block = "\n".join(alerted_lines)
        else:
            alerted_block = "- （未提供具体异常子任务，请结合下方全部子任务总览排查）"

        overview_lines = [_format_watched_sub_line(s) for s in watched]
        overview_block = "\n".join(overview_lines) or "- （当前没有被监听的延展子任务）"
        return f"""[Herdr Fleet 延展子任务阻塞/失败提醒]
{task_line}
- 结果：至少一个被监听的延展子任务进入 `blocked`/`failed`，需要优先处理。

## 异常子任务（优先关注）
{alerted_block}

## 全部被监听延展子任务当前总览
{overview_block}

系统将继续监听其余延展子任务，待全部完成或再次出现阻塞/失败时自动推送通知/唤醒本会话，**无需轮询等待**。请立即向用户同步上述阻塞/失败原因与影响范围，并协助排查、决策或下达纠偏。"""

    branch_list = [str(b).strip() for b in (integration_branches or []) if str(b).strip()]
    branch_block = (
        "## 涉及的集成分支\n" + "\n".join(f"- `{b}`" for b in branch_list) + "\n\n"
        if branch_list
        else ""
    )
    sub_lines = [_format_watched_sub_line(s) for s in watched]
    sub_block = "\n".join(sub_lines) or "- （未被监听的延展子任务列表为空，请按看板实际状态汇总）"
    return f"""[Herdr Fleet 延展子任务全部完成唤醒]
{task_line}
- 结果：全部被监听的延展子任务已进入终态（`done`/`dismissed`）。

## 延展子任务交付清单
{sub_block}

{branch_block}请基于以上交付与测试通过情况，汇总本次延展的全部结果，并直接向用户汇报（如可推进合并推送或已具备下一轮讨论条件，请一并给出明确下一步建议）。当前会话无需轮询等待，可继续响应用户后续指令。"""


def build_agent_attachment_prompt(message: str, attachments: list[str] | None = None) -> str:
    parts: list[str] = []
    if message.strip():
        parts.append(message.strip())
    if attachments:
        att_lines = "\n".join(f"- `{p}`" for p in attachments)
        parts.append("附带以下本地文件，请直接读取查看：\n" + att_lines)
    return "\n\n".join(parts)


def _format_test_cases_md(test_cases: list[dict[str, Any]], *, max_field_chars: int = 240) -> str:
    if not test_cases:
        return (
            "（当前无预设 QA 验收用例契约。纯方案设计节点按设计交付；"
            "编码节点请基于源码自证关键不变量，不得自拟正式 QA 契约。）"
        )
    lines: list[str] = []
    for tc in test_cases:
        tid = tc.get("id") or "TC"
        kind = tc.get("kind") or "unit"
        fidelity = tc.get("fidelity") or ""
        dimension = tc.get("dimension") or ""
        mocks = tc.get("mocks") or []
        src = tc.get("source") or "planner"
        st = tc.get("status") or "planned"
        title = str(tc.get("title") or "").strip()[:140]
        scenario = str(tc.get("scenario") or "").strip()
        expected = str(tc.get("expected") or "").strip()
        if max_field_chars > 0:
            if len(scenario) > max_field_chars:
                scenario = scenario[:max_field_chars].rstrip() + "…"
            if len(expected) > max_field_chars:
                expected = expected[:max_field_chars].rstrip() + "…"
        tags = [kind]
        if fidelity:
            tags.append(fidelity)
        if dimension:
            tags.append(dimension)
        tags.extend([st, src])
        line = f"- `{tid}` [{' | '.join(tags)}] **{title}**"
        if scenario:
            line += f"\n  - 场景：{scenario}"
        if expected:
            line += f"\n  - 预期：{expected}"
        if mocks:
            line += f"\n  - 模拟/桩边界：{', '.join(str(m) for m in mocks)}"
        if tc.get("review_note"):
            rnote = str(tc["review_note"]).strip()
            line += f"\n  - 验收意见：{rnote[:200]}{'…' if len(rnote) > 200 else ''}"
        lines.append(line)
    return "\n".join(lines)


def build_worker_prompt(
    task: dict[str, Any],
    subtask: dict[str, Any],
    repo: RepoConfig,
    report_file: Path,
    *,
    upstream_handoffs: list[dict[str, Any]] | None = None,
    sibling_scopes: list[tuple[str, str, list[str]]] | None = None,
    context_block: str = "",
) -> str:
    scope_items = subtask.get("write_scope") or []
    scope_text = ", ".join(scope_items) if scope_items else "（未限定，改动前请谨慎确认范围）"
    modules_text = ", ".join(f"`{m}`" for m in (subtask.get("modules") or [])) or "（自动按仓库/路径匹配）"
    scope_summary = str(subtask.get("scope_summary") or "").strip()
    scope_summary_line = f"- 职责边界说明：{scope_summary}\n" if scope_summary else ""
    dep_items = subtask.get("depends_on") or []
    deps_text = ", ".join(dep_items) if dep_items else "无"
    verify_block = (
        f"- 建议验收命令（务必加构建锁）：`herdr-fleet build-lock {repo.name} -- {subtask['verify_cmd']}`"
        if subtask.get("verify_cmd")
        else f"- 如需编译/跑测试，请务必通过构建锁串行执行：`herdr-fleet build-lock {repo.name} -- <命令>`"
    )
    repo_check_line = (
        f"- 提交/收口前检查：`{repo.repo_check_cmd}`" if repo.repo_check_cmd else ""
    )

    handoff_lines: list[str] = []
    if upstream_handoffs:
        handoff_lines.append("## 前置已完成子任务交接（代码已合入当前分支基线）")
        for up in upstream_handoffs:
            arts = ", ".join(up.get("artifacts") or []) or "（未列出）"
            commit = f" @ {up['merged_commit']}" if up.get("merged_commit") else ""
            handoff_lines.append(
                f"- `{up['id']}` ({up['repo']}{commit}): {up.get('summary') or up['title']} | 产物: {arts}"
            )
    handoff_block = "\n".join(handoff_lines)

    sibling_lines: list[str] = []
    if sibling_scopes:
        sibling_lines.append("## 其他并行子任务负责范围（严禁越界代写或修改）")
        for sid, srepo, sscopes in sibling_scopes:
            sc = ", ".join(sscopes) if sscopes else "（未限定）"
            sibling_lines.append(f"- `{sid}` ({srepo}): {sc}")
        sibling_lines.append(
            f"- 若执行中发现临时缺少上述某子任务的产出，**不要自己重做**，立刻执行："
            f"`herdr-fleet wait-for {subtask['id']} --on <依赖子任务ID,...> --reason \"说明缺少什么\"` "
            f"后停止操作等待系统自动唤醒。"
        )
    sibling_block = "\n".join(sibling_lines)

    ctx_section = (
        f"## 必守架构与模块纲领（自动按模块注入 — 最高优先级约束）\n{context_block}\n"
        if context_block.strip()
        else ""
    )

    test_cases = subtask.get("test_cases") or []
    qa_mode = str(subtask.get("qa_mode") or "").strip()
    test_cases_md = _format_test_cases_md(test_cases)
    test_results_file = f"local/{task['id']}-{subtask['id']}/test_results.json"

    is_task_acceptance, acceptance_tier_label, min_fidelity = _acceptance_tier_label(
        subtask, task=task
    )
    if is_task_acceptance:
        task_acceptance_block = f"""## 任务级收口验收（Integrator）实盘红线 — P0 一票否决
- 本子任务判定为**任务级收口验收节点**（`acceptance_tier`：`{acceptance_tier_label}`），系统最低真实度门禁为 **`{min_fidelity}`**，不得低于该等级交付。
- **必须实盘驱动真实进程 / 真实容器 / 真实客户端 / 真实协议全链路跑通**；严禁用 Mock、Stub、FakeRuntime、回环桩（如 `LoopbackAdminStub`/`LoopbackStub`）或手工构造理想 JSON 假响应替代可运行的真实组件。
- **唯一隔离例外**：仅允许对不可逆外部生产写副作用做 `external_write_isolation:*` / 测试表 / `dry_run` 隔离；严禁借此连带 Mock 核心链路。
- 系统在 `test-plan`、`qa-publish`、`test-review` 与 `report --status done` 均设结构化硬门禁：违规模拟、真实度不达标或缺环境 `INCONCLUSIVE` 却标 `done` 会被自动拦截。
- 若客观缺少必要实盘环境/凭证/镜像，**必须上报** `herdr-fleet report {subtask['id']} --status blocked --summary "缺失上下文：..."` 索要环境，严禁降级凑绿或虚报通过。
"""
    else:
        task_acceptance_block = """## 单元层验收边界（允许 L1/L2，禁止包装成全链路实测）
- 本子任务为**单元/底层节点**（`acceptance_tier` 判定：`unit`）：允许以 `L1/L2` 单测与局部故障注入聚焦局部不变量、边界与异常恢复，不强制重型 E2E。
- 仍须严格落实上方独立资深 QA Agent 下发的硬验收契约；但**严禁把局部桩/无头结果包装成“任务级全链路实测”或“零 Mock”**，任务级实盘收口由独立的 Integrator 收口节点负责。
"""

    corrections = subtask.get("corrections") or []
    corr_block = ""
    if corrections:
        corr_lines = [
            f"- [{c.get('ts', '')} | {c.get('author', 'user')}] {c.get('message', '')}"
            for c in corrections
        ]
        corr_block = "## 已下发的纠偏约束（必须严格落实）\n" + "\n".join(corr_lines) + "\n"

    fidelity_card_note = (
        "- 凡涉及「端到端 / E2E / 全链路 / 多客户端 / 多端协同 / 热更 / 重载 / 视觉」，"
        "`--checks` 必须附精简《测试真实度声明卡》（最高等级 `L0–L5`、真实运行组件、Mock/绕过项、未测盲区、日志/截图物证路径），"
        "严禁把无头或局部桩包装成全真验收，严禁跑完删除已归档物证。"
    )
    if qa_mode == "post_design":
        rejected_cases_block = (
            f"""
本子任务同时携带 `test_cases`（通常来自 QA `needs_revision` 打回后追加的对抗证伪用例），这些用例同样是硬验收契约：必须逐条执行、严禁删改降级，并在 `--checks` / `test_results` 中回传每条真实状态与证据：
{test_cases_md}
"""
            if test_cases
            else ""
        )
        qa_contract_block = f"""## 独立资深 QA Agent 设计审计（本子任务为纯方案/架构设计节点）
本子任务 `qa_mode == "post_design"`：它是**纯方案/架构设计节点**，不承担实现编码，也不自行设计测试用例（若 QA 已下发对抗证伪用例，则必须逐条执行）。
- 必须基于真实仓库源码、配置、协议与部署实盘，产出**可执行、无空泛臆测**的具体设计文档（字段/接口/状态机/迁移/并发与失败路径等逐项落到实码）；严禁只写高层口号或凭空假设 API 已存在。
- 设计文档提交并 `herdr-fleet report {subtask['id']} --status done ...` 上报后，系统将自动派发独立资深 QA Agent 对设计细则执行零信任实码对抗验证，并给出 `approved` / `needs_revision` 裁决。
- 若设计所需的业务规则或环境事实确实缺失，严禁臆造：上报 `--status blocked --summary "缺失上下文：..."`，或在 `--checks` 中如实声明缺口。
{rejected_cases_block}{fidelity_card_note}"""
    elif test_cases:
        qa_contract_block = f"""## 独立资深 QA Agent 下发的验收测试用例契约（硬验收契约）
以下用例由独立资深 QA Agent 基于功能目标、技术方案与真实源码设计，是必须逐条满足的硬验收契约：
{test_cases_md}

**执行要求：**
1. 逐条满足上述用例，**严禁私自删改用例、放宽预期、降级 `fidelity` 真实度或替换 `mocks` 边界**；用例锁定的场景/预期以 QA 契约为准。
2. 完工时把每条用例的真实执行状态写入 `{test_results_file}`，字段含 `status`（`pass`/`fail`/`skipped`）、`evidence`（验证输出/测试函数名/物证路径）与实际 `mocks`，并通过 `herdr-fleet report {subtask['id']} --test-results {test_results_file}` 随主报告一并上报；未真实执行的用例必须标 `skipped` 并写明客观原因，严禁伪造 `pass`。
3. 若发现 QA 用例存在不可满足的客观环境缺口或业务规则缺失，**严禁伪造通过**：上报 `--status blocked --summary "缺失上下文：..."`，或在 `--checks` / `test_results` 中如实声明并给出可复核证据。
4. 无需（也严禁）自行出题（不要编写 `test_plan.json`、也不要执行任何测试计划自行上报命令）；QA 用例契约即验收基准。如确有用例未覆盖的关键风险，可在 `test_results` 的 `evidence` 中补充说明，由 QA/用户决定是否追加契约。
{fidelity_card_note}"""
    else:
        qa_contract_block = f"""## 测试用例与验收契约
{test_cases_md}
- 本子任务当前无独立资深 QA Agent 下发的用例契约：实现类节点请基于功能目标、技术方案与真实源码自证关键不变量、边界与异常恢复，并在 `--checks` / `test_results` 中如实给出验证证据；设计文档节点按设计节点要求交付。
- **不要自行出题（不要编写 `test_plan.json`，也不要执行测试计划自行上报命令）**；如认为用例契约缺失导致验收标准不清，上报 `--status blocked --summary "缺失上下文：..."` 精准索要，不要自拟正式契约蒙混过关。
{fidelity_card_note}"""

    return f"""[Herdr Fleet 子任务派工]
- Task: `{task['id']}` — {task['title']} | Subtask: `{subtask['id']}` — {subtask['title']}
- 仓库: `{repo.name}`（worktree: `{subtask.get('worktree_path', '')}`，分支: `{subtask.get('branch', '')}`）
- 模块: {modules_text} | 前置依赖: {deps_text}
{scope_summary_line}- Write Scope（严禁越界）: {scope_text}

{ctx_section}{corr_block}## 工程约束
- 遵守上方纲领与 `{repo.agents_md or '仓库规范'}`，临时文件统一放 `local/{task['id']}-{subtask['id']}/` 并在提交前清理。
- 构建: {repo.build_hint}
{verify_block}
{repo_check_line}
- 完成后精准 `git commit`（禁 `git add -A`/`.` 暂存临时脚本与 `local/`）。

{handoff_block}

{sibling_block}

## 本次具体任务
{subtask.get('prompt', '')}

{task_acceptance_block}

{qa_contract_block}

- **用例 ID 复用与 `replaces` 收敛**：上报 `test_results` 优先复用原 ID；拆分/改名 Planner 占位须声明 `"replaces": [...]`；`user`/`reviewer`/`qa` 固定用例不可替代；合并后存在非 `pass` 将被 `report --status done` 拦截。

## 汇报协议
```bash
herdr-fleet report {subtask['id']} --status done \\
  --summary "一句话总结改动内容与结果" \\
  --artifacts "关键文件/commit/物证路径" \\
  --checks "校验结果（E2E/视觉附测试真实度声明卡）" \\
  --test-results {test_results_file}
```
阻塞时改 `--status blocked`（越界格式：`范围越界：需改 <文件>；原因：<一句说明>`；缺上下文格式：`缺失上下文：<缺哪条规则/归属/环境>；补齐后按 <行为> 落地`；详细日志可选写入 `{report_file}`）。"""


def build_test_review_prompt(
    task: dict[str, Any],
    subtask: dict[str, Any],
    *,
    context_block: str = "",
    all_subtasks: list[dict[str, Any]] | None = None,
) -> str:
    """Brief for the full-context asynchronous Test-Case Reviewer agent."""
    target_repo = str(subtask.get("repo") or "")
    task_subs = [s for s in (all_subtasks or []) if s.get("subtask_kind", "task") == "task"]
    plan_overview_lines: list[str] = []
    other_repo_subs: list[str] = []
    for s in task_subs:
        is_target = s["id"] == subtask["id"]
        if not is_target and target_repo and s.get("repo") != target_repo and len(task_subs) > 8:
            other_repo_subs.append(f"`{s['id']}`({s['repo']})")
            continue
        marker = " ◀ [验收目标]" if is_target else ""
        ws_list = list(s.get("write_scope") or [])
        ws = ", ".join(ws_list[:4]) + (f" (+{len(ws_list) - 4})" if len(ws_list) > 4 else "") if ws_list else "未限定"
        raw_sc = str(s.get("scope_summary") or "").strip().replace("\n", " ")
        sc_sum = f" | 边界: {raw_sc[:80]}{'…' if len(raw_sc) > 80 else ''}" if raw_sc else ""
        plan_overview_lines.append(
            f"- `{s['id']}` [{s['repo']}] {s['title'][:60]} | ws: {ws}{sc_sum}{marker}"
        )
    if other_repo_subs:
        plan_overview_lines.append(f"- 其他仓库子任务 ({len(other_repo_subs)} 个): {', '.join(other_repo_subs[:12])}")
    plan_overview = "\n".join(plan_overview_lines) or "（无其他子任务）"
    tcs_md = _format_test_cases_md(subtask.get("test_cases") or [], max_field_chars=160)
    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""
    is_task_acceptance, acceptance_tier_label, min_fidelity = _acceptance_tier_label(
        subtask, task=task, all_task_subtasks=all_subtasks
    )
    acceptance_lines = [
        f"- acceptance_tier：`{acceptance_tier_label}`"
        + ("（任务级收口验收节点）" if is_task_acceptance else "（单元/底层节点）"),
    ]
    if is_task_acceptance:
        acceptance_lines.append(f"- 最低真实度门禁：**`{min_fidelity}`**（任务级实盘收口）")
    acceptance_text = "\n".join(acceptance_lines)
    raw_desc = str(task.get("description") or "").strip()
    desc_excerpt = raw_desc[:800] + ("…（任务描述已截断）" if len(raw_desc) > 800 else "")

    return f"""你是任务 `{task['id']}` 的只读资深 QA 测试用例验收 Agent（严禁改文件）。
快速评审 `{subtask['id']}` 提交的测试用例并上报退出。

## 原始任务
- `{task['id']}` (`{task['repo']}`) — {task['title']}
- 需求摘要：{desc_excerpt}
{ctx_section}
## 子任务拆分概览
{plan_overview}

## 待验收目标 `{subtask.get('id', '?')}`
- 标题：{subtask.get('title', '')} | 仓库：`{subtask.get('repo', '未标注')}` | 模块：{', '.join(subtask.get('modules') or []) or '-'}
- 边界：{subtask.get('scope_summary') or '-'} | Write Scope：{', '.join(subtask.get('write_scope') or []) or '未限定'}
{acceptance_text}
- 指令摘要：{subtask.get('prompt', '')[:1200]}

## 提交的测试用例
{tcs_md}

## 审查要点
1. **架构与纲领合规 + 范围不越界**：不违背全局/模块边界，不侵占兄弟子任务职责。
2. **多维覆盖与负向证伪**：覆盖主路径 + 关键边界/异常恢复，聚焦真正会返工的问题。
3. **测试真实度与防作弊透明性（`L0–L5`）**：`fidelity` 匹配待测风险，`mocks` 未抹掉待证伪风险，无 `set`/`emit` 跳步作弊。
4. **上下文缺口识别**：若偏差源于纲领缺规则，在 `--comment` 注明「缺失上下文：<具体项>」。
5. **P0 一票否决红线（任务级实盘，最高优先级）**：若目标为 `acceptance_tier: task_acceptance` / Integrator，须达 `{min_fidelity or 'L3/L4'}` 且实盘全链路运行；核心链路存在 Mock/Stub/FakeRuntime/回环桩/手写理想 JSON（除显式 `external_write_isolation:*` 不可逆外部生产写隔离外）或缺环境企图放行 `done`，一律判 `needs_revision` 并报 `blocked` 索要环境。
6. **用例 ID 复用与 `replaces` 收敛**：检查有无改名悬空 `planned` 占位、擅自替换 `user`/`reviewer`/`qa` 固定用例或漏报非 `pass`，发现即判 `needs_revision`。

## 验收上报命令
```bash
# 通过：
herdr-fleet test-review {subtask['id']} --status approved --comment "一句话结论"
# 需修订（自动推送纠偏给运行中子 Agent）：
herdr-fleet test-review {subtask['id']} --status needs_revision \\
  --comment "一句话直白指出偏航/真实度或覆盖缺口及改法" \\
  --add-tests '[{{"id":"TC-R1","title":"标题","scenario":"场景","expected":"预期","kind":"integration","fidelity":"L2","dimension":"fault","mocks":[]}}]'
```"""


def build_qa_design_prompt(
    task: dict[str, Any],
    target_subtasks: list[dict[str, Any]],
    cfg: FleetConfig,
    *,
    mode: str = "pre_impl",
    qa_subtask_id: str = "",
    target_id: str = "",
    context_block: str = "",
    all_subtasks: list[dict[str, Any]] | None = None,
    deliverable_paths: list[str] | None = None,
) -> str:
    """Brief for the independent senior QA Agent: pre-implementation test design or zero-trust design audit."""
    normalized_mode = str(mode or "pre_impl").strip()
    if normalized_mode not in ("pre_impl", "post_design"):
        normalized_mode = "pre_impl"
    task_id = str(task.get("id") or "")
    target = str(target_id or "").strip() or task_id
    qa_sid = str(qa_subtask_id or "").strip() or f"{target}-qa"
    out_file = cfg.reports_dir / f"{qa_sid}-tests.json"

    targets = list(target_subtasks or [])
    dag_source = list(all_subtasks or targets)
    dag_lines: list[str] = []
    for s in dag_source:
        kind = s.get("subtask_kind", "task")
        marker = " ◀ [本次 QA 目标]" if any(t.get("id") == s.get("id") for t in targets) else ""
        mods = ", ".join(s.get("modules") or []) or "-"
        ws = ", ".join(s.get("write_scope") or []) or "未限定"
        qa_mode = s.get("qa_mode") or "-"
        extra = f" | {kind}" if kind != "task" else ""
        dag_lines.append(
            f"- `{s.get('id', '?')}` [{s.get('repo', '-')} | 模块: {mods} | qa_mode: {qa_mode}{extra}] "
            f"{s.get('title', '')} | write_scope: {ws}{marker}"
        )
    dag_overview = "\n".join(dag_lines) or "（未提供完整 DAG 概览，请以本次目标子任务清单与原始需求为准）"

    target_sections: list[str] = []
    if targets:
        for s in targets:
            sid = s.get("id") or "?"
            repo_name = str(s.get("repo") or "").strip()
            repo_cfg = cfg.repos.get(repo_name) if repo_name else None
            if repo_cfg is not None:
                repo_path = f"`{repo_cfg.path}`"
            elif repo_name:
                repo_path = f"（Fleet 配置未登记 `{repo_name}` 的本地路径；请按仓库名在工程根目录定位真实源码）"
            else:
                repo_path = "（未标注仓库；请依据 DAG 概览与原始需求定位真实源码）"
            mods = ", ".join(f"`{m}`" for m in (s.get("modules") or [])) or "（未标注）"
            ws = ", ".join(f"`{w}`" for w in (s.get("write_scope") or [])) or "（未限定）"
            prompt_text = str(s.get("prompt") or "").strip() or "（未提供技术方案，请以原始需求、DAG 概览与真实源码为准补齐理解）"
            sub_is_task_acceptance, sub_tier_label, sub_min_fidelity = _acceptance_tier_label(
                s, task=task, all_task_subtasks=dag_source
            )
            tier_line = f"- acceptance_tier：`{sub_tier_label}`" + (
                f"（任务级收口验收节点，系统判定最低真实度门禁 **`{sub_min_fidelity}`**，强制实盘）"
                if sub_is_task_acceptance
                else "（单元/底层节点，按 `L1/L2` 聚焦局部不变量）"
            )
            target_sections.append(
                f"""### `{sid}` — {s.get('title', '')}
- 仓库：`{repo_name or '未标注'}`（本地源码路径：{repo_path}）
- 归属模块：{mods}
- 职责边界：{s.get('scope_summary') or '（未填写）'}
- Write Scope：{ws}
- qa_mode：`{s.get('qa_mode') or 'pre_impl'}`
{tier_line}
- 技术方案与验收要点：
{prompt_text}"""
            )
        target_details = "\n\n".join(target_sections)
    else:
        target_details = "（未提供目标子任务明细；请依据完整 DAG 概览与原始需求覆盖全部待验收子任务，并在结论中说明。）"

    ctx_section = f"\n## 注入的 QA 架构与测试纲领上下文\n{context_block.strip()}\n" if context_block.strip() else ""
    attachments = task.get("attachments") or []
    att_block = (
        "\n- 原始需求附件与前序资料（请直接读取）：\n"
        + "\n".join(f"  - `{p}`" for p in attachments)
        if attachments
        else ""
    )
    deliverables = [str(p).strip() for p in (deliverable_paths or []) if str(p).strip()]
    deliverable_text = (
        "\n".join(f"- `{p}`" for p in deliverables)
        if deliverables
        else "（未提供 deliverable_paths：请以目标子任务 prompt 中约定的设计文档路径为准，并在裁决说明中注明实际审阅路径。）"
    )

    if normalized_mode == "pre_impl":
        if target == task_id:
            payload_example = (
                '{\n'
                '  "subtasks": {\n'
                '    "<subtask_id>": [\n'
                '      {"id": "TC-01", "title": "...", "scenario": "...", "expected": "...", '
                '"kind": "unit", "fidelity": "L1", "dimension": "happy", "mocks": []}\n'
                '    ]\n'
                '  }\n'
                '}'
            )
            publish_block = f"""- **批量发布（本任务整体 QA 设计，`target_id == task["id"]`）**
  - 输出文件：`{out_file}`（JSON 顶层必须为 `{{"subtasks": {{"<subtask_id>": [{{...}}]}}}}`，每个目标子任务给出 2~6 条用例）
  - JSON 格式示例：
```json
{payload_example}
```
  - 发布命令：
```bash
herdr-fleet qa-publish {target} --file {out_file} --summary "QA 用例设计：一句话说明覆盖的子任务与核心风险"
```"""
        else:
            payload_example = (
                '[\n'
                '  {"id": "TC-01", "title": "...", "scenario": "...", "expected": "...", '
                '"kind": "unit", "fidelity": "L1", "dimension": "happy", "mocks": []}\n'
                ']'
            )
            publish_block = f"""- **单子任务发布（目标为具体子任务 `{target}`）**
  - 输出文件：`{out_file}`（JSON 顶层必须为用例数组 `[{{...}}]`，给出 2~6 条用例）
  - JSON 格式示例：
```json
{payload_example}
```
  - 发布命令：
```bash
herdr-fleet qa-publish {target} --file {out_file} --summary "QA 用例设计：一句话说明覆盖的核心风险"
```"""
        mode_body = f"""## 模式：`pre_impl` 编码前验收用例设计
请先完整阅读各目标仓库的真实源码、配置、协议与各子任务技术方案，再按 `qa-test-framework` 5 步分析法（锁定用户旅程/系统不变量 → 画跨边界风险热力图 → 分层锁定真实度 → 6 维正交覆盖 → 反作弊与可复核物证）设计用例：
1. **底层单元/模块子任务**：聚焦 `L1/L2` 局部不变量、边界与异常恢复，不强行堆砌重型 E2E。
2. **任务级收口 Integrator 子任务**：强制匹配真实用户感知旅程，按影响面达到 `L3/L4/L5` 门禁（UI/画面/交互必须 `L4` 真渲染截图核验，后端主链路至少 `L3`）。
3. 为**每个目标子任务设计 2~6 条**（硬上限 10 条、单子任务总长 ≤ 3,000 字）反作弊高标准用例，字段必须含 `id`、`title`、`scenario`、`expected`、`kind`、`fidelity`（`L0`–`L5`）、`dimension`（`happy`/`state`/`boundary`/`fault`/`lifecycle`/`ux_sec`）、`mocks`；至少覆盖主路径 + 1 条关键边界/异常恢复，且 `mocks` 严禁抹掉本用例要证伪的风险。
   - **紧凑用例硬门禁（`qa-publish` 校验）**：每条 `scenario` / `expected` 控制在 **≤ 180 字**（硬上限 200 字），用紧凑断言表达、勿复述 prompt 原文；`mocks` 仅填短标签（如 `["none"]` / `["node_vm_render"]`，单条 ≤ 80 字，禁写长段解释）。
4. 用例必须可执行、断言可复核：优先断言最终业务状态、持久数据/跨端一致性与用户可见反馈；禁止只断言「未崩溃/接口 200」或依赖内部状态篡改跳步。
5. **P0 一票否决红线（任务级实盘）**：对 `acceptance_tier: task_acceptance` / Integrator 收口节点，用例必须以真实进程/容器/客户端/协议全链路实盘运行，且 `fidelity` 不得低于目标详情中系统判定的最低真实度；**严禁在用例 `mocks` 或 `scenario` 中用 Mock、Stub、FakeRuntime、回环桩或手写理想 JSON 替代核心组件**——仅允许对不可逆外部生产写副作用做隔离并以 `external_write_isolation:...` 显式标注。`herdr-fleet qa-publish` 存在结构化硬门禁，会自动拦截违规模拟用例。对底层 `unit` 节点则聚焦局部不变量与 `L1/L2`，不强凑重型 E2E。若客观缺少必要实盘环境/凭证/镜像，严禁臆造或降级放行，必须上报 blocked（`herdr-fleet qa-block`）索要环境。

{publish_block}"""
    else:
        mode_body = f"""## 模式：`post_design` 零信任实码对抗审计与证伪
本模式的审计对象是**纯方案/架构设计文档**，不是代码实现。请逐项对照仓库真实代码、配置、协议与部署实盘执行零信任证伪：
- **待审设计文档（deliverable_paths）**：
{deliverable_text}
- 必须对方案中的每个**接口假设、数据结构、状态机、迁移、并发时序、安全边界与 GC/引用闭包**逐一核验：文档声称的 API/字段/表/命令是否真实存在？版本与兼容策略是否成立？失败路径是否 fail-closed？是否存在实码冲突或设计漏洞？
- **P0 实盘可验收性审查（一票否决）**：若设计文档中的任务级验收方案企图用 LoopbackStub / FakeRuntime / Mock / 手写理想 JSON 替代可实跑的核心上下游或真实服务端/真实客户端，或试图以“环境缺口/未测盲区声明”放行 `done`，一律判 `needs_revision` 否决，并要求改为真实进程/容器/客户端/协议全链路实盘验收（**唯一例外**：仅允许不可逆外部生产写副作用以 `external_write_isolation:*` / 测试表 / `dry_run` 隔离，严禁借此连带 Mock 核心链路）；`herdr-fleet qa-publish --verdict approved` 对违规模拟用例有硬门禁拦截。若客观缺少必要实盘环境/凭证/镜像导致无法给出可实盘验收方案，严禁臆造通过，必须上报 blocked（`herdr-fleet qa-block`）索要环境。
- 禁止采信文档自述，必须给出真实源码文件/行号或实测命令作为证据；发现冲突即判 `needs_revision` 并写清打回点与修订要求。
- 产出对抗验证用例（JSON 顶层为用例数组 `[{{...}}]`，字段同 `pre_impl`）与裁决，输出文件为 `{out_file}`：
  - 通过：
```bash
herdr-fleet qa-publish {target} --verdict approved --file {out_file} --summary "零信任审计通过：一句话说明核验范围"
```
  - 发现实码冲突/设计漏洞需打回修订：
```bash
herdr-fleet qa-publish {target} --verdict needs_revision --file {out_file} --summary "需修订：一句话点明实码冲突/漏洞"
```"""

    return f"""[Herdr Fleet 独立资深 QA Agent 派工]
- Task: `{task_id}` — {task.get('title', '')}
- 目标仓库: `{task.get('repo', '')}`
- QA 子任务: `{qa_sid}`（模式：`{normalized_mode}`；目标：`{target}`）
- 需求描述：
{task.get('description', '')}{att_block}
{ctx_section}
## 你的角色与只读红线（最高优先级）
你是**独立资深 QA Agent**，拥有完整 QA 测试纲领与全局/模块架构上下文。你**严格只读**：严禁修改任何仓库源码、配置或提交 git 改动；严禁越界替 Worker 实现功能。你唯一的产物是测试用例/审计结论 JSON 与 CLI 发布动作。

## 本任务完整子任务 DAG 概览
{dag_overview}

## 本次 QA 目标子任务详情（含真实仓库路径与技术方案）
{target_details}

{mode_body}

## 缺失上下文阻塞通道
- 若确需的外部业务规则、架构归属或环境事实无法从仓库与纲领推导，**不要臆造通过**，上报：
```bash
herdr-fleet qa-block {target} --summary "缺失上下文：<具体缺什么>；补齐后将按 <对应行为与用例> 落地"
```
- 用例/审计结论中每条 `mocks` 与 `fidelity` 必须诚实披露真实与模拟边界；凡涉及视觉/多端协同/热更，不得用无头或局部桩冒充全真验收。

完成后按上方对应模式的命令发布结果并简短汇报覆盖范围与核心风险即可退出。"""


def build_correction_message(
    subtask_id: str,
    *,
    author: str = "user",
    comment: str = "",
    added_tests: list[dict[str, Any]] | None = None,
    scope_summary: str = "",
    write_scope: list[str] | None = None,
) -> str:
    """Format a concise mid-flight correction / test-constraint prompt for a live worker agent."""
    if author == "qa":
        who = "独立资深 QA Agent 对抗审计/用例约束更新"
    elif author == "user":
        who = "用户人工纠偏"
    else:
        who = "全量上下文验收 Agent 纠偏"
    lines = [f"[Herdr Fleet 实时纠偏与测试约束更新 — {subtask_id}]（来源：{who}）"]
    if comment.strip():
        lines.append(f"- 纠偏要求：{comment.strip()}")
    if scope_summary.strip():
        lines.append(f"- 更新后的职责边界：{scope_summary.strip()}")
    if write_scope:
        lines.append(f"- 更新后的 Write Scope：{', '.join(write_scope)}")
    if added_tests:
        lines.append("- 新增/修订必须覆盖的测试用例：")
        for tc in added_tests:
            tid = tc.get("id") or "TC"
            title = tc.get("title") or ""
            meta = [x for x in (tc.get("fidelity"), tc.get("dimension")) if x]
            meta_s = f" [{' | '.join(meta)}]" if meta else ""
            exp = f"（预期：{tc['expected']}）" if tc.get("expected") else ""
            lines.append(f"  - `{tid}`{meta_s} {title}{exp}")
    lines.append(
        f"请立刻按上述纠偏调整实现与测试，并在最终 `herdr-fleet report {subtask_id}` 时一并上报每条测试用例的验证结果。"
    )
    return "\n".join(lines)


def build_dependency_wakeup_prompt(
    subtask: dict[str, Any],
    completed_deps: list[dict[str, Any]],
    integration_branch: str | None = None,
) -> str:
    dep_lines = []
    for dep in completed_deps:
        arts = ", ".join(dep.get("artifacts") or []) or "（无）"
        commit = f" (commit {dep['merged_commit']})" if dep.get("merged_commit") else ""
        dep_lines.append(
            f"- `{dep['id']}` ({dep['repo']}){commit}: {dep.get('summary') or dep['title']} | 产物: {arts}"
        )
    merge_hint = (
        f"\n如依赖项与你在同一仓库，请先执行 `git merge --no-edit {integration_branch}` 同步上游已合入的代码再继续开发。"
        if integration_branch
        else ""
    )
    return (
        f"[Herdr Fleet 依赖就绪唤醒] 你之前等待的上游子任务已全部完成：\n"
        + "\n".join(dep_lines)
        + merge_hint
        + f"\n\n请继续完成 `{subtask['id']}`，完成后记得 `git commit` 并运行 `herdr-fleet report {subtask['id']} --status done ...`。"
    )


def build_merge_push_prompt(
    task: dict[str, Any],
    subtask: dict[str, Any],
    repo: RepoConfig,
    *,
    source_branch: str,
    target_branch: str,
    remote: str = "origin",
    extra_branches: list[str] | None = None,
    exclude_files: list[str] | None = None,
    parent_summaries: list[str] | None = None,
    note: str = "",
) -> str:
    """Self-contained brief for an automated Merge / Conflict-Resolution / Commit / Push agent."""
    extra_list = [b for b in (extra_branches or []) if b and b != source_branch]
    extra_line = (
        f"- 附加未合入子分支（按需一并合并）：{', '.join(f'`{b}`' for b in extra_list)}\n"
        if extra_list
        else ""
    )
    excl_list = [str(x).strip() for x in (exclude_files or []) if str(x).strip()]
    base_ref_expr = f"{remote.strip()}/{target_branch}" if remote.strip() else target_branch
    if excl_list:
        excl_lines = "\n".join(f"- `{p}`" for p in excl_list)
        exclude_block = (
            "## 已自动筛除/用户取消勾选的文件（严禁合入目标分支，必须剔除）\n"
            f"{excl_lines}\n"
            f"- 合并后、推送前必须将上述文件从本次改动中彻底剔除：\n"
            f"  - 若该文件原本不存在于 `{base_ref_expr}`：执行 `git rm -rf --ignore-unmatch -- <file>`；\n"
            f"  - 若该文件原本存在于 `{base_ref_expr}`：执行 `git checkout {base_ref_expr} -- <file>` 恢复原状；\n"
            f"  - 剔除后补交一次清晰的整理 commit（或 `--amend` 合并提交），确保 `git diff --name-only {base_ref_expr}..HEAD` 中不再包含上述任何文件。\n\n"
        )
    else:
        exclude_block = ""
    parent_block = (
        "## 原任务改动上下文（解决合并冲突时以此为准）\n"
        + "\n".join(f"- {ln}" for ln in parent_summaries)
        + "\n"
        if parent_summaries
        else ""
    )
    note_block = f"## 用户补充说明\n{note.strip()}\n\n" if note.strip() else ""
    repo_check_hint = (
        f"- 仓库提交前检查参考：`{repo.repo_check_cmd}`\n" if repo.repo_check_cmd else ""
    )
    remote_name = remote.strip()
    if remote_name:
        sync_base_step = (
            f"1. **拉取最新远端基线**：执行 `git fetch {remote_name}`。\n"
            f"   - 若 `refs/remotes/{remote_name}/{target_branch}` 存在，确保当前临时暂存分支与最新远端目标分支对齐：\n"
            f"     `git reset --hard {remote_name}/{target_branch}`\n"
            f"   - 若远端尚无 `{target_branch}`（准备新建目标分支），则确认本地 `{target_branch}` 存在时对齐本地，否则基于默认基线 `{repo.default_base}`。"
        )
        push_step = (
            f"5. **推送到远端目标分支 `{remote_name}/{target_branch}`**：\n"
            f"   - 执行：`git push {remote_name} HEAD:refs/heads/{target_branch}`\n"
            f"   - 若因远端刚刚有新提交导致 non-fast-forward 拒绝，执行 `git fetch {remote_name} && git merge --no-edit {remote_name}/{target_branch}`，"
            f"如有冲突再次解决并提交后重新推送（**严禁使用 `--force` / `--force-with-lease`**）。"
        )
        target_label = f"`{remote_name}/{target_branch}`"
    else:
        sync_base_step = (
            f"1. **确认本地目标分支基线**：当前仓库未配置远端 remote，确认本地 `{target_branch}` 存在时与其对齐（`git reset --hard {target_branch}`），否则基于 `{repo.default_base}`。"
        )
        push_step = (
            f"5. **更新本地目标分支 `{target_branch}`**：当前仓库未配置 remote，跳过 `git push`，直接执行下一步同步本地分支。"
        )
        target_label = f"本地分支 `{target_branch}`"

    live_retest_redline_block = f"""## 终态实盘验收与冲突复测红线（P0 一票否决）
- **推送前核实任务级收口验收已达标**：凡本任务含 `acceptance_tier: task_acceptance` / Integrator 收口节点，必须先确认其已在真实进程/容器/客户端/协议全链路上实盘跑通并通过，不得以核心链路 Mock、Stub、FakeRuntime、回环桩或手写理想 JSON 替代“验收通过”。
- **唯一隔离例外**：仅允许对不可逆外部生产写副作用做 `external_write_isolation:*` / 测试表 / `dry_run` 隔离；严禁借此连带 Mock 核心链路。
- **冲突解后的终态复测**：若本次合并过程中发生了真实源码冲突解决或额外代码补丁，**严禁仅凭 `L0/L1` 单体/契约单测或 Mock 桩直接 `git push`**，必须在最终合并提交上重跑对应的任务级实盘验收（含适用的 `L4` 真渲染 / 多端复验），通过后再推送。
- **缺环境即阻塞**：若客观缺少必要实盘环境/凭证/镜像，无法完成终态实盘复验，严禁硬推或标 `done`，必须上报 `herdr-fleet report {subtask['id']} --status blocked --summary "缺失上下文：..."` 索要环境。"""

    return f"""[Herdr Fleet 自动合并提交推送子 Agent]
- 来源任务：`{task['id']}` — {task['title']}
- 合并推送子任务 ID：`{subtask['id']}`
- 目标仓库：`{repo.name}`（主仓库路径：`{repo.path}`）
- 隔离工作目录（Worktree）：`{subtask.get('worktree_path', '')}`（暂存分支：`{subtask.get('branch', '')}`）
- 待合并来源分支：`{source_branch}`
{extra_line}- 目标合并与推送分支：`{target_branch}`（目标：{target_label}）
- 仓库规范：`{repo.agents_md or '（无）'}`
{repo_check_hint}
{exclude_block}{parent_block}
{note_block}{live_retest_redline_block}

## 标准执行流程（请全自动完成，无需等待人工确认）
{sync_base_step}
2. **合并任务改动分支**：
   - 在当前隔离 worktree 中执行：
     `git merge --no-ff {source_branch} -m "Merge {task['id']} ({source_branch}) into {target_branch}: {task['title']}"`
   - 如有上面列出的附加未合入子分支，逐一确认是否包含未合入提交（`git rev-list --count HEAD..<branch>`），有则一并合并。
3. **自主解决合并冲突（如有）**：
   - 若 `git merge` 出现冲突，用 `git status` 和 `git diff` 逐个检查冲突文件，结合上面的「原任务改动上下文」与上游最新代码语义正确解决每一处冲突（既不丢失上游最新改动，也不丢失本任务需求改动）。
   - 确认工作区中已无任何 `<<<<<<<` / `=======` / `>>>>>>>` 冲突标记，然后 `git add` 相关文件并完成 `git commit --no-edit`。
   - 若改动涉及编译/单测且冲突较复杂，建议用构建锁做一次快速验证：`herdr-fleet build-lock {repo.name} -- <最小编译或单测命令>`。
   - **发生真实冲突解决或额外补丁时，严禁仅凭 `L0/L1` 单测直接推送**：必须在最终合并提交上重跑对应任务级实盘验收（含适用的 `L4`/多端复验）通过后再进入推送步骤；缺实盘环境则上报 `--status blocked`。
4. **提交前自主挑选必要文件与剔除测试/临时文件（关键）**：
   - 用户只需选定目标分支，**由你全权自主判断并挑选实现本次任务所必需的正式文件提交**，无需等待或询问人工选择提交内容。
   - 执行 `git diff --name-status {base_ref_expr}..HEAD` 逐项审查所有将被推送的文件。
   - **必须剔除以下两类文件**（除非「用户补充说明」中明确要求保留）：
     1) **所有测试文件**：单元测试、集成测试、E2E 测试目录与文件（如 `tests/`、`test/`、`__tests__/`、`spec/`、`e2e/`、`fixtures/`、`test_*.*`、`*_test.*`、`*.test.*`、`*.spec.*`、测试夹具与快照等）一律**不提交**；
     2) **上面「已自动筛除/用户取消勾选的文件」清单中的全部路径，以及其他临时/无用文件**：一次性临时验证脚本、调试脚本、过程排查报告、`docs/t0xx_*`、`local/`、`tmp/`、`*.log`、构建缓存与密钥。
   - 剔除方法：原本存在于 `{base_ref_expr}` 的文件执行 `git checkout {base_ref_expr} -- <file>` 恢复原状；本次新增的测试/临时文件执行 `git rm -rf --ignore-unmatch -- <file>` 彻底移除；完成后补交整理 commit（或 `--amend`），确保 `git diff --name-only {base_ref_expr}..HEAD` **仅保留实现本次任务核心功能所必需的正式代码、配置与必要文档**。
   - 检查 `git status` 干净，审查 `git diff --stat {base_ref_expr}..HEAD` 与 `git log -n 5 --oneline` 确认最终提交内容干净精炼。
{push_step}
6. **安全同步主仓库本地 `{target_branch}` 引用**：
   - 获取最终提交 hash：`FINAL_SHA=$(git rev-parse HEAD)`。
   - 检查主仓库当前分支：`CUR_BR=$(git -C "{repo.path}" branch --show-current)`。
   - 若 `CUR_BR` 不等于 `{target_branch}`（且没有其他 worktree 检出 `{target_branch}`）：直接 `git -C "{repo.path}" branch -f "{target_branch}" "$FINAL_SHA"`。
   - 若 `CUR_BR` 等于 `{target_branch}` 且主仓库工作区干净（`git -C "{repo.path}" status --porcelain` 为空）：执行 `git -C "{repo.path}" merge --ff-only "$FINAL_SHA"`。
   - 若主仓库当前正处于 `{target_branch}` 且有未提交本地改动：**不要动主仓库工作区**，仅在下方汇报中提示用户远端已更新、稍后 `git pull` 即可。
7. **完成后立即上报（必须执行，系统会自动回收临时合并 worktree）**：
```bash
herdr-fleet report {subtask['id']} \\
  --status done \\
  --summary "一句话汇报：已合并 {source_branch} 到 {target_branch} 并推送（注明提交 hash、剔除了哪些临时文件、是否解决冲突及本地分支同步情况）" \\
  --artifacts "{target_branch},<最终commit_sha>" \\
  --checks "冲突检查、临时文件筛查与推送结果"
```
如遇远端权限拒绝、鉴权失败或无法自动判定的严重语义冲突，执行 `--status blocked` 并在 `--summary` 明确说明原因与当前暂存分支 `{subtask.get('branch', '')}`。"""
