"""Structured prompts for Coordinator decomposition and Worker execution."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .config import FleetConfig, RepoConfig


def _pstack_skill_path() -> Path:
    return Path.home() / ".agents" / "skills" / "pstack-workflow" / "SKILL.md"


def _format_routing_rules(cfg: FleetConfig) -> str:
    """Dynamically build three-tier routing guidance from configured profiles and auth pools."""
    disabled_pools: list[str] = [
        pool_name
        for pool_name, pool in cfg.auth_pools.items()
        if int(pool.max_concurrent) <= 0
    ]
    disabled_pool_set = set(disabled_pools)

    tier_buckets: dict[str, list[str]] = {
        "hard-think": [],
        "think": [],
        "exec": [],
        "other": [],
    }
    disabled_profiles: list[str] = []

    for name, p in cfg.profiles.items():
        if int(p.max_concurrent) <= 0 or (p.auth_pool and p.auth_pool in disabled_pool_set):
            disabled_profiles.append(name)
            continue
        tier = (p.tier or "").strip().lower()
        if tier in ("hard-think", "think", "exec"):
            tier_buckets[tier].append(name)
        else:
            tier_buckets["other"].append(name)

    def _fmt_names(names: list[str]) -> str:
        return " / ".join(f"`{n}`" for n in names)

    lines: list[str] = ["   - **异构三层模型路由（按任务复杂度从已配置档位中按需选择）**："]
    if tier_buckets["hard-think"]:
        lines.append(
            f"     - **`hard-think`（高难度架构设计、跨仓协议、复杂疑难排查与最终集成验收）** → {_fmt_names(tier_buckets['hard-think'])}。"
        )
    if tier_buckets["think"]:
        lines.append(
            f"     - **`think`（单仓方案设计、代码审计、轻中度规划、测试方案与常规分析）** → {_fmt_names(tier_buckets['think'])}（配置了 `balance_with` 的档位会自动跨凭证池负载均衡）。"
        )
    if tier_buckets["exec"]:
        lines.append(
            f"     - **`exec`（纯执行任务：规格完全明确的单仓编码、机械批量改动、单测/脚本）** → {_fmt_names(tier_buckets['exec'])}。"
        )
    if tier_buckets["other"]:
        lines.append(
            f"     - **其他可用档位** → {_fmt_names(tier_buckets['other'])}。"
        )
    if not any(tier_buckets.values()):
        lines.append("     - 当前未检测到可用模型档位，请检查 `config.toml` 中的 `[profiles.*]` 与 `[auth_pools.*]`。")

    if disabled_pools:
        pool_list = "、".join(f"`{p}`" for p in disabled_pools)
        if disabled_profiles:
            prof_list = "、".join(f"`{p}`" for p in disabled_profiles)
            lines.append(
                f"     - **已停用凭证池提示**：凭证池 {pool_list} 当前 `max_concurrent = 0`（已停用），请勿派发其关联档位（{prof_list}）。"
            )
        else:
            lines.append(
                f"     - **已停用凭证池提示**：凭证池 {pool_list} 当前 `max_concurrent = 0`（已停用），请勿派发关联档位。"
            )
    elif disabled_profiles:
        prof_list = "、".join(f"`{p}`" for p in disabled_profiles)
        lines.append(
            f"     - **已停用档位提示**：以下档位当前 `max_concurrent = 0`（已停用），请勿派发：{prof_list}。"
        )
    return "\n".join(lines)


_PLAN_JSON_EXAMPLE = """```json
{
  "subtasks": [
    {
      "id": "s1",
      "title": "定义共享接口与核心数据结构",
      "repo": "backend-svc",
      "base_branch": "main",
      "modules": ["backend-architecture"],
      "scope_summary": "仅定义核心请求/响应模型与共享接口，不实现具体业务逻辑",
      "write_scope": ["crates/app-runtime/src/model.rs"],
      "depends_on": [],
      "profile": "architect",
      "prompt": "具体目标、约束、验收标准...",
      "test_cases": [
        {
          "id": "TC-01",
          "title": "核心模型序列化与反序列化往返一致",
          "scenario": "构造包含必填与可选字段的模型并做 JSON 往返",
          "expected": "字段完整保留，缺省值符合契约",
          "kind": "unit"
        }
      ],
      "verify_cmd": "cargo check -p app-runtime"
    },
    {
      "id": "s2",
      "title": "按明确规格并行实现子模块 A 与单元测试",
      "repo": "backend-svc",
      "modules": ["backend-architecture"],
      "scope_summary": "只负责 tools/a.rs 的业务逻辑与单测，严禁修改其他模块或共享模型",
      "write_scope": ["crates/app-runtime/src/tools/a.rs"],
      "depends_on": ["s1"],
      "profile": "fast-exec",
      "prompt": "具体目标、约束、验收标准...",
      "test_cases": [
        {
          "id": "TC-01",
          "title": "子模块 A 正常输入返回预期结果",
          "scenario": "传入合法参数调用模块 A",
          "expected": "返回成功且输出与 s1 契约一致",
          "kind": "unit"
        },
        {
          "id": "TC-02",
          "title": "子模块 A 越界/非法输入返回结构化错误",
          "scenario": "传入空值或非法边界参数",
          "expected": "不崩溃，返回明确错误码",
          "kind": "unit"
        }
      ],
      "verify_cmd": "cargo test -p app-runtime test_a"
    },
    {
      "id": "s3",
      "title": "全量集成验收与回归检查",
      "repo": "backend-svc",
      "modules": ["backend-architecture"],
      "scope_summary": "编写跨模块集成测试并跑通全量回归，不修改业务接口契约",
      "write_scope": ["crates/app-runtime/tests/integration.rs"],
      "depends_on": ["s2"],
      "profile": "architect",
      "prompt": "具体目标、约束、验收标准...",
      "test_cases": [
        {
          "id": "TC-01",
          "title": "端到端链路集成回归通过",
          "scenario": "串联 s1/s2 执行完整业务流",
          "expected": "所有断言通过且无回归告警",
          "kind": "integration"
        }
      ],
      "verify_cmd": "cargo test -p app-runtime"
    }
  ]
}
```"""


def _format_profiles_desc(cfg: FleetConfig) -> str:
    lines: list[str] = []
    for name, p in cfg.profiles.items():
        attrs = [
            f"`{p.label}`",
            f"kind=`{p.kind}`",
            f"tier=`{p.tier or '-'}`",
            f"auth_pool=`{p.auth_pool or '-'}`",
            f"max_concurrent={p.max_concurrent}",
        ]
        if p.balance_with:
            peers = ", ".join(f"`{x}`" for x in p.balance_with)
            attrs.append(f"balance_with=[{peers}]")
        line = f"- `{name}` ({', '.join(attrs)})"
        if p.description:
            line += f": {p.description}"
        lines.append(line)
    if cfg.auth_pools:
        lines.append("共享凭证池（auth_pool）上限说明：")
        for pool_name, pool in cfg.auth_pools.items():
            disabled_tag = " [已停用]" if int(pool.max_concurrent) <= 0 else ""
            lines.append(
                f"  - `{pool_name}` (`{pool.label}`): max_concurrent={pool.max_concurrent}, cooldown_sec={pool.cooldown_sec}{disabled_tag}"
            )
    return "\n".join(lines)


def build_coordinator_bootstrap_prompt(cfg: FleetConfig) -> str:
    repos_desc = "\n".join(
        f"- `{name}`: path=`{r.path}`, default_base=`{r.default_base}`, AGENTS.md=`{r.agents_md}`"
        for name, r in cfg.repos.items()
    )
    profiles_desc = _format_profiles_desc(cfg)
    routing_rules = _format_routing_rules(cfg)
    pstack_skill = _pstack_skill_path()
    return f"""你是多仓库开发集群的统一总控 Agent（Coordinator），运行在 Herdr Fleet 中。

你的职责：
1. 接收用户发布的需求（通过本窗口或 `herdr-fleet submit`；跨仓需求默认 `repo=CROSS`，可以自由把子任务分发到下面任意多个仓库并行执行）。
2. 先读取涉及仓库的 `AGENTS.md`（如有）和 `{pstack_skill}`，严格遵守“只做需求以内的事”与各仓库规范。
3. 将任何可并行的开发任务拆分为 DAG 子任务计划 JSON：
   - **跨仓天然可并行**：不同仓库的子任务（如 `core-app`、`backend-svc`、`client-app` 等）只要契约先定好，可以直接并行派发给多个子 Agent；
   - **同仓写集正交**：同仓库内的子任务用 `write_scope` 明确声明拥有的目录/文件，避免并行冲突；
   - **依赖明确**：`depends_on` 列出前置子任务 ID（先串行协议/底座，再并行思考/编码，最后串行集成/验收）；
{routing_rules}
4. 将计划写入 `herdr-fleet plan apply <TASK_ID> <plan.json>`，然后执行 `herdr-fleet dispatch --task <TASK_ID>` 自动拉起并行子 Agent。
5. 监控进展与异常（`herdr-fleet status` / `herdr-fleet digest <TASK_ID>`），当某波次完成后继续 `dispatch` 下一波次，最后向用户汇报简洁结果。

可用仓库：
{repos_desc}

可用模型档位（profile）与凭证池：
{profiles_desc}

Plan JSON 格式示例（三档模型协同）：
{_PLAN_JSON_EXAMPLE}
现在请保持就绪，等待任务派发。"""


def build_task_intake_prompt(
    task: dict[str, Any],
    cfg: FleetConfig,
    *,
    context_block: str = "",
) -> str:
    plan_file = cfg.state_dir / "plans" / f"{task['id']}.json"
    attachments = task.get("attachments") or []
    att_block = ""
    if attachments:
        att_lines = "\n".join(f"  - `{p}`" for p in attachments)
        att_block = (
            "\n- 附件文件（请直接读取以下本地文件，包含文档/图片/PDF/日志/配置等，并按需把相关文件路径写入各子任务的 prompt 中）：\n"
            + att_lines
        )
    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""
    return f"""[新任务进入统一入口]
- Task ID: `{task['id']}`
- 目标仓库: `{task['repo']}`
- 标题: {task['title']}{att_block}
- 需求描述:
{task['description']}
{ctx_section}
请按以下步骤处理：
1. 严格阅读上方「全局与模块纲领上下文」、附件（如有）以及目标仓库 `AGENTS.md`、相关源码和 `pstack-workflow`，确定最小可验证、范围边界清晰的并行拆分方案。
2. 把拆分好的 DAG 计划 JSON 写入 `{plan_file}`（每项明确 `modules`、`scope_summary`、`write_scope`、`depends_on`、`profile`、`prompt`、`test_cases`、`verify_cmd`）。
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
) -> str:
    """Self-contained brief for an ephemeral per-task parallel Planner agent."""
    plan_file = cfg.state_dir / "plans" / f"{task['id']}.json"
    repos_desc = "\n".join(
        f"- `{name}`: path=`{r.path}`, default_base=`{r.default_base}`, AGENTS.md=`{r.agents_md or '（无）'}`"
        for name, r in cfg.repos.items()
    )
    profiles_desc = _format_profiles_desc(cfg)
    routing_rules = _format_routing_rules(cfg)
    pstack_skill = _pstack_skill_path()
    attachments = task.get("attachments") or []
    att_block = ""
    if attachments:
        att_lines = "\n".join(f"  - `{p}`" for p in attachments)
        att_block = (
            "\n- 附件文件（请直接读取以下本地文件，包含文档/图片/PDF/日志/配置等，并按需把相关文件路径写入各子任务的 prompt 中）：\n"
            + att_lines
        )

    active_block = (
        f"\n## 当前全库正在进行中的其他任务与已占用文件写集（跨 Planner 软避让参考）\n"
        f"{active_scopes_summary}\n"
        f"- 如果本任务涉及的仓库/文件与上述任务无关，直接独立并行拆分即可；\n"
        f"- 如果本任务某些子单元不可避免地与上述任务修改同一文件或强耦合接口，可在 `depends_on` 中直接填写对方完整子任务 ID（如 `\"T001-s4-2b\"`）声明跨任务依赖，系统会自动接力并在调度层硬防冲突。\n"
        if active_scopes_summary.strip()
        else "\n## 当前全库其他活跃任务\n- 无其他活跃任务，可自由最大化并行拆分。\n"
    )
    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""

    return f"""你是任务 `{task['id']}` 的专属并行拆解 Agent（Ephemeral Planner）。
你只负责**只读分析与拆分计划**，**严禁直接修改任何仓库源码**；拆完落地并派发后即可收口退出。

## 本次任务
- Task ID: `{task['id']}`
- 目标仓库: `{task['repo']}`
- 标题: {task['title']}{att_block}
- 需求描述:
{task['description']}
{ctx_section}{active_block}
## 可用仓库
{repos_desc}

## 可用模型档位（profile）与凭证池
{profiles_desc}

## 拆分规范（严格遵循）
1. **必须先完整消化上方的「全局架构与研发纲领」和「命中的业务模块纲领」**，再读取附件（如有）、涉及仓库的 `AGENTS.md`、关键源码，以及 `{pstack_skill}` 和 `references/decompose.md`。
2. **基于高质量上下文做好精确范围划分（核心职责）**：
   - 遵循全局与模块纲领中的职责边界（例如控制面服务与独立执行环境分工、前后端契约隔离等），严禁把属于不同架构边界的改动混在同一个子任务里；
   - 每个子任务必须显式标注：
     - `modules`：归属的业务模块 ID 列表（从上方「已注册业务模块目录」选取，系统会自动把对应模块上下文注入给该子 Agent）；
     - `scope_summary`：一句话清晰写明「做什么 + 严禁做什么」的职责边界；
     - `write_scope`：精确的文件/目录写入所有权（同仓库子任务必须 100% 正交，无重叠）；
     - `test_cases`：为该子任务设计 1~5 条**核心验收测试用例规格**（`id`、`title`、`scenario`、`expected`、`kind`），用测试用例提前锚定该子 Agent 的行为边界。
3. 遵循「串行前置底座 → 写集 100% 正交的并行实现 → 串行 Integrator 集成验收」拆分，最大化可并行度：
   - 跨仓库天然可并行；
{routing_rules}
4. 将标准 DAG 计划 JSON 写入 `{plan_file}`（必须包含 `"subtasks": [...]`，每项含 `id`, `title`, `repo`, `base_branch`, `modules`, `scope_summary`, `write_scope`, `depends_on`, `profile`, `prompt`, `test_cases`, `verify_cmd`）。
   Plan JSON 格式示例（三档模型协同）：
{_PLAN_JSON_EXAMPLE}
5. 依次执行以下命令完成落地、自动派工与 Planner 自动回收：
```bash
python3 -m json.tool {plan_file} > /dev/null
herdr-fleet plan apply {task['id']} {plan_file}
herdr-fleet dispatch --task {task['id']}
herdr-fleet planner-done {task['id']}
```
完成后简短汇报拆分子任务数、各子任务模块归属与并行启动状态即可。"""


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
    if question.strip():
        user_opening = f"## 用户的首轮问题 / 展开方向\n{question}"
    elif is_task_wide:
        user_opening = (
            f"## 用户的首轮指令\n"
            f"请先通读任务 `{task['id']}` 的原始需求、全部子任务进展与关键交付产物，"
            f"用简洁要点总结整体现状、关键改动与潜在问题，然后保持交互待命，等待我围绕整个任务继续讨论、追问或下达补充修改指令。"
        )
    else:
        user_opening = (
            "## 用户的首轮指令\n"
            "请先精读上述重点成果文件，用简洁要点总结核心结论与关键决策点，"
            "然后保持交互待命，等待我继续深入追问或下达补充修改指令。"
        )

    sections = [
        s
        for s in (desc_block, orig_att_block, involved_block, parent_block, att_block, user_opening)
        if s
    ]
    body_sections = "\n\n".join(sections)

    return f"""[Herdr Fleet 任务衍生对话子 Agent]
- 来源任务：`{task['id']}` — {task['title']}（`{task['repo']}`，当前状态：`{task.get('status', '')}`）
- 衍生会话 ID：`{subtask['id']}`
{target_doc_line}
{repo_lines}

{body_sections}

## 交互工作模式说明
1. 你是 `{task['id']}` 的**任务衍生交互式子 Agent**，请先完整掌握原任务需求、子任务进展与相关代码/成果，直接针对用户问题展开深入讨论、补充分析、跨仓排查或按用户要求在独立分支继续修改代码/文档。
2. 回答完每轮问题后自然等待用户下一轮输入即可，**不要自行退出**。
3. **提交文件自动筛选规范（重要）**：在执行 `git commit` 或帮用户整理提交内容时，**严禁使用 `git add -A` / `git add .` 盲目全量暂存**。提交前必须逐项审查 `git status`，自动筛除并忽略临时测试/验证脚本（如 `local/`、`tmp/`、`scratch/`、`tmp_*`、`repro_*`、`probe_*`、`debug_*`、`verify_*`、`smoke_*`、`test_tmp*`、`test_manual*`、`*.log`、`*.bak`、`*.orig`、`__pycache__/`、临时排查报告等），仅暂存与正式需求直接相关的源码、配置与长期保留的回归测试。
4. 当用户明确表示本次衍生对话可以收口归档时，如有代码/文档改动先按上述规范精准 `git commit`，再执行：
```bash
herdr-fleet report {subtask['id']} \\
  --status done \\
  --summary "一句话总结本次衍生讨论/补充产出的结论" \\
  --artifacts "新增或修改的文件路径（逗号分隔，无改动可省略）"
```"""


def build_agent_attachment_prompt(message: str, attachments: list[str] | None = None) -> str:
    parts: list[str] = []
    if message.strip():
        parts.append(message.strip())
    if attachments:
        att_lines = "\n".join(f"- `{p}`" for p in attachments)
        parts.append("附带以下本地文件，请直接读取查看：\n" + att_lines)
    return "\n\n".join(parts)


def _format_test_cases_md(test_cases: list[dict[str, Any]]) -> str:
    if not test_cases:
        return "（Planner 尚未预设用例，请基于本次任务与模块纲领设计核心测试用例）"
    lines: list[str] = []
    for tc in test_cases:
        tid = tc.get("id") or "TC"
        kind = tc.get("kind") or "unit"
        src = tc.get("source") or "planner"
        st = tc.get("status") or "planned"
        title = tc.get("title") or ""
        scenario = tc.get("scenario") or ""
        expected = tc.get("expected") or ""
        line = f"- `{tid}` [{kind} | {st} | {src}] **{title}**"
        if scenario:
            line += f"\n  - 场景：{scenario}"
        if expected:
            line += f"\n  - 预期：{expected}"
        if tc.get("review_note"):
            line += f"\n  - 验收意见：{tc['review_note']}"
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
    scope_text = ", ".join(subtask["write_scope"]) if subtask["write_scope"] else "（未限定，改动前请谨慎确认范围）"
    modules_text = ", ".join(f"`{m}`" for m in (subtask.get("modules") or [])) or "（自动按仓库/路径匹配）"
    scope_summary = str(subtask.get("scope_summary") or "").strip()
    scope_summary_line = f"- 职责边界说明：{scope_summary}\n" if scope_summary else ""
    deps_text = ", ".join(subtask["depends_on"]) if subtask["depends_on"] else "无"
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

    test_cases_md = _format_test_cases_md(subtask.get("test_cases") or [])
    test_plan_file = f"local/{task['id']}-{subtask['id']}/test_plan.json"
    test_results_file = f"local/{task['id']}-{subtask['id']}/test_results.json"

    corrections = subtask.get("corrections") or []
    corr_block = ""
    if corrections:
        corr_lines = [
            f"- [{c.get('ts', '')} | {c.get('author', 'user')}] {c.get('message', '')}"
            for c in corrections
        ]
        corr_block = "## 已下发的纠偏约束（必须严格落实）\n" + "\n".join(corr_lines) + "\n"

    return f"""[Herdr Fleet 子任务派工]
- Task: `{task['id']}` — {task['title']}
- Subtask: `{subtask['id']}` — {subtask['title']}
- 仓库: `{repo.name}`（隔离 worktree：`{subtask.get('worktree_path', '')}`，分支：`{subtask.get('branch', '')}`）
- 归属模块：{modules_text}
{scope_summary_line}- 写入所有权（Write Scope，严禁越界修改无关文件）：{scope_text}
- 前置依赖：{deps_text}

{ctx_section}{corr_block}## 必守约束
1. 先严格遵守上方「架构与模块纲领」以及本仓库 `AGENTS.md`（`{repo.agents_md}`）与命中的项目 skill，严格遵守“只做需求以内的事”，**绝不越界修改 Write Scope 之外的文件**。若阻塞问题必须改范围外文件，直接按下方极简格式上报 `blocked`，不要自行越界改，也不要长篇大论解释。
2. 所有临时文件/日志/实验脚本统一放在 `local/{task['id']}-{subtask['id']}/`，交付前清理，不要污染源码目录。
3. 构建规则：{repo.build_hint}
{verify_block}
{repo_check_line}
4. 完成后务必在当前工作分支精准 `git commit` 你的改动，方便自动合入 Task 集成分支供下游依赖继承。**严禁 `git add -A` / `git add .` 盲目全量暂存**：提交前必须逐项核对 `git status`，自动筛除临时测试/验证脚本（`local/`、`tmp/`、`tmp_*`、`repro_*`、`probe_*`、`debug_*`、`verify_*`、`test_tmp*`、`*.log`、`*.bak`、一次性排查草稿等），只提交正式源码、配置和需要长期保留的回归测试。

{handoff_block}

{sibling_block}

## 本次具体任务
{subtask['prompt']}

## 测试用例驱动开发与实时上报协议（非阻塞，务必执行）
当前预设/约束测试用例：
{test_cases_md}

**执行节奏（不要暂停等待审批，直接连续推进）：**
1. **先设计并上报本模块测试用例**：阅读相关源码后，在开始大段编码前，把你要为本模块实现/验证的具体测试用例整理为 JSON 数组写入 `{test_plan_file}`（每项含 `id`、`title`、`scenario`、`expected`、`kind`），并立即执行：
```bash
herdr-fleet test-plan {subtask['id']} --file {test_plan_file}
```
   - 上报后**无需停顿等待**，立即继续编写测试与实现代码；系统会自动通知拥有全量上下文的验收 Agent 对你的测试用例进行异步抽检验收，同时用户也能在控制台实时查看你的测试范围。
   - 如中途收到验收 Agent 或用户发来的纠偏/追加用例指令，请立刻吸收并补齐对应测试与改动。
2. **用测试用例约束实现并回传结果**：编码并跑通全部测试后，把最终每条用例的执行状态（`status`: `pass`/`fail`/`skipped`，`evidence`: 简要验证输出或测试函数名）写入 `{test_results_file}`，随下方 `report` 一并上报。

## 完成/阻塞汇报协议（必须执行）
完成或遇到阻塞后，必须运行以下命令上报结构化结果（上报 done 会自动合入集成分支并唤醒/拉起下游子任务）：
```bash
herdr-fleet report {subtask['id']} \\
  --status done \\
  --summary "一句话总结改动内容与结果" \\
  --artifacts "修改的关键文件或提交 hash（逗号分隔）" \\
  --checks "已执行的校验/测试结果" \\
  --test-results {test_results_file}
```
如遇阻塞无法继续，将 `--status` 改为 `blocked` 或 `failed`：
- **若是范围越界阻塞（必须修改 Write Scope 之外的文件才能推进）**：**严禁写长篇背景、排查过程或技术黑话**，`--summary` 只用一句话固定格式写清即可（控制在 60 字以内）：
  `范围越界：需改 <文件1, 文件2>；原因：<一句话说明要改什么>`
  示例：`范围越界：需改 crates/api/tests/assets.rs；原因：补上 0020 迁移初始化`
- 其他阻塞同样用一句大白话说清卡在哪、需要什么，详细日志/排查过程只写入 `{report_file}`（可选），不要塞进 `--summary`。"""


def build_test_review_prompt(
    task: dict[str, Any],
    subtask: dict[str, Any],
    *,
    context_block: str = "",
    all_subtasks: list[dict[str, Any]] | None = None,
) -> str:
    """Brief for the full-context asynchronous Test-Case Reviewer agent."""
    plan_overview_lines: list[str] = []
    for s in all_subtasks or []:
        if s.get("subtask_kind", "task") != "task":
            continue
        marker = " ◀ [本次验收目标]" if s["id"] == subtask["id"] else ""
        mods = ", ".join(s.get("modules") or []) or "-"
        ws = ", ".join(s.get("write_scope") or []) or "未限定"
        sc_sum = f" | 边界: {s['scope_summary']}" if s.get("scope_summary") else ""
        plan_overview_lines.append(
            f"- `{s['id']}` [{s['repo']} | 模块: {mods}] {s['title']} | write_scope: {ws}{sc_sum}{marker}"
        )
    plan_overview = "\n".join(plan_overview_lines) or "（无其他子任务）"
    tcs_md = _format_test_cases_md(subtask.get("test_cases") or [])
    ctx_section = f"\n{context_block}\n" if context_block.strip() else ""

    return f"""你是任务 `{task['id']}` 的**全量上下文测试用例验收 Agent**（非阻塞快速只读验收，**严禁修改任何仓库文件**）。
子任务 `{subtask['id']}` 刚刚提交了它为负责模块设计的测试用例，请你站在任务总控与完整架构上下文视角，快速验收这些测试用例是否合理、不越界、且遵守全部纲领约束。

## 原始任务
- Task ID: `{task['id']}` — {task['title']} (`{task['repo']}`)
- 需求描述：
{task['description']}
{ctx_section}
## 本任务完整子任务拆分与范围划分
{plan_overview}

## 待验收子任务 `{subtask['id']}` 详情
- 标题：{subtask['title']}
- 仓库：`{subtask['repo']}`
- 归属模块：{', '.join(subtask.get('modules') or []) or '（未标注）'}
- 职责边界：{subtask.get('scope_summary') or '（未填写）'}
- Write Scope：{', '.join(subtask.get('write_scope') or []) or '（未限定）'}
- 任务指令摘要：{subtask.get('prompt', '')[:1200]}

## 子 Agent 提交的测试用例清单
{tcs_md}

## 验收审查维度（严格对照上述上下文）
1. **架构与纲领合规性**：测试用例体现的设计方向是否违背全局或模块纲领？（例如：控制面与独立执行环境边界错位、违反前后端契约隔离）
2. **范围与越界检查**：测试用例是否严格落在 `{subtask['id']}` 自己的 `scope_summary` 与 `write_scope` 内？是否越界侵占了兄弟子任务的职责？
3. **关键场景覆盖度**：针对本子任务核心需求，是否覆盖了主路径 + 最关键的边界/异常场景？不要吹毛求疵，聚焦真正会导致返工或偏航的问题。

## 必须执行的验收上报命令（完成后系统会自动关闭你的窗口）
- 若测试用例整体合理、符合架构纲领与范围边界：
```bash
herdr-fleet test-review {subtask['id']} \\
  --status approved \\
  --comment "一句话验收结论（确认范围与纲领合规）"
```
- 若发现方向偏航、违反模块纲领、越界或遗漏关键核心场景（系统会自动把你的意见与补充用例即时推送给运行中的子 Agent 纠偏；`--comment` 用一句话直白写清问题和要改什么，禁止长篇大论）：
```bash
herdr-fleet test-review {subtask['id']} \\
  --status needs_revision \\
  --comment "明确指出偏航点/违反哪条纲领/应如何调整" \\
  --add-tests '[{{"id":"TC-R1","title":"补充用例标题","scenario":"场景","expected":"预期","kind":"unit"}}]'
```
请快速完成判断并执行上述命令即可退出。"""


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
    who = "用户人工纠偏" if author == "user" else "全量上下文验收 Agent 纠偏"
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
            exp = f"（预期：{tc['expected']}）" if tc.get("expected") else ""
            lines.append(f"  - `{tid}` {title}{exp}")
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
{note_block}## 标准执行流程（请全自动完成，无需等待人工确认）
{sync_base_step}
2. **合并任务改动分支**：
   - 在当前隔离 worktree 中执行：
     `git merge --no-ff {source_branch} -m "Merge {task['id']} ({source_branch}) into {target_branch}: {task['title']}"`
   - 如有上面列出的附加未合入子分支，逐一确认是否包含未合入提交（`git rev-list --count HEAD..<branch>`），有则一并合并。
3. **自主解决合并冲突（如有）**：
   - 若 `git merge` 出现冲突，用 `git status` 和 `git diff` 逐个检查冲突文件，结合上面的「原任务改动上下文」与上游最新代码语义正确解决每一处冲突（既不丢失上游最新改动，也不丢失本任务需求改动）。
   - 确认工作区中已无任何 `<<<<<<<` / `=======` / `>>>>>>>` 冲突标记，然后 `git add` 相关文件并完成 `git commit --no-edit`。
   - 若改动涉及编译/单测且冲突较复杂，建议用构建锁做一次快速验证：`herdr-fleet build-lock {repo.name} -- <最小编译或单测命令>`。
4. **提交前自动筛查与瘦身（关键）**：
   - 执行 `git diff --name-status {base_ref_expr}..HEAD` 逐项审查所有将被推送的文件。
   - **必须剔除**上面「已自动筛除/用户取消勾选的文件」清单中的全部路径；同时如果发现来源分支里还混入了其他无必要提交的一次性临时测试脚本、验证脚本、调试夹具、临时报告文档、`local/`、`tmp/`、`*.log`、编译产物或密钥，也一并主动剔除（只保留真正有长期价值的正式代码、配置与规范回归测试）。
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
