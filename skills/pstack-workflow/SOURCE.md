# 来源与本地适配

源项目为 Lauren Tan 的 [pstack](https://github.com/cursor/plugins/tree/2f87c854fe3e2fcda44ca86b46ede35aad3c46b7/pstack)，使用 MIT 许可证。提取基线为 `2f87c854fe3e2fcda44ca86b46ede35aad3c46b7`，本地整理日期为 2026-11-17。许可证原文见 [LICENSE](LICENSE)。

本地 Skill 提取了以下上游机制，并以中文重写为宿主无关指引。

| 本地部分 | 上游文件，均位于 pstack/ |
|---|---|
| 任务建模与依赖拆分 | skills/architect/SKILL.md、skills/figure-it-out/SKILL.md、skills/poteto-mode/playbooks/feature.md、skills/poteto-mode/playbooks/multi-phase-plan.md |
| Agent 分配、隔离与回收 | skills/swarm/SKILL.md、skills/poteto-mode/SKILL.md、skills/principle-separate-before-serializing-shared-state/SKILL.md |
| 自验、独立验收与版本绑定 | skills/poteto-mode/playbooks/autopilot-full.md、skills/poteto-mode/playbooks/shipping.md、skills/principle-prove-it-works/SKILL.md |
| 影响范围、反例与验证驱动 | skills/blast-radius/SKILL.md、skills/interrogate/SKILL.md、skills/create-verification-skill/SKILL.md、skills/maintain-verification-skill/SKILL.md |

适配决定如下。

- 由当前宿主提供 Agent 工具、模型和隔离机制，移除固定 Cursor 参数、模型名单及插件依赖。
- 任务可在本地完成，PR、推送与合并由用户授权决定。用工作单元和版本标识保留可追踪性。
- 遵守目标仓库的 FR/PLAN、临时文件、测试与审批规范。仅规划和已授权执行各自完成对应交付。
- 把验收整理为需求、影响路径、证据和缺口的对应关系，增加共享工作树的版本标识及集成验证说明。
- 替换写入者前先停止原写入者。宿主缺少并行或独立验证能力时明确报告实际模式及缺口。
- 性能检查按实际改动与仓库要求采用。移植范围聚焦拆分、派工和验收。

安装主目录为 `~/.agents/skills/pstack-workflow`。本机 Claude Code 通过 `~/.claude/skills/pstack-workflow` 软链接读取同一份内容。其他宿主可将本目录接入自己的技能目录，或直接读取 SKILL.md。此包是本地提取适配版。
