# D-fleet (`herdr-fleet`)

基于 [Herdr](https://herdr.dev) 的本地多 Agent 并行编排引擎、DAG 调度器与实时观测控制台（TUI + Web Dashboard）。

> **设计目标**：让单台开发机稳定并行驱动多个异构 AI 编程助手（如 `claude`、`codex`、`agy` 等），跨多个 Git 仓库自动拆解任务、隔离 Worktree 并行编码、防文件冲突、自动合入集成分支并一键审查推送；同时零第三方 Python 依赖，本地优先、开箱即用。

---

## ✨ 核心特性

- **独立并行 Planner 与 DAG 编排**：通过 `herdr-fleet submit` 提交需求（支持 `P0–P3` 动态优先级调度与幂等防重 `--request-id`），自动拉起独立 Planner 按仓库 `AGENTS.md`、上下文库与内置 `pstack-workflow` 拆解为并行子任务 DAG（也可切回常驻 Coordinator 或直接提交 Plan JSON）。
- **分层上下文库（Context Hub）与按模块自动注入**：支持在 Web 控制台「上下文库」Tab 或 CLI（`herdr-fleet context`）管理 **全局纲领（Global）** 与 **业务模块纲领（Module）**（持久化为 AI 优化的 Markdown + Frontmatter 文件 `~/.config/herdr-fleet/contexts/*.md`），任务拆解（Planner）与子 Agent 派发（Worker）时按关联仓库、路径模式、关键词与声明模块自动精准注入，并提供实时注入模拟预览。
- **测试用例驱动可观测 + 全量上下文异步验收与实时纠偏**：Planner 拆解时输出模块归属、职责边界与初始测试用例；Worker 编码前通过 `herdr-fleet test-plan` 非阻塞上报细化用例，系统自动异步拉起全量上下文验收 Agent 抽检并在偏航时实时向子 Agent 推送纠偏；用户也可在看板随时查看「用例与范围」、追加测试约束或下发纠偏指令。
- **Write-Scope 文件写集防冲突 + Git Worktree 隔离**：每个子任务在独立 Git Worktree 与 Herdr Tab 中执行，调度器在派发前自动校验上游依赖与 `write_scope` 路径重叠，避免并行 Agent 互相覆盖代码；阻塞态越界改动用极简一句话上报，处理完成后自动清除异常标记。
- **多仓矩阵可视化热管理**：在 Web 控制台「多仓矩阵」Tab（或 `herdr-fleet repo add/remove`）随时增删改纳管仓库，安全写回 `config.toml` 并即时热生效（移出仅改配置、绝不删本地代码）。
- **三层异构模型池与多凭证池（Auth Pool）智能调度**：
  - **高难思考层**：`architect`（跨仓架构、复杂疑难排查、最终验收）与 `architect-fast`（轻量快速思考与异步用例验收）。
  - **轻中度思考层**：`think-pro` / `think-pro-api`、`think-lite` / `think-lite-api`，原生支持账号池与 API 池之间的负载均衡（`balance_with` / `least_loaded`）、429 限流自动冷却与降级切换（`fallback_profiles`）、以及空闲算力兜底（`spillover_from`）。
  - **高并发执行层**：`fast-exec`（明确规格编码、单元测试与批量改动）。
- **每仓串行构建锁（`build-lock`）**：通过 `herdr-fleet build-lock <repo> -- <cmd>` 为重型编译/测试加每仓 `flock` 串行锁，防止多 Agent 同时触发构建把 CPU/内存打满；支持在 `[repos.<name>.env]` 注入共享构建缓存（如 `CARGO_TARGET_DIR`）。
- **本机动态资源水位守卫（`[guard]`）**：实时探测空闲内存百分比、可用磁盘空间与每核 CPU 负载，触达阈值自动暂停派发新 Agent，水位恢复后自动放行。
- **全链路观测与原生 Herdr 集成**：
  - **Herdr 顶栏右侧**：通过 `herdr-fleet statusline` 实时展示工作/空闲/阻塞 Agent 数及各任务分配数。
  - **Herdr 侧边栏**：自动同步每个 Agent 的状态、任务 ID 与模型标签，阻塞态置顶提醒。
  - **Herdr 弹窗 TUI 看板**：按 `Ctrl+B` 后按 `Shift+F` 弹出交互式看板，回车直达目标 Agent 窗格。
  - **本地 Web Dashboard**（默认 `http://127.0.0.1:8765`，支持 Gzip 压缩传输）：可视化任务派发、优先级调整、上下文库管理、多仓矩阵管理、子任务「用例与范围」巡检与一键「跳转终端 ↗」、成果文件预览、衍生追问（`followup`）与一键合并推送（`merge-push`）。
- **自动合入集成分支与交付推送**：子任务完成后自动合入 `fleet/<task-id>-integration` 集成分支，支持 `herdr-fleet digest` / `results` / `artifact` 查看完整成果，并通过 `herdr-fleet merge-push` 拉起专用子 Agent 自动合入目标分支、解决冲突并推送远端。

---

## 🤖 交给 AI 一键快速部署（复制即用 Prompt）

将下方整段 Prompt 直接发给任意 AI 编程助手（**Claude Code / Codex / Gemini CLI / Cursor / Antigravity** 等），AI 即可按确定性流程完成本机端到端部署、个性化配置与验收：

```markdown
请帮我在当前机器上完成 D-fleet（CLI 命令名 `herdr-fleet`）的端到端本地部署与验收。请严格按以下 8 个步骤顺序执行，不要跳过检查，不要覆盖我已有的配置文件而不做备份：

### 步骤 1：定位或克隆仓库
- 如果当前工作目录已经是 `D-fleet` 仓库（包含 `bin/herdr-fleet` 和 `scripts/install.sh`），直接使用当前目录；
- 否则请先询问我仓库的 Git URL 或本地路径，并将其克隆到 `~/D-fleet` 后进入该目录。

### 步骤 2：环境预检
- 检查并记录以下依赖版本与可用性：
  1. `python3 --version`（需 >= 3.11）
  2. `git --version`（需 >= 2.25）
  3. `command -v herdr && herdr --version`（如未安装，提示我从 https://herdr.dev 安装并暂停等待）
  4. 扫描本机已安装的 Agent CLI：`command -v claude codex agy`（至少存在 1 个即可）
- 判断当前操作系统（macOS 或 Linux），如为 Linux 则跳过 `launchd` 相关步骤并在后续提示 `systemd --user` 方案。

### 步骤 3：运行基础安装脚本
- 在仓库根目录执行：`./scripts/install.sh`
- 检查 `command -v herdr-fleet` 是否生效；若 `~/.local/bin` 不在 `PATH` 中，提示我将 `export PATH="$HOME/.local/bin:$PATH"` 写入当前 shell 配置文件（`~/.zshrc` 或 `~/.bashrc`），并在当前会话中临时导出 `PATH` 继续后续步骤。

### 步骤 4：扫描本地 Git 仓库与 Agent CLI
- 扫描我常用的代码目录（如 `~`、`~/workspace`、`~/projects`、`~/code`、`~/src`、`~/dev` 下的 1-2 层 Git 仓库），列出候选仓库路径与默认分支，让我确认要纳入 D-fleet 调度的仓库列表（或由我直接指定）。
- 根据步骤 2 检测到的本机 Agent CLI 及对应账号/API 凭证情况（例如是否已登录 `claude`、`codex` 或 `agy`），向我确认希望启用的模型档位。

### 步骤 5：生成个性化 `~/.config/herdr-fleet/config.toml`
- 若 `~/.config/herdr-fleet/config.toml` 已存在，先备份为 `config.toml.bak.<timestamp>`。
- 基于仓库内 `config/config.example.toml` 进行定制：
  1. 在 `[repos.*]` 中替换示例仓库为步骤 4 确认的真实本地 Git 仓库路径、`default_base`、`agents_md`（若仓库内存在 `AGENTS.md`）与必要的 `[repos.<name>.env]`（如 Rust 仓库可配置共享 `CARGO_TARGET_DIR`）。
  2. 对本机**未安装或未配置凭证**的 `[auth_pools.*]`，统一将其 `max_concurrent = 0`（禁用而不破坏配置结构）。
  3. 确保 `[fleet]` 中的 `coordinator_profile`、`planner_profile`、`simple_planner_profile` 指向本机已启用的有效 Profile；若我只有单个 CLI（如仅 `claude` 或仅 `codex`），请按 README 中的对应示例调整 `kind` 与 `args`。
  4. 按本机内存与磁盘容量核对 `[guard]` 阈值（默认 `min_free_mem_pct = 15`、`min_free_disk_gb = 20.0`、`max_load_per_core = 3.5`）。

### 步骤 6：备份并增量合并 Herdr 集成配置
- 执行 `./scripts/install.sh --print-herdr-snippet` 获取 Herdr 集成片段（源模板位于 `config/herdr.config.snippet.toml`）。
- 若 `~/.config/herdr/config.toml` 存在，先备份为 `config.toml.bak.<timestamp>`。
- 以**增量合并**方式将片段中的顶栏状态栏（`statusline`）、侧边栏元数据和弹窗快捷键（`Ctrl+B` + `Shift+F`）合入 `~/.config/herdr/config.toml`，严禁删除或覆盖我原有的 Herdr 配置。
- 提醒我在 Herdr 终端内按 `Ctrl+B` 后按 `Shift+R` 热重载配置。

### 步骤 7：启动 Web Dashboard 服务
- macOS：询问我是否启用开机自启；若同意则执行 `./scripts/install.sh --install-launchd`（安装 `com.herdr-fleet.web` LaunchAgent，默认监听 `127.0.0.1:8765`）；否则先在前台或独立后台测试启动 `herdr-fleet web`。
- Linux：参考 README 中的 `systemd --user` 单元配置（或直接测试 `herdr-fleet web`）。

### 步骤 8：端到端验收自检并输出报告
依次执行以下验收命令并核对输出：
1. `herdr-fleet init`
2. `herdr-fleet repos`（确认所有配置的仓库均为 `[OK]`）
3. `herdr-fleet resources`（确认主机水位探针正常返回）
4. `herdr-fleet profiles`（确认已启用的凭证池与档位状态为 `READY`）
5. `herdr-fleet status`
6. `curl -sf http://127.0.0.1:8765/api/state | python3 -m json.tool | head -n 30`
7. `python3 -m unittest discover -s tests -v`（在 `D-fleet` 仓库根目录执行）

最后请用一张 Markdown 验收表向我汇总：各项检查结果（PASS/WARN/FAIL）、已注册仓库、已启用模型档位、Web Dashboard 访问地址（`http://127.0.0.1:8765`）以及需要我手动完成的事项（如重载 Herdr 或补齐环境变量）。
```

---

## 📋 AI / 人工分步部署指南（Deterministic Runbook）

### 环境依赖

| 组件 | 最低要求 | 说明 |
| --- | --- | --- |
| **Python** | `>= 3.11` | 仅使用标准库（含 `tomllib`、`sqlite3`、`curses`、`http.server`），**零第三方 pip 依赖** |
| **Git** | `>= 2.25` | 需完整支持 `git worktree` 与多分支并行操作 |
| **Herdr** | 最新稳定版 | 终端多 Agent 管理器（[herdr.dev](https://herdr.dev)），通过 Unix Socket `~/.config/herdr/herdr.sock` 通信 |
| **Agent CLI** | 至少 1 个 | 支持 Herdr 可调度的任意 CLI，如 `claude`、`codex`、`agy` 等 |

> **操作系统说明**：
> - **macOS（原生支持）**：完整支持 `memory_pressure` 精确内存水位探测、`launchd` 开机自启（`com.herdr-fleet.web`）、以及 Web Dashboard 中点击交付物直接调用 Finder 定位（`open -R`）。
> - **Linux（兼容运行）**：核心编排、Worktree 隔离、`build-lock`、TUI 与 Web Dashboard 均可正常运行；注意以下三点差异：
>   1. `[guard]` 磁盘余量与 CPU Load 探针开箱即用，内存百分比因缺少 macOS `memory_pressure` 会显示为 `n/a`（不会误拦截派发）。
>   2. 后台常驻服务请改用下文 Step 4 中的 `systemd --user` 替代 `--install-launchd`。
>   3. Web 端“在 Finder 中显示”按钮仅适用于 macOS。

---

### Step 1：获取代码并执行安装脚本

```bash
git clone <你的 D-fleet 仓库地址> ~/D-fleet
cd ~/D-fleet

# 执行一键安装：链接 herdr-fleet 到 ~/.local/bin、生成默认 config.toml、安装内置 Skills
./scripts/install.sh
```

`./scripts/install.sh` 支持的常用参数：

| 参数 | 作用 |
| --- | --- |
| `--install-launchd` | （macOS）渲染并加载 `launchd/com.herdr-fleet.web.plist.example`（Label：`com.herdr-fleet.web`），开机自启 Web Dashboard |
| `--print-herdr-snippet` | 输出渲染后的 Herdr 配置集成片段（来自 `config/herdr.config.snippet.toml`），便于检查或合并 |
| `--no-skills` | 跳过向 `~/.agents/skills/` 安装内置 Skills（`skills/herdr-fleet/SKILL.md` 与 `skills/pstack-workflow/`） |
| `--host <HOST>` | 自定义 Web Dashboard 监听地址（默认 `127.0.0.1`） |
| `--port <PORT>` | 自定义 Web Dashboard 监听端口（默认 `8765`） |

确保 `~/.local/bin` 在 `PATH` 中：

```bash
export PATH="$HOME/.local/bin:$PATH"
which herdr-fleet
```

---

### Step 2：定制 `~/.config/herdr-fleet/config.toml`

首次运行 `./scripts/install.sh` 或 `herdr-fleet init` 会从模板 `config/config.example.toml` 初始化 `~/.config/herdr-fleet/config.toml`（若已存在则保留原文件）。配置文件包含五大区块：

1. **`[fleet]`**：全局并发上限、Worktree 根目录、总控与 Planner 使用的模型档位、自动合入/自动清理开关。
2. **`[guard]`**：本机动态资源准入红线（空闲内存百分比、剩余磁盘 GB、每核 1 分钟平均负载）。
3. **`[repos.<name>]`**：受管 Git 仓库清单，可附加 `agents_md`、`repo_check_cmd`、`build_hint` 及环境变量表 `[repos.<name>.env]`。
4. **`[auth_pools.<name>]`**：凭证池并发上限、触发 429/限额后的自动冷却秒数与优先级。默认模板提供 4 个凭证池：`primary-cli`、`codex-account`、`openai-api`、`fast-api`。
5. **`[profiles.<name>]`**：模型档位定义，绑定 `kind`（CLI 类型）、`auth_pool`、启动参数 `args`、同档位负载均衡 `balance_with`、冷却降级链 `fallback_profiles` 与空闲兜底 `spillover_from`。默认模板提供 7 个标准档位：`architect`、`architect-fast`、`think-pro`、`think-pro-api`、`think-lite`、`think-lite-api`、`fast-exec`。

#### 典型配置示例（`~/.config/herdr-fleet/config.toml`）

```toml
[fleet]
max_active_agents = 24
max_planners = 4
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
enabled = true
min_free_mem_pct = 15
min_free_disk_gb = 20.0
max_load_per_core = 3.5

# --- 受管仓库（请替换为本机真实路径） ---
[repos.core-app]
path = "~/workspace/core-app"
default_base = "main"
agents_md = "~/workspace/core-app/AGENTS.md"
build_hint = "重构建/单测请通过 `herdr-fleet build-lock core-app -- <cmd>` 串行执行"

[repos.backend-svc]
path = "~/workspace/backend-svc"
default_base = "main"
agents_md = "~/workspace/backend-svc/AGENTS.md"
build_hint = "共享构建缓存；cargo build/test 请走 `herdr-fleet build-lock backend-svc -- <cmd>`"

[repos.backend-svc.env]
CARGO_TARGET_DIR = "~/workspace/backend-svc/target"

[repos.client-app]
path = "~/workspace/client-app"
default_base = "main"
build_hint = "客户端构建与打包请走 `herdr-fleet build-lock client-app -- <cmd>`"

# --- 凭证池（不使用的凭证池设 max_concurrent = 0 即可禁用） ---
[auth_pools.primary-cli]
label = "Primary CLI"
max_concurrent = 12
cooldown_sec = 600
priority = 10

[auth_pools.codex-account]
label = "Codex Account"
max_concurrent = 4
cooldown_sec = 900
priority = 10

[auth_pools.openai-api]
label = "OpenAI API"
max_concurrent = 12
cooldown_sec = 300
priority = 20

[auth_pools.fast-api]
label = "Fast Exec API"
max_concurrent = 24
cooldown_sec = 300
priority = 10
```

#### 常见定制场景

- **如何禁用不用的凭证池**：将对应 `[auth_pools.<pool>]` 中的 `max_concurrent` 设为 `0`（例如未配置独立 API 池时将 `[auth_pools.openai-api]` 和 `[auth_pools.fast-api]` 的 `max_concurrent = 0`），并确认 `[fleet]` 中的 `coordinator_profile`、`planner_profile`、`simple_planner_profile` 指向已启用的档位。
- **配置 `claude`（Claude Code）作为主力档位**：
  ```toml
  [profiles.architect]
  label = "claude-opus"
  kind = "claude"
  tier = "hard-think"
  auth_pool = "primary-cli"
  args = ["--model", "claude-opus-4-1", "--dangerously-skip-permissions"]
  max_concurrent = 8
  fallback_profiles = ["think-pro", "think-pro-api"]
  description = "高难度架构设计、跨仓协议与核心验收"
  ```
- **配置 `codex` 多凭证池均衡（账号池 + API 池）**：利用 `[profiles.<name>.env]` 中的 `CODEX_HOME` 隔离不同凭证目录，再配合 `balance_with` 与 `balance_strategy = "least_loaded"` 实现自动均衡与 429 冷却切换：
  ```toml
  [profiles.think-pro]
  label = "codex-pro"
  kind = "codex"
  tier = "think"
  auth_pool = "codex-account"
  args = ["-m", "o3", "--dangerously-bypass-approvals-and-sandbox"]
  max_concurrent = 4
  weight = 1
  balance_with = ["think-pro-api"]
  balance_strategy = "least_loaded"
  fallback_profiles = ["think-pro-api", "architect"]

  [profiles.think-pro.env]
  CODEX_HOME = "~/.codex"

  [profiles.think-pro-api]
  label = "codex-pro-api"
  kind = "codex"
  tier = "think"
  auth_pool = "openai-api"
  args = ["-m", "o3", "--dangerously-bypass-approvals-and-sandbox"]
  max_concurrent = 12
  weight = 2
  balance_with = ["think-pro"]
  balance_strategy = "least_loaded"
  fallback_profiles = ["think-pro", "architect"]

  [profiles.think-pro-api.env]
  CODEX_HOME = "~/.codex-api"
  ```
- **配置 `agy` 作为高难思考或轻量思考档位**：
  ```toml
  [profiles.architect-fast]
  label = "arch-fast"
  kind = "agy"
  tier = "think"
  auth_pool = "primary-cli"
  args = ["--model", "<你的模型名>", "--dangerously-skip-permissions"]
  max_concurrent = 12
  fallback_profiles = ["think-lite", "think-lite-api"]
  ```
- **配置高并发纯执行档位 `fast-exec`**：绑定 `auth_pool = "fast-api"`（`tier = "exec"`），承接规格清晰的批量实现与单元测试，同时可在高阶档位设置 `spillover_from = ["fast-exec"]` 以便低阶池满载时借用高阶空闲容量。

---

### Step 3：接入 Herdr UI

1. 打印当前环境渲染好的 Herdr 配置片段（模板位于 `config/herdr.config.snippet.toml`）：
   ```bash
   ./scripts/install.sh --print-herdr-snippet
   ```
2. 备份现有 Herdr 配置并将片段**增量合并**到 `~/.config/herdr/config.toml`（不要覆盖你的主题、字体与原有快捷键）：
   ```bash
   cp ~/.config/herdr/config.toml ~/.config/herdr/config.toml.bak.$(date +%Y%m%d%H%M%S)
   # 将上方输出的 statusline / sidebar / popup 快捷键片段合并进 ~/.config/herdr/config.toml
   ```
3. 在 Herdr 窗口中按下 **`Ctrl+B`** 后按 **`Shift+R`** 热重载配置：
   - 顶栏右侧将自动显示实时 Fleet 摘要（`W:<工作中> I:<空闲> B:<阻塞>/<上限>`）。
   - 按 **`Ctrl+B`** 后按 **`Shift+F`** 可随时呼出交互式 TUI 弹窗看板（方向键/jk 选择 Agent，`Enter` 跳转窗格，`p` 触发派发，`d` 切换 Digest 视图，`r` 刷新，`q` 退出）。

---

### Step 4：启动 Web 控制台

#### 方式 A：前台临时启动（推荐首次验证）

```bash
herdr-fleet web --open
# 或自定义地址与端口：
herdr-fleet web --host 127.0.0.1 --port 8765 --open
```

打开浏览器访问 `http://127.0.0.1:8765`。

#### 方式 B：macOS 开机自启（LaunchAgent）

```bash
# 基于 launchd/com.herdr-fleet.web.plist.example 安装并启动 com.herdr-fleet.web
./scripts/install.sh --install-launchd
```

常用维护命令：

```bash
# 查看运行状态
launchctl list | grep com.herdr-fleet.web

# 重启服务
launchctl kickstart -k gui/$(id -u)/com.herdr-fleet.web

# 停止并卸载开机自启
launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.herdr-fleet.web.plist
```

#### 方式 C：Linux 常驻服务（`systemd --user`）

创建 `~/.config/systemd/user/herdr-fleet-web.service`：

```ini
[Unit]
Description=D-fleet (herdr-fleet) Local Web Dashboard
After=network.target

[Service]
Type=simple
ExecStart=%h/.local/bin/herdr-fleet web --host 127.0.0.1 --port 8765
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
```

启用并启动服务：

```bash
systemctl --user daemon-reload
systemctl --user enable --now herdr-fleet-web.service
systemctl --user status herdr-fleet-web.service
```

---

### Step 5：部署验收自检清单

按顺序执行以下 7 条验收命令，确认每一项输出符合预期：

| # | 验收命令 | 预期输出 |
| --- | --- | --- |
| 1 | `herdr-fleet init` | 输出 `Initialized config: ...` 与 `Initialized state DB: ...`，退出码 `0` |
| 2 | `herdr-fleet repos` | 列出 `[repos.*]` 中配置的仓库，本机存在的仓库均显示 `[OK]` |
| 3 | `herdr-fleet resources` | 输出 `Host Guard [OK]: MemFree=... \| DiskFree=...GB \| Load=...`（Linux 上 `MemFree=n/a` 属正常） |
| 4 | `herdr-fleet profiles` | 展示 `AUTH POOLS` 与 `MODEL PROFILES` 表格，已启用凭证池状态为 `READY` |
| 5 | `herdr-fleet status` | 输出 Fleet 总览表；当 Herdr 正在运行时顶部显示已连接及实时 Agent 列表 |
| 6 | `curl -sf http://127.0.0.1:8765/api/state \| python3 -m json.tool \| head -n 30` | 返回包含 `herdr_connected`、`summary`、`auth_pools`、`repos` 等字段的合法 JSON（也可先测 `curl -sf http://127.0.0.1:8765/api/health` 返回 `{"ok": true}`） |
| 7 | `python3 -m unittest discover -s tests -v` | 在 `D-fleet` 仓库根目录执行，全部单元测试 `OK` |

---

## 🚀 日常工作流与常用命令速查

### 标准端到端工作流

```text
submit 发布任务 ─▶ 独立 Planner 拆解 DAG ─▶ dispatch 自动建 Worktree & 并行派工
       ▲                                                │
       │                                     子 Agent 执行 & build-lock 串行构建
       │                                                ▼
  followup 衍生追问 ◀── digest 成果汇总 ◀── report 自动合入 integration 分支
                                                        │
                                                        ▼
                                       merge-push 合入主干并推送 ─▶ cleanup 回收资源
```

### 常用命令速查

```bash
# 1. 查看受管仓库、主机水位、凭证池与模型档位状态
herdr-fleet repos
herdr-fleet resources
herdr-fleet profiles
herdr-fleet profiles --reset-cooldown                 # 清除全部凭证池 429 冷却
herdr-fleet profiles --reset-cooldown codex-account   # 仅清除指定凭证池冷却

# 2. 发布任务（默认 CROSS 跨仓并自动拉起独立并行 Planner）
herdr-fleet submit --title "登录态续期与客户端联动" "详细需求描述..."

# 指定单仓、附件、或显式指定 Planner 模型档位
herdr-fleet submit \
  --repo backend-svc \
  --planner-profile think-pro \
  --attach ./docs/spec.md \
  --title "API 限流中间件重构" \
  "按附件规格实现并补充单测"

# 直接使用已有 Plan JSON 发布并立刻并行派工
herdr-fleet submit --title "批量重构" --plan plan.json --auto-dispatch

# 路由到单实例常驻 Coordinator（或仅登记任务暂不拉起 Planner）
herdr-fleet coordinator start
herdr-fleet submit --coordinator --title "持续架构梳理" "需求描述..."
herdr-fleet submit --no-coordinator --title "草稿任务" "稍后手动应用 Plan"

# 3. 规划、派发与后台自动接力调度
herdr-fleet plan apply T001 plan.json                 # 应用 DAG 计划（支持 '-' 从 stdin 读取）
herdr-fleet plan show T001                            # 查看任务全部子任务与依赖
herdr-fleet dispatch --task T001 --dry-run            # 预演下一波可并行派发的子任务
herdr-fleet dispatch --task T001                      # 正式派发就绪且无写集冲突的子任务
herdr-fleet planner-done T001                         # 关闭独立 Planner Tab 并唤醒排队中的 Planner
herdr-fleet watch --interval 5                        # 后台持续同步状态并自动派发解阻塞子任务

# 4. 实时观测与一页纸成果汇报
herdr-fleet status                                    # 表格查看当前活跃任务与所有 Agent
herdr-fleet status --json                             # 机器可读 JSON 输出
herdr-fleet statusline                                # Herdr 顶栏单行状态（<10ms Socket 直连）
herdr-fleet dashboard                                 # 打开交互式 TUI 看板（Herdr 内按 Ctrl+B Shift+F）
herdr-fleet digest                                    # 汇总全部活跃任务成果
herdr-fleet digest T001                               # 汇总指定任务的一页纸交付摘要

# 5. 子 Agent 协作协议与串行构建锁（通常由子任务书自动指导 Agent 调用）
herdr-fleet build-lock backend-svc -- cargo test --workspace
herdr-fleet wait-for T001-s3 --on T001-s1,T001-s2 --reason "等待上游协议字段合入"
herdr-fleet report T001-s1 \
  --status done \
  --summary "完成限流中间件与单测" \
  --artifacts "src/ratelimit.rs,tests/ratelimit_test.rs" \
  --checks "cargo test: 24 passed"

# 6. 交付后的衍生追问与一键合并推送
herdr-fleet followup T001 --doc docs/design.md --repo core-app "请评估高并发场景下的降级策略"
herdr-fleet merge-push T001 --repo backend-svc --branch main --remote origin "解决冲突后运行单测再推送"

# 7. 任务暂停/恢复、资源清理与任务删除
herdr-fleet pause T001                                # 暂停进行中任务（关闭运行中终端与 Planner，完整保留 worktree 与未提交改动）
herdr-fleet resume T001                               # 恢复已暂停任务并在原 worktree 中自动续跑（加 --no-dispatch 仅恢复状态）
herdr-fleet cleanup --task T001                       # 回收指定任务已完成子任务的 Tab 与 Worktree
herdr-fleet cleanup --all-done                        # 回收所有已完成/失败子任务资源（不会删除已暂停任务的 Worktree）
herdr-fleet cleanup --task T001 --force               # 强制移除含未跟踪文件的 Worktree
herdr-fleet delete T001                               # 彻底删除任务记录并关闭/清理全部关联资源
```

> 也可以通过 `--config /path/to/custom.toml` 临时覆盖默认配置文件路径（例如 `herdr-fleet --config ./dev.toml status`）。

---

## 🗂️ 目录结构与状态文件路径

### 仓库目录结构

```text
D-fleet/
├── bin/
│   └── herdr-fleet                        # CLI 可执行入口（零第三方依赖）
├── herdr_fleet/
│   ├── cli.py                             # 命令行参数解析与分发
│   ├── config.py                          # TOML 配置加载与默认值
│   ├── orchestrator.py                    # DAG 调度、Write-Scope 检测、多池均衡与自动合入
│   ├── db.py                              # SQLite 状态存储（任务、子任务、凭证池冷却与事件流）
│   ├── git_ops.py                         # Worktree 生命周期、集成分支合入与 per-repo flock
│   ├── herdr_client.py                    # Herdr Unix Socket 快速快照与 CLI 控制封装
│   ├── prompts.py                         # Planner / Subagent / Followup / Merge-Push 任务书生成
│   ├── resources.py                       # 动态主机资源水位守卫
│   ├── dashboard.py                       # Statusline、CLI 表格、Digest 与 curses TUI 看板
│   └── web_server.py                      # 本地 HTTP API 与静态 Dashboard 服务
├── web/
│   └── dashboard.html                     # 单文件前端 Web Dashboard
├── config/
│   ├── config.example.toml                # 脱敏默认配置模板
│   └── herdr.config.snippet.toml          # Herdr 顶栏/侧边栏/弹窗快捷键集成片段
├── scripts/
│   └── install.sh                         # 一键安装、Skills 同步与 macOS LaunchAgent 配置脚本
├── launchd/
│   └── com.herdr-fleet.web.plist.example  # macOS LaunchAgent 模板（com.herdr-fleet.web）
├── skills/
│   ├── herdr-fleet/SKILL.md               # 供 AI 助手调用 D-fleet 的内置 Skill
│   └── pstack-workflow/                   # 并行 DAG 规划与独立验收工作流 Skill
├── tests/
│   └── test_fleet.py                      # 自动化单元测试套件
└── README.md
```

### 运行时配置与状态文件路径

| 路径 | 用途 |
| --- | --- |
| `~/.config/herdr-fleet/config.toml` | 主配置文件（可通过环境变量 `HERDR_FLEET_CONFIG` 覆盖） |
| `~/.config/herdr/config.toml` | Herdr 配置文件（合入顶栏/弹窗集成片段） |
| `~/.config/herdr/herdr.sock` | Herdr Unix Socket（可通过环境变量 `HERDR_SOCKET_PATH` 覆盖） |
| `~/.local/state/herdr-fleet/fleet.db` | SQLite 状态数据库（目录可通过 `HERDR_FLEET_STATE_DIR` 覆盖） |
| `~/.local/state/herdr-fleet/briefs/` | 自动生成的 Planner 与各子任务任务书（Markdown） |
| `~/.local/state/herdr-fleet/reports/` | 子任务结构化汇报与详细交付报告归档 |
| `~/.local/state/herdr-fleet/locks/` | 每仓 `build-lock` 文件锁目录 |
| `~/.local/state/herdr-fleet/attachments/` | 通过 Web Dashboard 上传的任务附件存储目录 |
| `~/.local/state/herdr-fleet/exports/` | 从 Git 集成分支按需导出的交付物预览文件 |
| `~/.herdr/worktrees/fleet/` | 并行子任务隔离 Git Worktree 根目录（可在 `[fleet].worktree_root` 修改） |
| `~/.agents/skills/` | 安装后的内置 Agent Skills（`herdr-fleet` 与 `pstack-workflow`） |
| `~/Library/LaunchAgents/com.herdr-fleet.web.plist` | macOS 开机自启配置（仅启用 `--install-launchd` 时生成） |

---

## 🔒 安全与隐私说明

- **本地优先、零外传**：D-fleet 全部调度状态、任务书与汇报均保存在本机 `~/.local/state/herdr-fleet/`，不向任何第三方遥测服务器发送数据。
- **默认仅监听回环地址**：Web Dashboard 默认绑定 `127.0.0.1:8765`，仅允许本机访问；**切勿**在未加鉴权与反向代理的情况下绑定到 `0.0.0.0` 暴露在公网或不可信局域网。
- **文件预览路径白名单**：`/api/artifact` 与本地定位接口严格限制仅可访问 `state_dir`、`worktree_root` 及已注册的 `[repos.*]` 目录树，自动拦截 `..` 路径穿越请求。
- **凭证与代码分离**：API Key、CLI 登录态等凭据全部保存在用户家目录独立路径（如 `~/.codex*` 或本地环境变量）中，切勿将真实密钥写入本仓库或提交至版本库。
- **全自动执行参数边界**：为支持无人值守并行开发，示例 Profile 中可能包含跳过交互审批的 CLI 参数（如 `--dangerously-skip-permissions` / `--dangerously-bypass-approvals-and-sandbox`）。D-fleet 通过独立 Git Worktree、`write_scope` 写集约束与集成分支隔离变更，建议仅在受信任的本地开发仓启用，并通过 `digest` / diff 审查后再执行 `merge-push`。

---

## ❓ 常见问题排查（FAQ）

### 1. 执行 `herdr-fleet` 提示 `command not found`
安装脚本默认将软链放到 `~/.local/bin/herdr-fleet`。请确认已将其加入 `PATH` 并重新加载 shell：
```bash
echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.zshrc   # bash 用户改为 ~/.bashrc
source ~/.zshrc
```

### 2. `herdr-fleet status` 或 Web 界面显示 `herdr_connected: false`
- 确认 Herdr 终端应用已经启动，且当前用户目录下存在 `~/.config/herdr/herdr.sock`。
- 若你自定义了 Herdr Socket 路径，请导出环境变量 `export HERDR_SOCKET_PATH=/your/path/herdr.sock`（使用 LaunchAgent 时需同步写入 plist 环境变量）。

### 3. 子任务一直处于排队/未派发状态，不启动新 Agent
按以下顺序逐项排查：
1. **主机水位拦截**：运行 `herdr-fleet resources`，检查内存、磁盘或负载是否触达 `[guard]` 红线；可适当调宽 `~/.config/herdr-fleet/config.toml` 中 `[guard]` 阈值。
2. **凭证池并发满载或 429 冷却**：运行 `herdr-fleet profiles`，查看对应 `auth_pool` 是否达到 `max_concurrent` 或处于 `COOLDOWN`。确认限额恢复后可用 `herdr-fleet profiles --reset-cooldown` 手动解除冷却。
3. **依赖或 Write-Scope 冲突**：运行 `herdr-fleet dispatch --dry-run` 查看具体 `held` 原因（如上游子任务尚未 `done`，或与正在运行的子任务存在文件路径写集重叠）。

### 4. 我本机只安装了一个 Agent CLI（例如只有 Claude Code 或只有 Codex），怎么配最简单？
1. 在 `~/.config/herdr-fleet/config.toml` 中，把其他未使用的 `[auth_pools.*]` 的 `max_concurrent` 全部设为 `0`。
2. 保留一个启用的凭证池（如 `primary-cli`），将其绑定到 `architect`（以及按需精简后的 `think-pro` / `fast-exec`），统一将 `kind` 改为你本机安装的 CLI 名称（如 `"claude"` 或 `"codex"`）。
3. 将 `[fleet]` 中的 `coordinator_profile`、`planner_profile`、`simple_planner_profile` 均指向你启用的档位名称。

### 5. Web Dashboard 启动报端口 `8765` 被占用，或 macOS LaunchAgent 未生效
- 检查端口占用：`lsof -i :8765`。如需换端口，前台运行 `herdr-fleet web --port 8766`，或重新执行 `./scripts/install.sh --install-launchd --port 8766`。
- 查看 LaunchAgent 状态与错误日志：
  ```bash
  launchctl print gui/$(id -u)/com.herdr-fleet.web | head -n 40
  ```

### 6. 任务完成后如何清理残留的 Git Worktree？
默认开启了 `auto_cleanup_done_worktree = true`；如因中途异常或存在未跟踪临时文件导致 Worktree 未自动删除，可执行：
```bash
herdr-fleet cleanup --task T001 --force
# 若主仓库仍有悬空 worktree 元数据，可在对应仓库下执行：
git -C ~/workspace/core-app worktree prune
```
