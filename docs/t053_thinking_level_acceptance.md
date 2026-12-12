# T053 模型档位思考等级实盘验收

**集成终验通过。** 2026-12-12 在 macOS arm64 对 `5e66e2b` 复验，包含 s4 的 `4266661` 和 s5 的 `9da160f`。首轮 `20f04de` 发现的常驻 Web 配置过期、Pi OpenRouter 的 medium 被提升为 high 两项缺陷均已关闭。Codex、Antigravity 和 Pi 均由真实客户端确认新会话等级。集成门禁 167 项全部通过，含两项浏览器用例。

## 可见窗口复验（L4）

在独立 Web 端口 49505 上，用完整版 Google Chrome for Testing 159.0.8154.59 打开看板。真实窗口内，flash 卡初始继承 low；通过键盘选择 high，点击保存，再从看板重新打开弹窗，仍显示 high。macOS 窗口服务确认 Chrome PID 97262 的窗口 230278 位于屏幕上。操作系统按窗口号截取的 PNG 同时包含浏览器地址、flash 档位和选中值。随后从该次保存的 TOML 启动新 Pi 会话，PID 97674 的 RPC 返回 high，messageCount=0。

物证位于同一归档的 `visible/evidence/`，其中 `os-window.png` 是系统窗口截图，`headed.json` 记录窗口身份、可见性与重开读数，`headed-flash-1.json` 记录新会话。在 macOS 图形登录会话中，将 `retest/evidence/initial.toml` 用作临时配置，启动独立 Web；用 `swiftc "$ev/window.swift" -o "$lab/window"` 构建窗口探针。使用完整版 Chrome 的普通窗口、临时 `--user-data-dir="$lab/profile-retry"`、回环 CDP 端口 0 和 `--enable-automation --no-proxy-server --use-mock-keychain --password-store=basic`（临时浏览器密码存储）。运行 `node "$ev/headed.js" "$lab"` 操作控件，截图后从 work 目录运行 `node "$ev/pi.js" "$ev" headed-flash`。后文 headless-shell 截图用于其余回归对照。

## 集成复验结果

以下文件在 Fleet 归档的 `T053/T053-s3/local/T053-T053-s3/retest/evidence/`。同一 Web PID **85541** 全程监听 **127.0.0.1:65085**。

| 核验项 | 集成代码上的实际观察 | 物证 |
| --- | --- | --- |
| CLI 热刷新 | 看板把 Sol 存为 high 后，另一个 CLI 进程写 low。首次 GET 与重开弹窗均为 low。Web 进程持有的配置先后生成 high、low 两组启动参数，均与对应 Codex 新线程状态相符。只将权重改为 4，回读仍为 low | `retest.json`、`sol-cli-low.png`、`web-config.jsonl`、`sol-cli-low-thread.json` |
| Pi OpenRouter / DeepSeek V4.1 Flash | 看板可选继承、off、low、high、max。看板保存 high 后，Pi RPC 报 high。逐个设置四个非空值，四个新会话逐项匹配；清空后恢复原参数后缀 low | `pi-high.png`、`flash-high-1.json`、`pi-boundaries.json` |
| 拒绝无效等级 | medium 不出现在该卡选项里。CLI 退出 1；带权重变更的 HTTP 请求返回 400。前后配置文件 SHA-256 一致。CLI 对 minimal、xhigh 也分别拒绝，Web 保留上次成功值 | `retest.json`、`pi-boundaries.json` |
| Codex 的独立约束 | 隔离 Codex DeepSeek 档位保留 low、medium、high、max。CLI 写 medium 后 Web 回读 medium，真实线程返回模型 deepseek-v4.1-flash 和 reasoningEffort=medium。该 Codex 档位拒绝 Pi 可用的 off，配置哈希不变，仍读到 medium。Sol 卡仍提供 low 至 ultra 六档 | `retest.json`、`deepcodex-medium-{argv,thread}.json`、`deepcodex-rejection.json` |
| Antigravity Neon 与 Carbon | 看板选择 Neon high、Carbon low。Fleet 为两个新 PTY 会话生成对应的模型后缀、effort 和临时 settings。PTY 分别显示 **Gemini 4 Neon · high**、**Gemini 4 Carbon · low**，日志也记录了相同等级向后端传播。两次启动前后用户 settings 元数据一致 | `neon-high.png`、`carbon-low.png`、`{neon,carbon}-session.json` |
| 旧会话及继承 | 旧 Pi 在保存前后均为 low，PID 87006 与 sessionId 均相同。新 Pi PID 87560 为 high，新 Codex Sol 线程也为 high。清除覆盖后新 Pi 恢复 low、新 Sol 恢复 medium。比对初末 TOML，原有字段均符合预期，唯一主动更改的旧字段是 sol 权重 2 → 4 | `flash-old-{1,2}.json`、`flash-new-1.json`、`clear-browser.json`、`sol-clear-thread.json`、`pi-clear-1.json`、`initial.toml`、`final.toml` |

## 首轮观察

| 操作 | 实际观察 | 归档物证 |
| --- | --- | --- |
| 打开模型配置，三张卡选择 high，保存并重新打开 | 同一 Web 进程 33995、回环端口 58746。初始 flash / neon / sol 分别显示继承 low / low / medium，保存后三卡均显示 high。截图中模型、档位和思考等级同框 | `override-browser.json`、`override-reopened-{flash,neon,sol}.png` |
| 读取新旧 Pi 会话 | 保存前的 Pi PID 34261 在保存前后均报告 low，sessionId 相同。新 Pi PID 35665 对同一模型报告 high。两个会话的 messageCount 均为 0 | `flash-old-{1,2}.json`、`flash-high-{argv,1}.json` |
| 启动新 Codex 线程 | 模型 gpt-6.2-sol，thread/start 返回 reasoningEffort=high、idle、turns=[] | `sol-high-{argv,thread}.json` |
| 检查旧字段，再单改权重 | 对比两份 TOML，三档原有 args、tier、weight、auth_pool、description、label、kind，以及原有角色、池字段值均一致。随后单改 flash 权重 3 → 4，提交体省略 thinking_level，重开保留当时的 medium | `initial.toml`、`override.toml`、`surfaces.json`、`weight.json` |
| 提交无效值 impossible | HTTP 返回 400，CLI 退出 1。含无效值和权重修改的 HTTP 请求，以及无效 CLI 写入前后，配置文件 SHA-256 均为 `b88f3e315831ea6edf7e80fb1e6277f90878df5c03aad39eb58f559f0614606d` | `surfaces.json` |
| CLI 把 sol 从 high 改为 low | TOML、CLI show 和新 Codex 线程均为 low。此时原 Web 进程的 GET 和重新打开的看板均显示 high。由 s4 修复 | `surfaces.json`、`sol-cli-low-thread.json`、`clear-browser.json` 的 initial |
| 在看板清除三个覆盖值 | 三卡重新显示原继承值。新 Codex 线程恢复 medium；新 Pi 会话恢复 low，传给 Pi 的原模型参数重新带有 :low。CLI 清除 Pi 覆盖也恢复 low | `clear-browser.json`、`cleared.toml`、`sol-clear-thread.json`、`flash-clear-{argv,1}.json`、`flash-cli-clear-1.json` |
| 用 OpenRouter 的 DeepSeek V4.1 Flash 选择 medium | 看板保存并重开显示 medium，Fleet 传入 --thinking medium。Pi get_state 返回 high，模型声明 thinkingLevelMap.medium=null。CLI 设置也复现。由 s5 修复 | `medium-reopened-flash.png`、`flash-browser-medium-{argv,1}.json`、`flash-cli-medium-1.json` |

## Antigravity

在独立 HOME 下启动 agy 1.5.29。Fleet 生成 `--model gemini-4-neon-high --effort high`。解析器找到该输入，但隔离环境未登录，跳过 fetchAvailableModels 并返回空目录，随后报告 `failed to apply model override`。交互界面停在登录选择，独立运行 `agy models` 也要求登录。此次未获得会话生效值。参见 `neon-high-argv.json`、`neon-high-diagnostic.txt`、`neon-models.txt`。

s1 独立归档的 `agy-sessions.txt` 记录了匹配参数下的 Neon low 和 Carbon high 会话。其 `agy-resolver.txt` 记录了向后端传播 Neon High、Neon Low、Carbon High，以及冲突参数的拒绝。总控随后提供了沿用已登录普通客户端、仅隔离工作目录和会话 settings 的方式。用首轮浏览器保存的同一份 TOML 独立重试后，PTY 显示 **Gemini 4 Neon · high**，模型目录就绪后的日志记录了向后端传播 Neon (High)。用户 settings 文件的大小、mtime_ns 和 inode 前后一致。全程未读取或复制凭据，未发送模型提示。参见本次的 `neon-authenticated.json` 和总控的 `agy-session-coordinator.json`。

## 证据与复现

首轮物证在 Fleet 归档 `~/.local/state/herdr-fleet/artifacts/T053/T053-s3/local/T053-T053-s3/evidence/`。s1 的两份日志位于 `~/.local/state/herdr-fleet/artifacts/T053/T053-s1/local/T053-T053-s1/`。Chrome for Testing headless-shell 159.0.8154.59 使用临时 user-data-dir 和本地 CDP，Playwright 1.66.0 操作真实控件。Codex 为 0.177.0-alpha.2.1，Pi 为 1.5.2，Python 为 3.15.3。

从待验工作树运行，将证据目录内的 `env.sh`、`launch.py`、`pi.js`、`codex.py` 和初始 TOML 放到临时验收目录。归档的 `env.sh` 中，`inlab` 清空继承环境，并将 HOME、XDG、CODEX_HOME、PI_CODING_AGENT_DIR、Fleet 配置和状态、Herdr socket 均指向本次目录。Web 的 PATH 只含系统目录，用绝对路径启动 Python。所有模型会话在临时 work 目录启动。

1. 以 `initial.toml` 初始化 config.toml，启动 `inlab env PATH=/usr/bin:/bin:/usr/sbin:/sbin /opt/homebrew/bin/python3 "$repo/bin/herdr-fleet" web --host 127.0.0.1 --port "$port"`，端口选用空闲回环端口。以 `inlab node "$ev/pi.js" "$ev" flash-old hold` 建立旧会话。
2. 在 Chrome 打开该端口，点击「模型配置」，按表中顺序选择、保存并重开。自动操作可用归档的 `browser.js`，其读取临时目录下的 port 文件和 chrome/DevToolsActivePort。截图前将 select 滚动至弹窗中间，并验证卡片标题和控件均可见。
3. 从 work 目录执行 `inlab node "$ev/pi.js" "$ev" flash-high` 和 `inlab python3 "$ev/codex.py" sol-high`；在旧 Pi 的驱动终端回车读取第二次状态。驱动从磁盘重载 Fleet 配置，调用生产函数 `_build_effective_agent_args` 后直接执行真实客户端。Pi 使用 RPC get_state，Codex 使用 app-server 的 initialize 和 thread/start，探针没有给会话请求传入等级。
4. 运行 `inlab python3 "$repo/bin/herdr-fleet" models set-profile sol --thinking-level low`，比较 `models show --json`、同端口 `GET /api/models/config` 和新客户端会话。无效写入和配置哈希的完整命令在 `surfaces.py`。看板清除后再次启动两种客户端，比较原始参数与会话。
5. Antigravity 使用已登录的普通客户端。由归档的 `agy.py` 在临时工作目录应用 Fleet 生成的 --settings，读取真实 PTY 的模型状态并记录用户 settings 元数据。模型目录异步加载时须等到会话显示等级，再检查模型传播诊断。

集成复验沿用上述隔离方式，用 `retest/evidence/initial.toml` 初始化。该文件同时声明 OpenRouter Pi 和 Codex DeepSeek 两个档位。执行顺序如下，`ev` 指向本轮证据目录，`lab` 指向其父目录。

1. 在 work 目录用 `inlab env PATH=/usr/bin:/bin:/usr/sbin:/sbin /opt/homebrew/bin/python3 "$ev/live_web.py" "$port"` 启动生产 `serve_forever`；它额外响应 USR1，把同一进程当前持有的档位及生产函数生成的 argv 记入 `web-config.jsonl`。用全新 Chrome 用户目录启动 headless-shell，CDP 只监听回环地址。
2. 设置 NODE_PATH 指向 Playwright，运行 `inlab node "$ev/retest.js" "$lab"`，依次检查保存、首次 GET、回读、原子拒绝及 Codex DeepSeek 线程。随后在 work 目录依次运行 `inlab python3 "$ev/agy.py" neon`、`inlab python3 "$ev/agy.py" carbon` 和 `inlab python3 "$ev/pi-levels.py"`。复验使用安装客户端的原生模型目录，无需配置推理服务密钥。
3. 用 `pi.js` 的 hold 模式在保存期间保持旧 Pi，再用 `browser.js "$lab" override` 和 `browser.js "$lab" clear` 经实际按钮保存与清除。用 `codex.py`、`pi.js` 读取新会话状态，对照归档截图和返回字段。所有 session 证据均来自真实进程输出的选取字段。

首轮按单层仓库锁运行 `herdr-fleet build-lock D-fleet -- python3 tools/check_repo.py --all`。162 项测试通过，耗时 145.327 秒，静态检查通过，退出码 0；其中两项浏览器用例实际执行。参见 `gate-baseline.txt`。实盘验收使用独立的真实 Web、HTTP、浏览器、SQLite、TOML 和客户端，未引入 Mock。验证终点为客户端会话状态或解析诊断；未调度现有 Herdr pane，未验证推理服务端执行。

集成基线使用相同的单层锁命令及浏览器环境执行全量门禁，167 项全部通过，耗时 145.383 秒，退出码 0。单独运行 `python3 tools/check_repo.py` 收口，静态检查通过。门禁摘要见 `retest/evidence/gate-integrated.txt`。
