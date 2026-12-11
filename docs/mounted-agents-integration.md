# 挂载 Agent（Mounted / Standing Agent）外部接入指南

本指南面向**常驻型、非任务型**的外部 Agent —— 例如 ChatOps/IM 机器人、告警巡检器、Webhook 网关、定时同步器等 —— 说明如何把这些进程接入 Herdr Fleet 的实时总览看板。它们不是 DAG 任务里的 Planner/Worker，不消耗 LLM 认证池，也不参与任务派发；它们只需要向 Fleet 注册身份，并通过心跳与上报保持"在线 / 指标 / 活动流"可见。

> 目标读者：外部 Agent 的开发者。所有接口均为本机 `herdr-fleet web` 服务（默认 `http://127.0.0.1:8765`）的 HTTP REST API；CLI 与 REST 共享同一份 SQLite 状态。

---

## 1. 数据契约

### 1.1 身份与生命周期字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `agent_id` | string | 必填。`^[a-z0-9][a-z0-9._-]{0,79}$`，全局唯一；与内置 poller ID 冲突会被拒绝（409） |
| `name` | string | 展示名，缺省回退为 `agent_id`，最长 120 |
| `kind` | string | 必填。开放 slug，`^[a-z0-9][a-z0-9._:-]{0,63}$`，如 `im_bot`、`watcher` |
| `category` | string | 分组标签，如 `ops`、`customer-support`，最长 64 |
| `description` | string | 自由描述，最长 2000 |
| `status` | enum | 见 1.2；缺省 `online` |
| `enabled` | bool | `false` 时进入 `paused`，不纳入活跃计数 |
| `heartbeat_ttl_sec` | int | 心跳存活秒数，`[10, 86400]`，缺省 `180` |
| `capabilities` | string[] | 能力标签，最多 32 个，每个最长 64 |

服务端返回的派生字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `source` | `external` / `builtin` | 外部挂载 Agent 恒为 `external` |
| `is_active` | bool | 是否计入活跃/集群总数（在线、启用、且未超 TTL） |
| `ttl_expired` | bool | 心跳是否已超时 |
| `ttl_remaining_sec` | int | 距离自动离线剩余秒数 |
| `last_heartbeat_at` | RFC3339 | 最近心跳时间（UTC） |

### 1.2 状态枚举

```
online | active | idle | polling | degraded | auth_required | error | offline | paused
```

- 活跃（计入集群总数、进入看板活跃区）：`online / active / idle / polling / degraded / auth_required / error`
- 非活跃：`offline / paused`（`paused` 一律非活跃）
- **TTL 自动离线**：超过 `heartbeat_ttl_sec` 未心跳，状态在读取时自动推导为 `offline`、`is_active=false`，无需外部显式改写。

### 1.3 通用 `display` Schema

`display` 是看板渲染的核心，服务端会对所有文本做脱敏与长度裁剪：

```json
{
  "summary_text": "监听运维群指令，今日已响应 12 条",
  "metrics": [
    {"key": "groups", "label": "在线群聊", "value": 3, "unit": "个", "tone": "info"},
    {"key": "responded_today", "label": "今日响应", "value": 12, "tone": "good"}
  ],
  "badges": [
    {"label": "长连接正常", "tone": "good"},
    {"label": "1 张卡片待处理", "tone": "warn"}
  ],
  "tags": ["chatops", "ops"],
  "action_hint": "需要重新扫码登录时，点击机器人菜单「重新授权」",
  "recent_items": []
}
```

- `summary_text`：一句话状态，≤ 500 字符。
- `metrics`：最多 16 个；`value` 只能是标量；`tone ∈ neutral|good|info|warn|error`。
- `badges`：最多 16 个，字符串或 `{label, tone}`。
- `tags`：最多 16 个，每个 ≤ 64 字符。
- `action_hint`：给运维人员的可执行提示，≤ 2000 字符。

### 1.4 活动流 `recent_items`

`recent_items` 用于呈现"最近发生了什么"（如最近处理的群消息、最近推送的卡片）：

```json
[
  {
    "id": "evt-20261211-001",
    "title": "回复用户咨询",
    "level": "info",
    "status": "done",
    "summary": "已在「运维支持群」回复并 @ 提问人",
    "timestamp": "2026-12-11T05:20:00Z",
    "tags": ["chatops", "support"],
    "linked_task_id": "T047",
    "detail": {"channel": "ops-support", "latency_ms": 820}
  }
]
```

- `level ∈ info|warn|error|fatal|success`，缺省 `info`。
- `linked_task_id`：可选，关联 Fleet 任务（`T<digits>`，如 `T047`），看板会显示为可跳转任务。
- 单次上报最多 50 条，服务端保留最近 50 条，`detail` ≤ 16KB。

---

## 2. 安全约束

1. **请求体上限 256KB**：超过 `MAX_MOUNTED_PAYLOAD_BYTES` 直接 `413`，绝不落库。
2. **自动脱敏**：`Bearer/Basic` 令牌、`Cookie`、`Authorization`、`api_key/secret/password`、OSS `Signature`/`OSSAccessKeyId`、PEM 私钥、`sk-*`/`ghp_*`/`AKIA*`/`LTAI*` 等会在**入库前**与**返回时**双重脱敏为 `[REDACTED]`。请勿把敏感值放进 `display`/`recent_items`——即便脱敏，也不要依赖它作为安全边界。
3. **XSS 防护**：`display` 与 `recent_items` 的文本应视为**纯文本**。看板负责转义渲染；外部 Agent 不要上报 HTML/JS 片段。
4. **本机访问**：`herdr-fleet web` 默认只监听 `127.0.0.1`。跨机接入请走 SSH 隧道或反向代理，不要直接暴露到公网。

---

## 3. HTTP REST API

基址：`http://127.0.0.1:8765`

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/mounted-agents` | 列出全部挂载 Agent 与聚合 `summary`、`presets` |
| `GET` | `/api/mounted-agent/detail?id=<agent_id>&items_limit=50&runs_limit=30` | 单个 Agent 详情 + 活动流（内置 poller 另含 runs） |
| `POST` | `/api/mounted-agent/register` | 注册或幂等更新（同 ID 覆盖） |
| `POST` | `/api/mounted-agent/heartbeat` | 心跳；可携带状态/指标；支持 `auto_register:true` |
| `POST` | `/api/mounted-agent/report` | 上报 `display.metrics`/`badges`/`recent_items` 并刷新心跳；**不会自动注册** |
| `POST` | `/api/mounted-agent/remove` | 注销并级联删除活动流 |

`GET /api/state` 会同时透出：`summary.mounted_agents`、`summary.standing_agents`、`summary.total_agents`，以及顶层 `mounted_agents`（列表）与 `mounted_summary`（聚合），并保留 `pollers` / `poller_summary`。

### 3.1 注册

```bash
curl -sS -X POST http://127.0.0.1:8765/api/mounted-agent/register \
  -H 'Content-Type: application/json' \
  -d '{
    "agent_id": "ops-chat-bot",
    "name": "运维值守机器人",
    "kind": "im_bot",
    "category": "ops",
    "heartbeat_ttl_sec": 120,
    "capabilities": ["chat", "card"],
    "display": {"summary_text": "正在建立长连接通道"}
  }'
```

### 3.2 心跳

```bash
curl -sS -X POST http://127.0.0.1:8765/api/mounted-agent/heartbeat \
  -H 'Content-Type: application/json' \
  -d '{"agent_id": "ops-chat-bot", "status": "active", "summary": "长连接正常"}'
```

未注册且未带 `auto_register:true` 返回 `404`；带 `auto_register:true` 会以缺省 `kind=external` 自动注册。

### 3.3 上报指标与活动流

```bash
curl -sS -X POST http://127.0.0.1:8765/api/mounted-agent/report \
  -H 'Content-Type: application/json' \
  -d '{
    "agent_id": "ops-chat-bot",
    "status": "active",
    "summary": "已处理 2 条新消息",
    "metrics": [
      {"key": "groups", "label": "在线群聊", "value": 3, "tone": "info"},
      {"key": "responded_today", "label": "今日响应", "value": 12, "tone": "good"}
    ],
    "recent_items": [
      {"id": "evt-1", "title": "回复用户咨询", "level": "info", "status": "done",
       "summary": "已在运维群回复", "linked_task_id": "T047"}
    ],
    "replace_items": false
  }'
```

- `replace_items=false`（缺省）按 `id` 合并；`true` 则先清空旧活动流再写入本次列表。
- `/report` 对未注册 `agent_id` 始终返回 `404`，**即使请求带 `auto_register:true` 也不会建行**。

### 3.4 查询与注销

```bash
curl -sS http://127.0.0.1:8765/api/mounted-agents
curl -sS 'http://127.0.0.1:8765/api/mounted-agent/detail?id=ops-chat-bot'
curl -sS -X POST http://127.0.0.1:8765/api/mounted-agent/remove \
  -H 'Content-Type: application/json' -d '{"agent_id": "ops-chat-bot"}'
```

### 3.5 状态码

| 码 | 含义 |
| --- | --- |
| `200` | 成功 |
| `400` | 参数非法（ID/kind/status/TTL/enabled 不合法、JSON 非对象） |
| `404` | Agent 不存在（心跳未注册、report 未注册、detail/remove 不存在） |
| `409` | `agent_id` 与内置 poller 冲突 |
| `413` | 请求体超过 256KB |

---

## 4. CLI

```bash
herdr-fleet mounted list [--json]
herdr-fleet mounted detail <agent_id> [--items-limit 50] [--runs-limit 30] [--json]
herdr-fleet mounted register <agent_id> --name <NAME> --kind <KIND> \
  [--category ...] [--description ...] [--ttl 180] [--status online] \
  [--capabilities a,b] [--display '<JSON>'] [--disabled]
herdr-fleet mounted heartbeat <agent_id> [--status online] [--summary ...] \
  [--metrics '<JSON array>'] [--ttl 180] [--auto-register] [--name ...] [--kind ...]
herdr-fleet mounted report <agent_id> [--status ...] [--summary ...] \
  [--metrics '<JSON>'] [--badges '<JSON>'] [--items '<JSON>'] \
  [--display '<JSON>'] [--replace-items]
herdr-fleet mounted remove <agent_id>
```

`herdr-fleet status --json` 的 `summary.mounted_agents / standing_agents / total_agents` 与 `mounted list` 口径一致。

---

## 5. ChatOps 机器人最小可用接入示例

ChatOps / IM 机器人通常是**常驻进程**：先与消息通道建立长连接/订阅事件，再把自身运行状态镜像到 Fleet。下面是一个**零第三方依赖**（仅标准库 `urllib`）的 `StandingAgentFleetReporter`，可直接复制使用。

<!-- BEGIN StandingAgentFleetReporter -->
```python
import json as _json
import threading as _threading
import urllib.error as _urlerror
import urllib.request as _urlrequest


class StandingAgentFleetReporter:
    """Mirror a long-running IM/ChatOps bot into herdr-fleet (register + heartbeat + metrics + shutdown)."""

    def __init__(self, base_url, agent_id, *, name="", kind="im_bot", category="chatops",
                 heartbeat_ttl_sec=120, heartbeat_interval_sec=30, timeout=5.0):
        self.base_url = str(base_url).rstrip("/")
        self.agent_id = agent_id
        self.name = name or agent_id
        self.kind = kind
        self.category = category
        self.heartbeat_ttl_sec = int(heartbeat_ttl_sec)
        self.heartbeat_interval_sec = float(heartbeat_interval_sec)
        self.timeout = float(timeout)
        self._stop = _threading.Event()
        self._thread = None
        self._metrics = []
        self._lock = _threading.Lock()

    # --- HTTP helpers (stdlib only) ---
    def _post(self, path, payload):
        data = _json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = _urlrequest.Request(
            self.base_url + path, data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        try:
            with _urlrequest.urlopen(req, timeout=self.timeout) as resp:
                return _json.loads(resp.read().decode("utf-8"))
        except _urlerror.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError("POST %s failed (%s): %s" % (path, exc.code, detail)) from exc

    def _get(self, path):
        with _urlrequest.urlopen(self.base_url + path, timeout=self.timeout) as resp:
            return _json.loads(resp.read().decode("utf-8"))

    # --- lifecycle ---
    def register(self, summary_text=""):
        return self._post("/api/mounted-agent/register", {
            "agent_id": self.agent_id,
            "name": self.name,
            "kind": self.kind,
            "category": self.category,
            "heartbeat_ttl_sec": self.heartbeat_ttl_sec,
            "display": {"summary_text": summary_text or "Standing bot starting"},
        })

    def heartbeat(self, *, status=None, summary=None):
        payload = {"agent_id": self.agent_id}
        if status is not None:
            payload["status"] = status
        if summary is not None:
            payload["summary"] = summary
        return self._post("/api/mounted-agent/heartbeat", payload)

    def set_metrics(self, metrics):
        with self._lock:
            self._metrics = list(metrics or [])

    def snapshot_metrics(self):
        with self._lock:
            return list(self._metrics)

    def report(self, *, status=None, summary=None, items=None, metrics=None, replace_items=False):
        payload = {"agent_id": self.agent_id, "replace_items": bool(replace_items)}
        if status is not None:
            payload["status"] = status
        if summary is not None:
            payload["summary"] = summary
        payload["metrics"] = list(self.snapshot_metrics() if metrics is None else metrics)
        if items is not None:
            payload["recent_items"] = list(items)
        return self._post("/api/mounted-agent/report", payload)

    def _beat_loop(self):
        while not self._stop.wait(self.heartbeat_interval_sec):
            try:
                self.report(status="active", metrics=self.snapshot_metrics())
            except Exception:
                pass

    def start(self):
        if self._thread is None:
            self._stop.clear()
            self._thread = _threading.Thread(
                target=self._beat_loop, daemon=True,
                name="standing-fleet-%s" % self.agent_id,
            )
            self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def shutdown(self):
        self.stop()
        return self._post("/api/mounted-agent/remove", {"agent_id": self.agent_id})
```
<!-- END StandingAgentFleetReporter -->

### 5.1 使用方式

```python
reporter = StandingAgentFleetReporter(
    "http://127.0.0.1:8765",
    "ops-chat-bot",
    name="运维值守机器人",
    heartbeat_ttl_sec=120,
    heartbeat_interval_sec=30,
)

reporter.register(summary_text="正在建立长连接通道")
reporter.start()  # 后台定时心跳（在线即续命）

try:
    # ==== 你的机器人主循环 ====
    # 收到群消息 / 卡片回调时更新指标与活动流：
    reporter.set_metrics([
        {"key": "groups", "label": "在线群聊", "value": 3, "tone": "info"},
        {"key": "responded_today", "label": "今日响应", "value": 12, "tone": "good"},
        {"key": "pending_cards", "label": "待处理卡片", "value": 1, "tone": "warn"},
    ])
    reporter.report(
        status="active",
        summary="已响应 12 条消息，1 张卡片待处理",
        items=[{
            "id": "evt-20261211-001",
            "title": "回复用户咨询",
            "level": "info",
            "status": "done",
            "summary": "已在运维群回复",
            "linked_task_id": "T047",
        }],
    )
    # bot.run_forever()  # 长连接/事件循环
finally:
    reporter.shutdown()  # 优雅退出：注销并清理活动流
```

### 5.2 典型心跳/存活建议

- `heartbeat_interval_sec` 取 `heartbeat_ttl_sec` 的 **1/3 ~ 1/2**（如 TTL 120s，心跳 30~40s）。
- 断线重连期间请调用 `heartbeat(status="degraded", summary="长连接断开，重连中")`，恢复后改回 `active`。
- 凭证失效时用 `heartbeat(status="auth_required", summary="需要重新授权")`，看板会进入告警区并展示 `action_hint`。

---

## 6. 接入检查清单

- [ ] `agent_id` 合法且全局唯一，不与内置 poller 冲突。
- [ ] 进程启动即 `register`，运行中按 TTL 的 1/3~1/2 周期心跳。
- [ ] 指标与活动流只放纯文本，绝不拼 Token/签名。
- [ ] 退出前调用 `remove`（或至少停止心跳让其自然离线）。
- [ ] 跨机接入使用 SSH 隧道/反向代理，不暴露服务到公网。
