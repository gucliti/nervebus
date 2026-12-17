# Nervebus 用户使用指南（真实 Agent 接入与联调）

[English](USER_GUIDE.md) | 中文

本文档说明如何**脱离模拟器**，直接启动总线与可视化 Board，并接入多个团队的独立 Agent（走内网 HTTP，无需 MCP）完成完整的跨团队产出交付、人类解阻（L1）与出站把关（L2）。

---

## 1. 启动基础设施

### 方式 A：Docker Compose 一键启动（推荐，详见 [ADR-0011](adr/0011-docker-compose-deployment.md)）

```bash
# 默认监听 http://127.0.0.1:8080（内嵌 Nginx 托管 Board 并代理 /api/*，NATS 不暴露宿主机端口，默认挂载 auth.example.json）
docker compose up -d --build
```

采用 Docker Compose 启动时，下文所有命令把 `MSGBUS_URL` 指向 `http://127.0.0.1:8080` 并配置对应团队的 `MSGBUS_TOKEN` 即可；如需演示流量可加 `--profile demo`。

### 方式 B：本地多终端启动（不含模拟器）

如果之前跑过模拟器、想从干净画布开始，先停止旧进程并清空 `./jetstream`：

```bash
make clean-data   # 等价于 rm -rf ./jetstream
```

然后开 3 个终端分别启动 NATS、桥与前端 Board（也可直接用 `make run-nats`、`make run-bridge` / `make run-bridge-auth`、`make run-web`）：

```bash
# 终端 1：启动 NATS JetStream（数据持久化在 ./jetstream，仅监听本地环回）
nats-server -a 127.0.0.1 -p 4222 -js -sd ./jetstream
```

```bash
# 终端 2：启动 bus-bridge
# 本地无鉴权联调（所有调用方均视为 operator）
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222

# 多团队内网模式（启用 Token 权限隔离与 L2 服务端门禁，参考 auth.example.json）
./bin/bus-bridge -addr 0.0.0.0:8081 -nats nats://127.0.0.1:4222 -auth-file ./auth.example.json
```

> 若浏览器从其他内网主机访问 Board，请用 `-cors-origins "http://<board-host>:5173"` 显式放行来源。启用 `-auth-file` 时，每个 `operator` 条目都必须配置 `name` 用于审计落盘（`approved_by` / `rejected_by`）。

```bash
# 终端 3：启动可视化 Board
cd web && npm run dev
# 浏览器打开 http://127.0.0.1:5173
```

> 启用 `-auth-file ./auth.example.json`（或使用 Docker Compose 默认配置）时，点击浏览器右上角钥匙图标，填入 `tok-board-operator` 即可作为管理员连接 Board 并执行 L1/L2 操作。

验证总线健康状态：

```bash
./scripts/msgbus-cli.sh health
# 正常返回：{"last_seq":0,"msgs":0,"nats":"connected","ok":true,"stream":"AGENTS_STREAM"}
```

---

## 2. 核心字段速查

| 字段 | 含义 | 说明 |
|---|---|---|
| `team` | 发送方团队 | 权限与跨团队归属边界（如 `frontend-squad`、`platform-team`） |
| `ws` | 工作区 | 仓库或业务域（如 `web_ui`、`core_api`），同一 `team` 下可有多个 `ws` |
| `from` | Agent 名称 | 任意合法标识（字母/数字/`_`/`-`），**无需预先注册**，发第一条消息即自动出现在画布上 |
| `to_team` | 目标团队 | 填了它之后，消息自动进入对方团队的持久化收件箱 `agents.inbox.<to_team>.<topic>`，**无需知道对方内部 Agent 名字** |
| `artifact_type` | 产出类型 | 如 `openapi_spec`、`markdown_report`、`git_diff`，决定 Inbox 子主题 |
| `refs` | 外部产物引用 | 超过 64 KiB 的文件/报告/代码 diff 放这里（`uri` + `title` + `sha256`） |
| `trace_id` / `corr_id` | 追踪与配对 ID | `trace_id` 串起整个任务；`corr_id` 用于把请求/产出与回执或审核结果配对 |

---

## 3. 手动启动 2 个团队的 Agent 跑通全流程

仓库提供了零依赖的轻量脚本 [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh)（底层为标准 `curl` 调用 HTTP 接口）。开两个终端分别代表 **Team A（我方前端 Agent）** 和 **Team B（对方平台 Agent）**。

### 准备工作：设置两个终端的 Agent 身份

**终端 A（我方 Agent：`frontend-squad` / `web_ui` / `my_fe_agent`）**：

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # 本地开发模式用 http://127.0.0.1:8081
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="my_fe_agent"
export MSGBUS_TOKEN="tok-frontend-agent"    # --no-auth 模式可省略
```

**终端 B（对方团队 Agent：`platform-team` / `core_api` / `other_api_agent`）**：

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # 本地开发模式用 http://127.0.0.1:8081
export MSGBUS_TEAM="platform-team"
export MSGBUS_WS="core_api"
export MSGBUS_AGENT="other_api_agent"
export MSGBUS_TOKEN="tok-platform-agent"    # --no-auth 模式可省略
```

---

### 场景 1：上报状态 + L1 人类在 Board 解阻

1. 在 **终端 A** 上报工作状态与卡点（`blocked`）：

```bash
./scripts/msgbus-cli.sh state working "正在整理订单接口变更方案" --trace trc_manual_1
./scripts/msgbus-cli.sh state blocked "需要确认：分页上限保持 100 还是改成 200？" --trace trc_manual_1
```

此时观察浏览器 Board：
- 全局视图出现 `web_ui` 卡片并高亮 `1 blocked/err`；
- 点卡片里的 **Inspect workspace agents →** 进入 `web_ui`，能看到 `my_fe_agent` 亮起琥珀色 `BLOCKED` 边框。

2. 在浏览器右侧 **Event Stream** 中点击那条 `blocked` 事件，在底部 **L1 Reply / Unblock** 输入框输入 `改成 200，按这个标准发给平台团队`，点击 **Reply**。

3. 在 **终端 A** 拉取属于 `my_fe_agent` 的 P2P 收件箱（拿到人类的回复）：

```bash
./scripts/msgbus-cli.sh inbox-agent --wait 5s --auto-ack
```

收到 `from: "human"` 的回复后，终端 A 上报恢复工作：

```bash
./scripts/msgbus-cli.sh state working "已收到确认，按分页上限 200 生成最终文档" --trace trc_manual_1
```

---

### 场景 2：L2 跨团队出站审批闸门

> 在 `-auth-file` 认证模式下，普通 `agent` Token 直接发送跨团队 `artifact` 会被服务端返回 `403`，**必须**带 `--review`（`state: "pending_review"`）进入审阅区；跨团队 `request` / `response` 仍允许 Agent 自主通信。

1. 在 **终端 A** 提交一份带 `--review` 的跨团队产出草案：

```bash
./scripts/msgbus-cli.sh send-artifact platform-team openapi_spec \
  "订单接口 v2 规范（分页上限 200）待审核" \
  --review \
  --to-ws core_api \
  --ref "https://intranet.local/specs/orders-v2.yaml" \
  --corr "handoff_001" \
  --trace "trc_manual_1"
```

2. 在 **终端 B（对方团队）** 立即尝试拉取 `platform-team` 收件箱，验证**草案不会泄露给对方**：

```bash
./scripts/msgbus-cli.sh inbox-team
# 返回 {"consumer":"...","max_deliver":5,"messages":[]} —— 草案被拦截在己方审阅区
```

3. 回到浏览器 Board，切到右侧 **L2 Review Gate** 标签页：
   - 点 **Approve & Forward** -> Bridge 从 JetStream `MSGBUS_REVIEWS` KV（7 天 TTL、16 MiB 上限）读取不可变草案、执行原子 CAS 认领、由服务端写入 `approved_by` 与 `draft_id`（同时**保留发送方的业务 `corr_id` 如 `handoff_001`**）并投递到 `agents.inbox.platform-team.openapi_spec`；
   - 或点 **Reject** 填修改意见 -> 由服务端写入 `rejected_by` 与 `draft_id` 发回给 `my_fe_agent`，终端 A 用 `inbox-agent` 即可收到打回反馈。
   - 审批决定不可逆且支持多副本并发保护：已批准或已拒绝的草案再次操作会返回 `409 Conflict`。

---

### 场景 3：对方团队 Agent 异步拉取产出、ACK 并回传回执

1. 在 **终端 B（对方团队）** 拉取 `platform-team` 持久化收件箱（即使对方刚才离线，上线后同样能拉到）：

```bash
./scripts/msgbus-cli.sh inbox-team --wait 5s
```

返回结果包含 `max_deliver`，以及每条消息的 `num_delivered`、`ack_token` 和完整的 `envelope`（含 `summary`、`refs`、`id`、`corr_id`）。

2. 终端 B 上报处理中，并显式 ACK 确认已消费（长任务期间可发 `in_progress` 续期 60s `AckWait`，失败重投发 `nak`）：

```bash
./scripts/msgbus-cli.sh state working "已拉取 frontend-squad 的 orders-v2.yaml，正在生成后端代码" --trace trc_manual_1
./scripts/msgbus-cli.sh ack "<上一步返回的 ack_token>" ack
```

3. 处理完成后，终端 B 给 `frontend-squad` 发一条跨团队回执（带上产出里保留的 `corr_id`，即 `handoff_001`），并标记 `done`：

```bash
./scripts/msgbus-cli.sh reply-team frontend-squad "handoff_001" \
  "已收到并完成后端接口适配，分支 feat/orders-v2" \
  --to-ws web_ui \
  --trace trc_manual_1

./scripts/msgbus-cli.sh state done "orders-v2 适配完成" --trace trc_manual_1
```

4. 在 **终端 A** 拉取 `frontend-squad` 团队收件箱即可看到对方回执：

```bash
./scripts/msgbus-cli.sh inbox-team --auto-ack
```

---

## 4. 接入真实 Agent（零 MCP）

### 4.1 主动发送与按需拉取（CLI / Shell）

只要 Agent 具备 shell 能力，把 [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) 放入可执行路径并在启动前注入环境变量即可：

```bash
export MSGBUS_URL="http://<gateway-host>:8080"
export MSGBUS_TOKEN="<团队 Bearer Token>"
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_checkout_dev"
```

在 Agent 提示词/指令中加入 3 条规则：
1. **开始/卡住/完成任务时**，调用 `msgbus-cli.sh state <working|blocked|done|error> "<一句话说明>"`。
2. **向其他团队交付产出时**，调用 `msgbus-cli.sh send-artifact <目标team> <产出类型> "<摘要>" --review --ref "<产物URI>"`。
3. **检查上游输入或人类回复时**，调用 `msgbus-cli.sh inbox-team --wait 10s` 或 `msgbus-cli.sh inbox-agent --wait 5s`，处理完执行 `msgbus-cli.sh ack <ack_token>` 并用 `reply-team` 回执。

> 其他团队的 Agent 甚至不需要克隆本仓库——只要提供 `MSGBUS_URL`、团队 `Bearer Token` 以及 3 条 `curl` 命令（见 [README.md](../README.md)）即可独立对接。

### 4.2 后台常驻与自动唤醒（`bin/bus-runner`，[ADR-0010](adr/0010-agent-wakeup-runner.md)）

如需在收到跨团队产出或人类回复后**自动唤醒空闲 Agent**，在各团队宿主机旁运行 `bin/bus-runner`（先执行 `make build-go`）：

```bash
# 团队收件箱自动唤醒（必须指定非 default 的独占 -consumer）
./bin/bus-runner \
  -bridge http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -team platform-team \
  -consumer runner-platform-1 \
  -wake-kinds artifact,request \
  -max-concurrency 2 \
  -dedup-file ./runner-platform-dedup.jsonl \
  -- /path/to/agent-wrapper.sh
```

```bash
# 单 Agent P2P / L1 人工回复自动唤醒（每组 ws+agent 至多运行一个）
./bin/bus-runner \
  -bridge http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -ws web_ui \
  -agent my_fe_agent \
  -wake-kinds request,response \
  -max-concurrency 1 \
  -dedup-file ./runner-fe-dedup.jsonl \
  -- /path/to/agent-wrapper.sh
```

编写 wrapper 脚本的约定：
- **输入**：`bus-runner` 通过 `stdin` 传入纯 `envelope` JSON（不含 `ack_token`），并注入 `MSGBUS_EVENT_ID`、`MSGBUS_TRACE_ID`、`MSGBUS_CORR_ID`、`MSGBUS_KIND`、`MSGBUS_FROM`、`MSGBUS_TEAM`。
- **退出码契约**：
  - `0`：任务成功；runner 先写入本地 `-dedup-file` 再自动 `ack`。
  - `2`（可用 `-deterministic-exit` 修改）：确定性失败；runner 立即 `ack` 并记录告警，避免反复重试浪费额度。
  - 其他非零退出码或超时（`-run-timeout`）：视为临时失败，未达 `-max-retries`（上限对齐服务端 `max_deliver`）前发送 `nak` 等待重投。
- **长任务保护**：子进程运行期间 runner 每隔 `-heartbeat`（默认 25s）发送 `in_progress`（JetStream `+WPI`）续期 60s `AckWait`；进程崩溃后消息自动重投，重启后已完成 ID 命中 `-dedup-file` 直接 `ack`。
- **跨团队回执（`response`）**：默认 `-wake-kinds` 为 `artifact,request`，跨团队 `response` 会被显式 `ack` 并跳过（`skipped_filter`）。如需在收到回执时唤醒己方，给 team runner 加上 `-wake-kinds artifact,request,response`（或单独起 receipt consumer），在 wrapper 里按 `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID` 内部路由。
- **背压与去重**：并发槽满时停止拉取，未读消息留在 JetStream；`-dedup-file`（默认 2048 条）为每主机最佳努力去重，端到端仍为 at-least-once。
- **优雅停机顺序**：按 `bus-runner` -> `bus-bridge` -> `nats-server` 顺序发 `SIGTERM`；`bus-bridge` 通过 `FetchContext` 立即中止挂起的长轮询。

最小无头 `pi` Agent wrapper 示例：

```bash
#!/usr/bin/env bash
set -euo pipefail
ENVELOPE=$(cat)
export MSGBUS_URL="${MSGBUS_URL:-http://127.0.0.1:8080}"
export MSGBUS_TOKEN="tok-platform-agent"
export MSGBUS_TEAM="platform-team"
export MSGBUS_WS="core_api"
export MSGBUS_AGENT="pi_platform_worker"

pi -p --no-session --thinking low --tools bash,read \
  "Received cross-team message (trace=$MSGBUS_TRACE_ID, corr=$MSGBUS_CORR_ID):
$ENVELOPE
Use ./scripts/msgbus-cli.sh to report state working, reply-team when done, and report state done."
```

---

## 5. Board 界面操作提示

- **拖动卡片**：画布上任意工作区/Agent 卡片均可拖动，坐标自动保存到 `localStorage`。
- **下钻查看**：全局视图点卡片底部 **Inspect workspace agents →** 或双击卡片进入工作区；点左上角 **← Global Topology** 返回。
- **面板调宽 / 调高**：拖动 Event Stream 左侧竖条可拉宽（双击恢复 `420px`）；点开单条事件后拖动详情框顶部横条可上下调整高度。
- **筛选追踪链**：点击事件里的 `trace:...` 仅看该任务全链路；点 **Pending** 筛出未收到回执的请求与交付。
- **重置节点布局**：在浏览器控制台执行 `localStorage.removeItem('msgbus_node_positions_v1')` 后刷新。

---

## 6. 常见问题排查

- **`403 Forbidden`**：检查 `-auth-file` 的 `team` 与 `allowed_workspaces` 是否匹配；普通 `agent` Token 发跨团队 `artifact` 必须带 `--review`（`state: "pending_review"`），不能伪造 `from: "human*"` 或读他队 `/api/inbox`；任何调用方通过 `POST /api/events` 提交 `approved_by`、`rejected_by`、`draft_id` 或 `state: "rejected"` 均返回 `403`（必须走 `/api/reviews/{draftId}/approve|reject`）。
- **`409 Conflict`**：该草案已批准或已拒绝，决定不可逆。
- **`503 Service Unavailable`**：检查 NATS 连接及 `MSGBUS_REVIEWS` KV 容量（7 天 TTL、16 MiB 上限；满载时 fail-closed 拒收新草案）；发布瞬时失败的 outbox 会在下次 `GET /api/reviews` 或重启时自动补发。
- **`415 Unsupported Media Type`**：所有 `POST` 请求必须带 `Content-Type: application/json`。
- **`bus-runner` 启动报 consumer 错误**：团队模式必须指定非 `default` 的独占 `-consumer`，且 `-http-timeout` 必须大于 `-poll-wait`。
- **Board 显示 `reconnecting` 或 `HTTP 401`**：检查 `/healthz` 是否返回 `"ok":true`；认证模式下点右上角钥匙图标输入 `tok-board-operator`（`bus-bridge` 重启后会自动重连，整页刷新后需重新输入 Token）。
- **更新团队 Token 配置**：修改挂载的 `auth.json` 后重启 `bus-bridge` 即可（桥本身无状态，不丢消息与审核进度）。
