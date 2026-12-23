# Nervebus 用户使用指南（真实 Agent 接入与联调）

[English](USER_GUIDE.md) | 中文

本文档说明如何**脱离模拟器**，直接启动总线与可视化 Board，并接入多个团队的独立 Agent（走内网 HTTP，无需 MCP）完成完整的跨团队产出交付、人类解阻（L1）与出站把关（L2）。

---

## 1. 启动基础设施

> **3 分钟速通（零 LLM 依赖）**：只想先亲手感受一次完整的 `A -> B -> A` 自动往返和 L1 双路唤醒，直接运行：
>
> ```bash
> make demo-pingpong
> ```
>
> 该脚本会在临时目录拉起真实 `nats-server` + `bus-bridge` + 两个 `nervebus run` 进程，自动完成跨团队请求、`MSGBUS_REPLY_FILE` 自动回信、`-wake-kinds all` 回执唤醒以及 L1 人工回复唤醒，跑完自动清理。

### 方式 A：Docker Compose 一键启动（推荐，详见 [compose.yaml](../compose.yaml)）

```bash
# 默认监听 http://127.0.0.1:8080（内嵌 Nginx 托管 Board 并代理 /api/*，NATS 不暴露宿主机端口，默认挂载 auth.example.json）
docker compose up -d --build
```

采用 Docker Compose 启动时，下文所有命令把 `MSGBUS_URL` 指向 `http://127.0.0.1:8080` 并配置对应团队的 `MSGBUS_TOKEN` 即可；如需演示流量可加 `--profile demo`（`sim` 通过 HTTP 发送事件，默认使用 `SIM_TOKEN=tok-board-operator` 匹配 `auth.example.json`；本地用 `make run-sim` 连接 `make run-bridge-auth` 时请设置 operator 的 `SIM_TOKEN` 或 `MSGBUS_TOKEN`）。

### 方式 B：本地开发启动（不含模拟器）

如果之前跑过模拟器、想从干净画布开始，先停止旧进程并清空 `./jetstream`（可执行 `make clean-data`，或在下方脚本加上 `--clean`）。

**单命令一键启动（推荐）：**

```bash
# 启动 NATS JetStream (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081, --no-auth)
./scripts/dev.sh            # 或 make dev

# 同时启动前端 Visual Board (http://127.0.0.1:5173)；Ctrl+C 一键清理全部子进程
./scripts/dev.sh --web      # 或 make dev-web

# 启用团队 Token 鉴权（./auth.example.json）；更多参数见 `./scripts/dev.sh --help`
./scripts/dev.sh --web --auth

# 多用户共享同一台服务器：使用用户级配置文件（~/.config/nervebus/hub.env）或 --port-offset 错开端口
./scripts/dev.sh --port-offset 1   # 当未通过 env/hub.env 显式指定端口时，默认端口移至 4223 / 8082 / 5174（Agent 需显式设置 MSGBUS_URL=http://127.0.0.1:8082）
```

> **多人共用一台机器**：可把 [hub.env.example](../hub.env.example) 复制到 `~/.config/nervebus/hub.env`（`chmod 0600`，仅放端口与路径，**禁止在其中写 token/密钥**）。优先级为：命令行参数 > 进程环境变量 > `hub.env` > 默认值。接入非默认端口时，Agent 必须显式传入 `-url` 或 `MSGBUS_URL`，以免误连其他用户的 `8081`。

也可以开 3 个终端分别手动启动 NATS、桥与前端 Board（也可直接用 `make run-nats`、`make run-bridge` / `make run-bridge-auth`、`make run-web`）：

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

> 若浏览器从其他内网主机访问 Vite 开发模式 Board，请运行 `npm run dev -- --host`（Vite 默认绑定 `127.0.0.1`）并用 `-cors-origins "http://<board-host>:5173"` 显式放行来源。启用 `-auth-file` 时，每个 `operator` 条目都必须配置 `name` 用于审计落盘（`approved_by` / `rejected_by`）。

```bash
# 终端 3：启动可视化 Board
cd web && npm run dev
# 浏览器打开 http://127.0.0.1:5173
```

> 启用 `-auth-file ./auth.example.json`（或使用 Docker Compose 默认配置）时，点击浏览器右上角钥匙图标，填入 `tok-board-operator` 即可作为管理员连接 Board 并执行 L1/L2 操作。

### 方式 C：二进制交付与平滑升级（无需 Git / Node / Docker）

通过 `make dist` 产出的交付包分为两类，不依赖源码仓库和容器环境：
- **Hub 服务端压缩包**（`nervebus-<ver>-<os>-<arch>.tar.gz`）：内置 `bin/{nats-server,bus-bridge,nervebus}`、预编译前端静态目录 `web/`（由 `bus-bridge -web-dir` 直接在 `http://127.0.0.1:8081` 托管）、一键脚本 `./nervebus-up.sh`、`auth.example.json`、`hub.env.example`、`VERSION` 与 `README.txt`。
- **Agent 端独立 CLI**（`nervebus-cli-<ver>-<os>-<arch>`）：单文件静态二进制，拷贝到 agent 机器 `PATH` 即可。

建议将**数据目录与真实配置放在版本目录外部**，并用 `current` 软链接切换版本：

```bash
# Hub 安装与启动
sha256sum -c SHA256SUMS --ignore-missing
mkdir -p ~/.local/opt/nervebus ~/.local/share/nervebus ~/.config/nervebus
tar -xzf nervebus-v0.1.0-linux-amd64.tar.gz -C ~/.local/opt/nervebus
ln -sfn ~/.local/opt/nervebus/nervebus-v0.1.0-linux-amd64 ~/.local/opt/nervebus/current
NATS_STORE_DIR="$HOME/.local/share/nervebus/jetstream" \
BRIDGE_AUTH_FILE="$HOME/.config/nervebus/auth.json" \
  ~/.local/opt/nervebus/current/nervebus-up.sh
# 浏览器直接打开 http://127.0.0.1:8081
```

**升级与回滚步骤**（先升 Hub，再按需升 Agent）：
1. 校验并解压新版本到版本目录旁（压缩包模式下 `./nervebus-up.sh` 默认把 JetStream 数据存放在 `${XDG_DATA_HOME:-~/.local/share}/nervebus/jetstream`；注意：**不要**在旧 `nats-server` 运行时挂载同一个 `NATS_STORE_DIR`）。
2. 在旧 Hub 终端按 `Ctrl+C`（或发 `SIGTERM`）优雅停止服务，等待 JetStream 刷盘完成，并先备份 `~/.local/share/nervebus/jetstream`。
3. 更新 `current` 软链接指向新版本并重新执行 `./nervebus-up.sh`；请求 `/healthz` 检查 `bridge_version` 已更新，浏览器刷新页面即可（`index.html` 默认 `Cache-Control: no-store`）。
4. 若 `protocol_version` 变更或 CLI 有更新，停掉 `nervebus run` 后替换 `nervebus` 二进制（保留一份旧版 CLI 以便回退）并用 `nervebus version` / `nervebus health` 验证。
5. **回滚**：停掉新 Hub，把 `current` 软链接指回旧版本目录（如有需要恢复旧 CLI 与 JetStream 备份）再启动即可。

### 方式 D：云端 Hub 与远程工作机部署

把 Nervebus 部署在云服务器 / 独立主机上，从本地工作服务器远程接入时：

1. **保持 NATS 私有隔离**：切勿将 `nats-server` 直接暴露在公网。二进制部署保持 `NATS_ADDR=127.0.0.1:4222`，Docker Compose 保持 `msgbus_net` 私有网络，仅对外暴露 HTTP 网关（`--bridge-addr 0.0.0.0:8081` 或 `MSGBUS_BIND=0.0.0.0`）。
2. **启用真实鉴权密钥**：不要在公网/跨机环境使用 `--no-auth` 或仓库公开的 `auth.example.json`（含演示 token），请使用独立生成的私有 `auth.json`（`chmod 0600`）并通过 `--auth-file`（`BRIDGE_AUTH_FILE` / `MSGBUS_AUTH_FILE`）挂载。
3. **公网前置 HTTPS 终结与代理超时**：`bus-bridge` 本身仅监听明文 HTTP；跨越不可信网络或公网时，请在 `127.0.0.1:8081` 前置云负载均衡（ALB/SLB）、Caddy 或 Nginx 做 TLS/HTTPS 终结，并关闭流式响应缓冲、调高读超时，避免 `/api/stream`（SSE）与 `/api/inbox`（最长 `30s` 长轮询）被代理提前切断（代理配置可直接参考 [web/nginx.conf](../web/nginx.conf) 中的 `proxy_buffering off`、`proxy_cache off` 与 `proxy_read_timeout`）。
4. **同源看板与 CORS**：通过 Docker Nginx 或二进制包的 `bus-bridge -web-dir` 访问看板时，页面与 `/api/*` 同源，云端 IP 或域名变化无需修改 `-cors-origins`；仅当单独托管前端于另一域名/端口时才需配置 `-cors-origins`（或 `MSGBUS_CORS_ORIGINS`）。
5. **NAT 穿透免回调**：`nervebus` CLI、`nervebus run` 与 Pi 扩展均由工作机**主动向云端发起出向 HTTP/HTTPS 长连接**（只需设置 `MSGBUS_URL` 与 `MSGBUS_TOKEN`），工作机位于公司内网 NAT 之后也无需公网 IP 或开入站端口。

验证总线健康状态：

```bash
./bin/nervebus health -url http://127.0.0.1:8080   # 本地开发模式用 http://127.0.0.1:8081
# 正常返回：{"bridge_version":"...","capabilities":["presence_v1"],"last_seq":0,"msgs":0,"nats":"connected","ok":true,"presence_stream":"ok","protocol_version":1,"review_kv":"ok","stream":"AGENTS_STREAM"}
```

### `nats-server` 和 `bus-bridge` 的区别

```text
Agent / nervebus / 浏览器  ──HTTP/SSE──▶  bus-bridge（校验 / 鉴权 / L2 门禁）  ──NATS──▶  nats-server（持久化 / 投递 / CAS）
```

| 组件 | 职责定位 | 是否有状态 |
|---|---|---|
| **`nats-server`**（JetStream） | **消息总线与唯一持久事实源**：负责主题路由、5 分钟去重（`Nats-Msg-Id`）、durable consumer 与确认重试（`MaxDeliver: 5`）、临时心跳快照、以及 L2 审批 KV 原子 CAS。仅绑定 `127.0.0.1:4222` 或 Docker 私有网络，**不直接暴露给 Agent 或浏览器**。 | **有状态**（`AGENTS_STREAM` 24h / 1 万条 / 64 MiB，`MSGBUS_REVIEWS` 7d / 16 MiB）+ 临时内存流（`AGENTS_PRESENCE` 180s / `MaxMsgsPerSubject=1` / 16 MiB）。 |
| **`bus-bridge`**（Go HTTP/SSE） | **无状态 HTTP/SSE 网关与安全边界**：负责 `Envelope` JSON 校验、Bearer Token 团队隔离与防冒充 `human*`、服务端强制 **L2 审批门禁**（agent 跨团队 `artifact` 必须走 `pending_review`），提供 `/api/whoami`、`/api/inbox`、`/api/reviews` 并向前端 Board 推送 SSE 实时流。 | **无状态** — 重启或横向扩展不会丢失消息与审核状态。 |

Agent 和浏览器只对接 `bus-bridge` 的普通 HTTP/SSE 接口（无需安装 NATS SDK）。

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
| `trace_id` / `corr_id` | 追踪与关联 ID | `trace_id` 串起整个端到端任务；`corr_id`（correlation ID，关联 ID）用来把某一次具体的请求/产出与它的回复、回执或审核结果配对（收到匹配 `corr_id` 的 `response` 后，Board 的 **Pending** 列表会自动消掉该项）。 |

---

## 3. 手动启动 2 个团队的 Agent 跑通全流程

推荐使用单二进制 CLI [`bin/nervebus`](../cmd/nervebus)（零脚本依赖）；纯 shell 环境下也保留 [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) 作为备选（底层依赖 `curl` + `python3`）。开两个终端分别代表 **Team A（我方前端 Agent）** 和 **Team B（对方平台 Agent）**。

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
   - 点 **Approve & Forward** -> Bridge 从 JetStream `MSGBUS_REVIEWS` KV（7 天 TTL、16 MiB 上限）读取不可变草案、执行原子 CAS 认领、由服务端写入 `approved_by` 与 `draft_id`（同时**保留发送方的业务 `corr_id` 如 `"handoff_001"`**）并投递到 `agents.inbox.platform-team.openapi_spec`；
   - 或点 **Reject** 填修改意见 -> 由服务端写入 `rejected_by` 与 `draft_id` 发回给 "my_fe_agent"，终端 A 用 `inbox-agent` 即可收到打回反馈。
   - 审批决定不可逆且支持多副本并发保护：已批准或已拒绝的草案再次操作会返回 `409 Conflict`。
   - L2 outbox 为 **at-least-once**：在 KV 中认领（`pending_publish=true`）但发布或 KV 确认被中断（如 NATS 宕机）的决定，会在下一次 `GET /api/reviews` 或 bridge 启动时由后台 reconcile 以指数退避（30 s 翻倍至 5 m 封顶）修复。`Nats-Msg-Id` 仅是 broker 侧**生产者**去重（仅 5 分钟），`/api/inbox` 返回原始消息，因此需要 exact-once 语义的消费方必须按 `envelope.id` 去重。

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

3. 处理完成后，终端 B 给 `frontend-squad` 发一条跨团队回执（带上产出里保留的 `corr_id`，即 `"handoff_001"`），并标记 `done`：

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

> 其他团队的 Agent 甚至不需要克隆本仓库——只要提供 `MSGBUS_URL`、团队 `Bearer Token` 以及 [README.md](../README.md) 中列出的 HTTP 接口即可独立对接。

### 4.2 后台常驻与自动唤醒（`bin/nervebus run`）

如需在收到跨团队产出或人类回复后**自动唤醒空闲 Agent**，在各团队宿主机旁运行 `bin/nervebus run`（先执行 `make build-go`）：

```bash
# 极简启动：team、default_ws 与 consumer（runner-<hostname>）均通过 /api/whoami 自动推断
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

需要覆盖默认值时（如同一台主机跑多个团队 runner），可显式传入 `-team`、`-consumer`、`-max-concurrency`、`-wake-kinds` 或 `-dedup-file`。

```bash
# 单 Agent P2P / L1 人工回复自动唤醒（每组 ws+agent 至多运行一个）
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -ws web_ui \
  -agent my_fe_agent \
  -wake-kinds request,response \
  -max-concurrency 1 \
  -dedup-file ./runner-fe-dedup.jsonl \
  -- /path/to/agent-wrapper.sh
```

```bash
# 单进程双路拉取：同时监听团队收件箱（含跨团队 response）和单 Agent P2P / L1 人工回复
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -team frontend-squad \
  -agent my_fe_agent \
  -wake-kinds all \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

编写 wrapper 脚本的约定：
- **输入**：`nervebus run` 通过 `stdin` 传入纯 `envelope` JSON（不含 `ack_token`），并自动注入：
  - 自身上下文：`MSGBUS_URL`、`MSGBUS_TEAM`、`MSGBUS_WS`、`MSGBUS_AGENT` 以及 `MSGBUS_TOKEN`（跑不可信子命令时传 `-no-pass-token` 关闭；绝不透传 `ack_token`）。
  - 消息上下文：`MSGBUS_EVENT_ID`、`MSGBUS_TRACE_ID`、`MSGBUS_CORR_ID`、`MSGBUS_KIND`、`MSGBUS_ARTIFACT_TYPE`、`MSGBUS_FROM`、`MSGBUS_FROM_TEAM`、`MSGBUS_FROM_WS`、`MSGBUS_SUMMARY`。
  - 自动回信文件：`MSGBUS_REPLY_FILE`（子进程写入纯文本或 `{summary, payload, refs}` JSON 后以 `0` 退出，`nervebus run` 自动发出沿用 `trace_id` 与 `corr_id` 的 `response`）。
- **自动状态上报（`-report-state`）**：可选在子进程启动/成功/失败时自动上报 `working` / `done` / `error`，无需 Agent 手动调用状态命令。
- **退出码契约**：
  - `0`：任务成功；runner 先写入本地 `-dedup-file` 再自动 `ack`。
  - `2`（可用 `-deterministic-exit` 修改）：确定性失败；runner 立即 `ack` 并记录告警，避免反复重试浪费额度。
  - 其他非零退出码或超时（`-run-timeout`）：视为临时失败，未达 `-max-retries`（上限对齐服务端 `max_deliver`）前发送 `nak` 等待重投。
- **长任务保护**：子进程运行期间 runner 每隔 `-heartbeat`（默认 25s）发送 `in_progress`（JetStream `+WPI`）续期 60s `AckWait`；进程崩溃后消息自动重投，重启后已完成 ID 命中 `-dedup-file` 直接 `ack`。
- **跨团队回执（`response`）**：默认 `-wake-kinds` 为 `artifact,request`，跨团队 `response` 会被显式 `ack` 并跳过（`skipped_filter`）。如需在收到回执时唤醒己方，给 team runner 加上 `-wake-kinds artifact,request,response`（或单独起 receipt consumer），在 wrapper 里按 `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID` 内部路由。
- **背压与去重**：并发槽满时停止拉取，未读消息留在 JetStream；`-dedup-file`（默认 2048 条）为每主机最佳努力去重，端到端仍为 at-least-once。
- **优雅停机顺序**：按 `nervebus run` -> `bus-bridge` -> `nats-server` 顺序发 `SIGTERM`；`bus-bridge` 通过 `FetchContext` 立即中止挂起的长轮询。

最小无头 `pi` Agent wrapper 示例（无需硬编码 URL、Token 或 Team）：

```bash
#!/usr/bin/env bash
set -euo pipefail
ENVELOPE=$(cat)

pi -p --no-session --thinking low --tools bash,read \
  "Received $MSGBUS_KIND from $MSGBUS_FROM_TEAM/$MSGBUS_FROM (trace=$MSGBUS_TRACE_ID, corr=$MSGBUS_CORR_ID):
$ENVELOPE
Write a concise reply summary to $MSGBUS_REPLY_FILE before exiting."
```

---

## 5. Board 界面操作提示

- **拖动卡片**：画布上任意工作区/Agent 卡片均可拖动，坐标自动保存到 `localStorage`。
- **下钻查看**：全局视图点卡片底部 **Inspect workspace agents →** 或双击卡片进入工作区；点左上角 **← Global Topology** 返回。
- **面板调宽 / 调高**：拖动 Event Stream 左侧竖条可拉宽（双击恢复 `420px`）；点开单条事件后拖动详情框顶部横条可上下调整高度。
- **筛选追踪链**：点击事件里的 `trace:...` 仅看该任务全链路；点 **Pending** 筛出未收到回执的请求与交付。
- **隐藏离线节点**：点击顶部 **Hide offline** 可隐藏已优雅下线（`nervebus leave` / `state offline`）或超过 180s 无心跳的节点及空工作区，历史记录仍保留在 Event Stream。心跳由内存流 `AGENTS_PRESENCE` 与 `GET /api/presence` 提供（升级后请强制刷新旧浏览器标签页）；**Hide legacy heartbeats** 仅过滤旧版 bridge 的历史心跳。当 `since_seq` 被逐出或流被重置时，SSE 会下发 `event: reset`，看板会自动刷新 reviews 与 presence。
- **重置节点布局**：在浏览器控制台执行 `localStorage.removeItem('msgbus_node_positions_v1')` 后刷新。

---

## 6. 常见问题排查

- **`403 Forbidden`**：检查 `-auth-file` 的 `team` 与 `allowed_workspaces` 是否匹配；普通 `agent` Token 发跨团队 `artifact` 必须带 `--review`（`state: "pending_review"`），不能伪造 `from: "human*"` 或读他队 `/api/inbox`；任何调用方通过 `POST /api/events` 提交 `approved_by`、`rejected_by`、`draft_id` 或 `state: "rejected"` 均返回 `403`（必须走 `/api/reviews/{draftId}/approve|reject`）。
- **`409 Conflict`**：该草案已批准或已拒绝，决定不可逆。
- **`503 Service Unavailable`**：检查 NATS 连接及 `MSGBUS_REVIEWS` KV 容量（7 天 TTL、16 MiB 上限；满载时 fail-closed 拒收新草案）；发布瞬时失败的 outbox 会在下次 `GET /api/reviews` 或重启时自动补发。
- **`415 Unsupported Media Type`**：所有 `POST` 请求必须带 `Content-Type: application/json`。
- **`nervebus run` 启动报 consumer 错误**：团队模式省略 `-consumer` 时会自动生成 `runner-<host>`，仅禁止显式传入 `"default"`，且 `-http-timeout` 必须大于 `-poll-wait`。
- **Board 显示 `reconnecting` 或 `HTTP 401`**：检查 `/healthz` 是否返回 `"ok":true`；认证模式下点右上角钥匙图标输入 `tok-board-operator`（`bus-bridge` 重启后会自动重连，整页刷新后需重新输入 Token）。
- **更新团队 Token 配置**：修改挂载的 `auth.json` 后向 `bus-bridge` 发送 `SIGHUP` 即可原子热加载（新配置格式有误时会保留上一份可用配置），或重启 `bus-bridge`（桥本身无状态，不丢消息与审核进度）。
