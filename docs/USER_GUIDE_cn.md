# Nervebus 用户使用指南（真实 Agent 接入与联调）

[English](USER_GUIDE.md) | 中文

本文档说明如何**脱离模拟器**，直接启动总线与可视化 Board，并接入多个团队的独立 Agent（走内网 HTTP，无需 MCP）完成完整的跨团队产出交付、人类解阻（L1）与出站把关（L2）。

---

## 1. 启动基础设施

> **3 分钟速通（零 LLM 依赖）**：只想先亲手感受一次完整的 `A -> B -> A` 自动往返和 L1 direct 回复（hub 流、Token 鉴权），直接运行：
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
# 启动 NATS JetStream (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081)，默认 Token 鉴权（./auth.example.json）
./scripts/dev.sh            # 或 make dev

# 同时启动前端 Visual Board (http://127.0.0.1:5173)；Ctrl+C 一键清理全部子进程
./scripts/dev.sh --web      # 或 make dev-web

# 使用自定义 Token 文件；更多参数见 `./scripts/dev.sh --help`
./scripts/dev.sh --web --auth-file ./auth.json

# 仅 Board/生产者的无 Token 模式（仅本机回环，非生产）：hub 客户端会被 403 拒绝
./scripts/dev.sh --web --no-auth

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
# 模式 A：Token 鉴权（团队隔离、L2 服务端门禁与 agent hub，参考 auth.example.json）
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222 -auth-file ./auth.example.json

# 模式 B：--no-auth，仅限本机回环，非生产。所有调用方均视为 operator，Board 与生产者可用，
# 但所有 /hub/* 路由返回 403，/api/whoami 不再声明 hub_v2：
# Pi、DSH 与 `nervebus run` 没有 Token 就收不到消息。
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222
```

> 若浏览器从其他内网主机访问 Vite 开发模式 Board，请运行 `npm run dev -- --host`（Vite 默认绑定 `127.0.0.1`）并用 `-cors-origins "http://<board-host>:5173"` 显式放行来源。
>
> **`-auth-file` 规则**：每个 `operator` 条目必须配置非空 `name`（用于 `approved_by` / `rejected_by` 审计落盘）。每个 `agent` 条目必须配置非空且不是保留 human 名（`human`、`human_*`、`human-*`）的 `name`（agent 发布时 `from` 必须等于 token 的 `name`，不一致返回 `403`），以及非空 `allowed_workspaces`（`["*"]` 表示不限制；`[]` 在加载时报错，空集合拒绝一切流访问）。该 workspace 列表同时约束该 agent 的 `/api/stream`、`/api/presence`、`/api/reviews` 与 `/api/history`。hub agent 的 team、workspace 与名称取自 token，因此每个要收消息的 agent 需要各自的 token。
>
> **只读观察者**：`"role": "observer"` 的 token 可以跨团队观察，但不能改动任何东西。它必须配置 `name`，以及非空的 `allowed_teams` 与 `allowed_workspaces`（`"*"` 表示全部团队或工作区），且不能设置 `team`。它只能访问 `GET /api/whoami`、`/api/stream`、`/api/history`、`/api/presence`、`/api/reviews`，都按其允许的团队与工作区过滤，另可读 `/metrics`，它是全局聚合指标，不做过滤；其余路由（包括 `POST /api/events`、审核决定以及全部 `/hub/*`）一律返回 `403`，也不会获得在线租约。重载后 token 被移除或范围变更时，它已打开的流会立即断开。添加方式：`nervebus auth add -file auth.json -role observer -name watch -allowed-teams team-a,team-b -ws "*"`。
>
> **限制 agent 的发送目标（`allowed_target_teams`）**：对低信任设备或 CI 探针，可在其 `agent` 条目里设置 `"allowed_target_teams": ["team-b"]`（也可用 `nervebus auth add ... -allowed-target-teams team-b`、`nervebus admin entries add ... -allowed-target-teams team-b`，`admin enroll create` 同样支持）。该 token 之后只能向自己的团队和列出的团队发送：bridge 对每个事件（`request`、`response`、`event`、`artifact`，任意 delivery）检查 `to_team` 和 `reply_to.team`，精确且区分大小写，其余团队返回 `403`（报错只回显你发送的团队名，不会泄漏名单）。自己的团队始终放行，所以 join、heartbeat、leave 等 presence 事件不受影响。它只限制发送，不改变读取范围。不设置该字段即不限制；空列表和 `*` 会被拒绝，因此限制不会悄悄变成“无限制”。只有 `agent` 条目可以设置。`GET /api/whoami` 会向 token 持有者返回它自己的名单。批准已被接受的草稿时不会重新检查该名单，所以收窄某个 token 不会撤回已在待审的草稿。**签发第一个受限 token 之前请先升级所有 bridge 副本，之后不要降级：**不认识该字段的旧版 bridge 或 `nervebus auth` CLI 会忽略它，CLI 重写文件时还会把它丢掉，使 token 变成不受限（可在 `GET /api/whoami` 里确认 `target_teams_v1`）。
>
> **无需 SSH 的远程准入（`-auth-source=kv`）**：以 `-auth-source=kv` 启动 bridge，并让 `-auth-file` 至少含一个 `"role": "admin"` 条目（不得设置 `team`、`allowed_teams`、`allowed_workspaces`）。该文件只在 `MSGBUS_AUTH` KV 桶为空时播种一次，此后 KV 是唯一来源，文件被忽略（bridge 会打日志）。admin token 只能访问 `/api/admin/*`、`/api/whoami` 和 `/healthz`，所有数据路由一律 `403`，其他角色访问 `/api/admin/*` 也是 `403`。`/api/whoami` 与 `/healthz` 会返回 `auth_source`（`file`、`kv` 或 `none`）。在任何能走 HTTPS 访问 bridge 的机器上：`nervebus admin enroll create -url https://bus.example -token-file admin.tok -role agent -name N -team T -ws W -out-code code.txt` 会把一次性邀请码（默认 5 分钟，bridge 用 `-enroll-ttl` 配置，最长 24h，同时最多 100 个）写入新建的 0600 文件；被邀请的机器执行 `nervebus enroll -url https://bus.example -code-file code.txt -out agent.env`，得到属于自己的 token（0600 env 文件）。邀请码不接受命令行参数传入（会被 `ps` 和 shell 历史泄露）；角色、团队、名称和范围由邀请固定，兑换者无法更改，已用、过期或被撤销的码一律返回 `401`。`nervebus admin entries list|add|rm` 和 `admin enroll list|rm` 管理其余操作，被移除主体已打开的流会立即断开。兑换按来源地址限流（`429`）；经反向代理时所有调用者共享代理地址，请在代理处同时限流。`SIGHUP` 会强制整读一次 KV 且不会终止进程；`-auth-reload-interval` 只用于 file 模式（KV 由 watcher 加 120 秒全量读跟随）。为已存在的身份、或已有未过期邀请码授予的身份再发码，返回 `409`；兑换时身份已被占用同样返回 `409`。KV 不可用时，数据面继续使用最后一份有效主体，`/api/admin/*` 与 `/api/enroll` 返回 `503`。NATS ACL 必须只允许 bridge 写 `$KV.MSGBUS_AUTH.>`，因为该主题能创建 admin。若所有 admin token 都丢失：停掉 bridge，执行 `nats kv del MSGBUS_AUTH auth.entries`，再用含新 admin 的 `-auth-file` 启动一个 bridge。
>
> **从 file 切换到 kv（`-auth-source=kv`）的完整步骤**
>
> 1. 在种子文件里创建第一个 admin（不要带 `-team`、`-ws`、`-allowed-teams`，名称不能是 `human`、`human_*` 或 `human-*`，不区分大小写）。token 写入 0600 的 env 文件，不会打印到终端：
>    `nervebus auth add -file auth.json -role admin -name ops_admin -out admin.env`
>    种子文件里原有的 agent 和 operator 保持不变，admin 条目追加在旁边。
> 2. 以 kv 来源重启 bridge。用开发脚本：`./scripts/dev.sh -w --auth-file auth.json -- -auth-source=kv`（`-w` 同时启动 Vite Board）。加 `--clean` 会先删除 JetStream 存储并从零播种；不加则保留现有存储，首次启动把空的 `MSGBUS_AUTH` 桶播种。直接启动：`./bin/bus-bridge -hub-ledger ./hub.log -auth-file auth.json -auth-source=kv`（若使用 `-auth-dir`，首次启动一并传入，其中的文件也会被播种）。
> 3. 播种只发生一次。此后 KV 是唯一真源，`-auth-file` 被忽略（日志会写 `ignoring ...`）；请用 `nervebus admin` 或 Board 管理主体，不要再改文件。种子里没有 admin 时首次启动会失败。
> 4. 验证且不打印 token：`nervebus health` 显示 `auth_source: kv`；`set -a; . ./admin.env; set +a; nervebus admin entries list` 列出已播种的主体（只有 id 和范围）。
> 5. 远程准入新 agent：`nervebus admin enroll create -role agent -name N -team T -ws W -out-code code.txt`，admin 侧命令沿用第 4 步已 source 的 `admin.env`，或显式传 `-url` 与 `-token-file`；然后在新机器上执行 `nervebus enroll -url https://bus.example -code-file code.txt -out agent.env`（见上文）。也可以打开 Board（Vite `http://127.0.0.1:5173`，或 bridge 本身 `http://127.0.0.1:8081`，同源），粘贴 admin token 进入管理控制台；`Sign out` 立即从内存清除 token 和已展示的邀请码；换回 operator token 则回到拓扑看板。
> 6. 丢失全部 admin token：停掉 bridge，删除该键（`nats kv del MSGBUS_AUTH auth.entries`，或用开发脚本加 `--clean` 启动），再用含新 admin 的种子文件重新启动。
>
> **Board 管理控制台**：在 Board 的 token 框填入 `admin` token 后，Board 会先查询 `/api/whoami`；admin token 进入管理控制台而不是拓扑视图，并且不会请求 `/api/stream`、`/api/presence`、`/api/reviews`、`/api/history`（这些都会返回 `403`）。其他角色看不到控制台，也不会调用 `/api/admin/*`。当 bridge 报告的 `auth_source` 不是 `kv` 时，控制台只显示需要 `-auth-source=kv` 的提示，不发任何请求。`kv` 模式下可列出、新建、删除条目，也可列出、签发、撤销邀请码（邀请码表单不提供 `admin` 角色）。agent 表单带可选的 `allowed target teams` 输入（逗号分隔，留空即无限制；`*`、非法名称和重复项在发送前被拒绝，仅 `agent` 角色显示该输入），新 token 或邀请码的卡片会同时显示该发送限制。新 token 或邀请码只在一张卡片里显示一次，带复制与关闭按钮，仅存在内存中，关闭、登出或更换 token 即清除，绝不写入浏览器存储或 URL。`409`（例如删除最后一个 admin）、`503`（KV 不可用）和 `401`（token 已被撤销：请登出并换用有效 token）会以提示显示。
>
> **零重启准入新 agent**：除 `-auth-file` 外，`-auth-dir <目录>` 会按字典序合并该目录下所有 `*.json`（忽略点文件、其他扩展名和子目录，符号链接指向普通文件时会被跟随），并与 `-auth-file` 作为同一批整体生效、要么全成功要么全拒绝。任一文件损坏、合并结果为空、token 重复，或两个 agent 条目占用同一个 `(team, workspace, name)`（`"*"` 工作区视为占用全部工作区）都会拒绝整批，bridge 继续使用上一份可用配置。bridge 按 `-auth-reload-interval`（默认 `10s`，`0` 表示只响应 `SIGHUP`）轮询，内容变化才重载；token 未变的流不会被打断，被移除或权限变更的 token 其流立即断开。每次重载输出一行审计日志（`auth reloaded ... added=[agent:team/name] removed=[...] changed=[...] kicked=N`），日志中不会出现任何 token。未配置 `-auth-file`/`-auth-dir`（或使用 `-no-auth`）时，`-addr` 必须是环回地址（`127.0.0.1`、`::1`、`localhost`），否则 bridge 拒绝启动。Docker 下请挂载目录而不是单个文件，这样编辑才会在容器内生效。
>
> **`nervebus auth`** 只编辑桥宿主机或挂载卷上的本地 auth 文件，不是远程管理工具（`-auth-dir` 里只有一条的文件要移除时，直接删除该文件；没有 shell 权限的远程管理请用 `nervebus admin`，bridge 需以 `-auth-source=kv` 启动，见下）。它离线编辑 auth 文件，校验规则与 bridge 完全一致：`nervebus auth add -file auth.json -team T -ws W[,W2] -name N [-role agent|operator] [-allowed-teams a,b] [-out agent.env] [-url URL] [-dir auth.d]` 生成 `nb_` 前缀 token（32 字节随机数）并追加条目。token 只在 stdout 打印一次；指定 `-out` 时改为写入新建的 `0600` env 文件（`MSGBUS_URL`、`MSGBUS_TOKEN`、`MSGBUS_TEAM`、`MSGBUS_WS`、`MSGBUS_AGENT`，已存在的文件不会被覆盖），stdout 不再显示 token。`-dir` 会把新条目与该目录下其他文件一起校验。`nervebus auth rm -file F -team T -name N [-ws W] [-role R]` 只删除唯一匹配的条目（零匹配或多匹配都会报错，最后一条不会被删除，命令行也不接受明文 token）。`nervebus auth list -file F | -dir D` 只输出身份，不含 token。每次写入都经过同目录 `0600` 临时文件、完整校验、`fsync`、把旧文件备份到 `<file>.prev`、再原子重命名，并持有独占的 `<file>.lock`。`nervebus auth undo -file F` 校验 `<file>.prev` 后与当前文件互换。使用 `scripts/dev.sh` 时，`./scripts/dev.sh --auth-file auth.json add-agent <team> <ws> <name> [out-env]` 对运行中的栈做同样的事，`./scripts/dev.sh reload` 发送 `SIGHUP`；脚本拒绝修改共享的 `auth.example.json`。
>
> **bridge 参数与指标**：`-max-sse-per-principal` 限制每个 token 的并发 `/api/stream` 连接数（默认 `16`，`0` 不限制；超出的连接返回 `429`），hub 参数 `-hub-team-max`（每团队 agent 数，默认 `50`）、`-hub-broadcast-rate`（每团队每秒广播数，默认 `10`）、`-hub-ackwait`（默认 `5s`）、`-hub-gonetimeout`（默认 `30s`）、`-hub-ledger <path>`（**必填**：持久化队列所有权，存放在 NATS 存储目录旁，相邻 `.ckpt` checkpoint 由此路径自动推导，`--clean` 或清空存储时一并删除）等参数用于调整 agent hub，`-web-dir` 用于托管预编译 Board（`web/dist`）。修改 `web/src` 后需执行 `cd web && npm run build` 并重启 `bus-bridge`（旧哈希资源会被浏览器缓存，需强制刷新）。`GET /metrics`（Prometheus 文本；认证模式需 operator 或 observer token，`--no-auth` 仅限本机；是全局聚合指标，无团队标签，不按团队或工作区过滤）暴露流级指标（`nervebus_stream_*`）、hub durable consumer 积压（`nervebus_consumer_pending`、`nervebus_consumer_ack_pending`、`nervebus_consumer_redelivered`、`nervebus_consumer_metrics_up`）、SSE/ordered consumer 数量，以及 HTTP RED 指标（`nervebus_http_requests_total{route,code}`、`nervebus_http_request_duration_seconds`）。 日志写到 stderr，每条一行：`-log-format text|json`（默认 `text`）与 `-log-level debug|info|warn|error`（默认 `info`），值非法时 bridge 在监听前以非零码退出。每条记录含 `time`（UTC）、`level`、`msg`（`<domain>.<event>`）与 `service="bus-bridge"`；启动时输出带 `addr=` 的 `bridge.listening`。任何级别都不会记录 token、入驻码及其哈希、消息 summary 与 payload、NATS 凭据。逐请求的 `401`/`403` 只计入 `/metrics`；auth 重载、admin 审计、入驻码兑换与会话踢出（`kicked_hub`、`kicked_sse`）会记日志。新增指标：`nervebus_auth_reload_total{source,trigger,result}`（`result=success` 仅在实际应用了变更时计数，启动与无变化的重载不计）、`nervebus_auth_entries`、`nervebus_delivery_index_entries`、`nervebus_delivery_index_evictions_total{reason=capacity|ttl}`。

```bash
# 终端 3：启动可视化 Board
cd web && npm run dev
# 浏览器打开 http://127.0.0.1:5173
```

> 启用 `-auth-file ./auth.example.json`（或使用 Docker Compose 默认配置）时，点击浏览器右上角钥匙图标，填入 `tok-board-operator` 即可作为管理员连接 Board 并执行 L1/L2 操作。

### 方式 C：二进制交付与平滑升级（无需 Git / Node / Docker）

通过 `make dist` 产出的交付包分为两类，不依赖源码仓库和容器环境：
- **Hub 服务端压缩包**（`nervebus-<ver>-<os>-<arch>.tar.gz`）：内置纯静态 `bin/{nats-server,bus-bridge,nervebus,sim}`、预编译前端静态目录 `web/`（由 `bus-bridge -web-dir` 直接在 `http://127.0.0.1:8081` 托管）、一键脚本 `./nervebus-up.sh`、`auth.example.json`、`hub.env.example`、`VERSION`、`README.txt`、`AGENT_INSTALL.md`（覆盖有 root 与无 root 的 Linux/RHEL 8 AI Agent 代装手册）、`docs/PROTOCOL.md`（对外唯一规范 HTTP 线协议契约）、离线 `skills/nervebus/`（`SKILL.md` + `references/*.md`），以及 `integrations/pi/nervebus.ts` 与 `integrations/dsh/` 插件。
- **Agent 端独立 CLI**（`nervebus-cli-<ver>-<os>-<arch>`）：单文件静态二进制，拷贝到 agent 机器 `PATH` 即可。

建议将**数据目录与真实配置放在版本目录外部**，并用 `current` 软链接切换版本：

```bash
# Hub 安装与启动
sha256sum -c SHA256SUMS --ignore-missing
mkdir -p ~/.local/opt/nervebus ~/.local/share/nervebus ~/.config/nervebus
tar -xzf nervebus-v0.2.0-linux-amd64.tar.gz -C ~/.local/opt/nervebus
ln -sfn ~/.local/opt/nervebus/nervebus-v0.2.0-linux-amd64 ~/.local/opt/nervebus/current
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
3. **公网前置 HTTPS 终结与代理超时**：`bus-bridge` 本身仅监听明文 HTTP；跨越不可信网络或公网时，请在 `127.0.0.1:8081` 前置云负载均衡（ALB/SLB）、Caddy 或 Nginx 做 TLS/HTTPS 终结，并关闭流式响应缓冲、调高读超时，避免 `/api/stream`（SSE）与 `/hub/agent` 投递流被代理提前切断（代理配置可直接参考 [web/nginx.conf](../web/nginx.conf) 中的 `proxy_buffering off`、`proxy_cache off` 与 `proxy_read_timeout`）。
4. **同源看板与 CORS**：通过 Docker Nginx 或二进制包的 `bus-bridge -web-dir` 访问看板时，页面与 `/api/*` 同源，云端 IP 或域名变化无需修改 `-cors-origins`；仅当单独托管前端于另一域名/端口时才需配置 `-cors-origins`（或 `MSGBUS_CORS_ORIGINS`）。
5. **NAT 穿透免回调**：`nervebus` CLI、`nervebus run` 与 Pi 扩展均由工作机**主动向云端发起出向 HTTP/HTTPS 长连接**（只需设置 `MSGBUS_URL` 与 `MSGBUS_TOKEN`），工作机位于公司内网 NAT 之后也无需公网 IP 或开入站端口。

验证总线健康状态：

```bash
./bin/nervebus health -url http://127.0.0.1:8080   # 本地开发模式用 http://127.0.0.1:8081
# 正常返回：{"bridge_version":"...","capabilities":["presence_v1"],"last_seq":0,"msgs":0,"nats":"connected","ok":true,"protocol_version":1,"review_kv":"ok","stream":"AGENTS_STREAM"}
```

### `nats-server` 和 `bus-bridge` 的区别

```text
Agent / nervebus / 浏览器  ──HTTP/SSE──▶  bus-bridge（校验 / 鉴权 / L2 门禁）  ──NATS──▶  nats-server（持久化 / 投递 / CAS）
```

| 组件 | 职责定位 | 是否有状态 |
|---|---|---|
| **`nats-server`**（JetStream） | **消息总线与唯一持久事实源**：负责主题路由、5 分钟去重（`Nats-Msg-Id`）、一个 durable hub consumer、以及 L2 审批 KV 原子 CAS。仅绑定 `127.0.0.1:4222` 或 Docker 私有网络，**不直接暴露给 Agent 或浏览器**。 | **有状态**（`AGENTS_STREAM` 24h / 100 万条 / 1 GiB，`MSGBUS_REVIEWS` 7d / 16 MiB）。 |
| **`bus-bridge`**（Go HTTP/SSE） | **无状态 HTTP/SSE 网关与安全边界**：负责 `Envelope` JSON 校验、Bearer Token 团队隔离与防冒充保留 human 名、服务端强制 **L2 审批门禁**（agent 跨团队 `artifact` 必须走 `pending_review`），运行 agent hub（`/hub/*`），提供 `/api/whoami`、`/api/history`、`/api/reviews` 并向前端 Board 推送 SSE 实时流。 | 消息与审核状态在 JetStream 中；`-hub-ledger`（必填）及相邻 `.ckpt` checkpoint 是本地文件——存放在 NATS 存储目录旁，每个 NATS 存储只运行一个 bridge。重启不会丢失消息与审核状态。 |

Agent 和浏览器只对接 `bus-bridge` 的普通 HTTP/SSE 接口（无需安装 NATS SDK）。

---

## 2. 核心字段速查

| 字段 | 含义 | 说明 |
|---|---|---|
| `schema_version` | 信封 schema | 可选；省略即当前版本 `2`。显式的 `1` 或负数会被 `400` 拒绝，不提供 v1 兼容，升级后需同时重启 bridge 与所有客户端。 |
| `team` | 发送方团队 | 权限与跨团队归属边界（如 `frontend-squad`、`platform-team`） |
| `ws` | 工作区 | 仓库或业务域（如 `web_ui`、`core_api`），同一 `team` 下可有多个 `ws` |
| `from` | Agent 名称 | 任意合法标识（字母/数字/`_`/`-`），**无需预先注册**，发第一条消息即自动出现在画布上 |
| `delivery` | 投递方式（所有非事件消息必填，含评审草稿） | `queue`：由 `to_team` 中的一个 agent 处理（`agents.inbox.<to_team>.<topic>`，**无需知道对方内部 Agent 名字**）；`broadcast`：`to_team` 的每个 agent 各收一份（`agents.bcast.<to_team>.<topic>`）；`direct`：恰好一个 agent，由 `to_team` + `to_ws` + `to` 标识（`agents.direct.<to_team>.<to_ws>.<to>.<topic>`）。团队内消息用自己的 team 作为 `to_team`；不存在 workspace 广播。 |
| `to_team` / `to_ws` / `to` | 目标 | `to_team` 始终必填；`to_ws` 与 `to` 仅用于 `delivery: "direct"`。 |
| `reply_to` | 最终回复去向 | `{team, ws?, agent?, corr_id?, mode}`；`mode` 必填：`queue`（仅 team）或 `direct`（team + ws + agent）。没有 `reply_to` 时，`direct` 或 `broadcast` 请求直接回给发送方（广播不会原样回播；缺少发送方 ws 或 agent 时退回团队队列），`queue` 请求回给发送方的团队队列。 |
| `artifact_type` | 产出类型 | 如 `openapi_spec`、`markdown_report`、`git_diff`，决定 Inbox 子主题 |
| `refs` | 外部产物引用 | 超过 64 KiB 的文件/报告/代码 diff 放这里（`uri` + `title` + `sha256`） |
| `trace_id` / `corr_id` | 追踪与关联 ID | `trace_id` 串起整个端到端任务；`corr_id`（correlation ID，关联 ID）用来把某一次具体的请求/产出与它的回复、回执或审核结果配对（收到匹配 `corr_id` 的 `response` 后，Board 的 **Pending** 列表会自动消掉该项）。 |

---

## 3. 手动启动 2 个团队的 Agent 跑通全流程

推荐使用单二进制 CLI [`bin/nervebus`](../cmd/nervebus)（零脚本依赖）；纯 shell 环境下也保留 [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) 作为仅发送侧的备选（支持 `health`、`state`、`send-artifact`、`send-msg`、`reply-agent`、`reply-team`；依赖 `curl` + `python3`），它不能收消息，收消息请用 `nervebus wait` 或 hub 客户端。开两个终端分别代表 **Team A（我方前端 Agent）** 和 **Team B（对方平台 Agent）**。

### 准备工作：设置两个终端的 Agent 身份

**终端 A（我方 Agent：`frontend-squad` / `web_ui` / `pi_fe`）**：

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # 本地开发模式用 http://127.0.0.1:8081
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_fe"
export MSGBUS_TOKEN="tok-frontend-agent"
```

**终端 B（对方团队 Agent：`platform-team` / `core_api` / `pi_api`）**：

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # 本地开发模式用 http://127.0.0.1:8081
export MSGBUS_TEAM="platform-team"
export MSGBUS_WS="core_api"
export MSGBUS_AGENT="pi_api"
export MSGBUS_TOKEN="tok-platform-agent"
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
- 点卡片里的 **Inspect workspace agents →** 进入 `web_ui`，能看到 `pi_fe` 亮起琥珀色 `BLOCKED` 边框。

2. 在浏览器右侧 **Event Stream** 中点击那条 `blocked` 事件，在底部 **L1 Reply / Unblock** 输入框输入 `改成 200，按这个标准发给平台团队`，点击 **Reply**。

3. 在 **终端 A** 收取人类回复（L1 回复是发给 `frontend-squad`/`web_ui`/`pi_fe` 的 `delivery: "direct"`）。`pi_fe` 的 Pi、DSH 或 `nervebus run` 会话会在 hub 流上直接收到；shell agent 可以阻塞等待：

```bash
./bin/nervebus wait -ws web_ui -agent pi_fe -timeout 60s
```

收到 `from: "human"` 的回复后（输出会带上命中消息的流 `seq`），终端 A 上报恢复工作：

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

2. 验证**草案不会泄露给对方**：草案保存在发送方的 workspace 内，`platform-team` 的任何 agent 都收不到，Board 里只在 **L2 Review Gate** 标签页可见。

> **团队名区分大小写。** 队列主题是 `agents.inbox.<team>.>`，`Frontend` 与 `frontend` 是两个不同的团队。**约定：`auth.json`、`to_team` 与 `-team` 一律使用小写团队名。**

3. 回到浏览器 Board，切到右侧 **L2 Review Gate** 标签页：
   - 点 **Approve & Forward** -> Bridge 从 JetStream `MSGBUS_REVIEWS` KV（7 天 TTL、16 MiB 上限）读取不可变草案、执行原子 CAS 认领、由服务端写入 `approved_by` 与 `draft_id`（同时**保留发送方的业务 `corr_id` 如 `"handoff_001"`**）并投递到 `agents.inbox.platform-team.openapi_spec`；
   - 或点 **Reject** 填修改意见 -> 由服务端写入 `rejected_by` 与 `draft_id` 以 `delivery: "direct"` 发回给 "pi_fe"，终端 A 的 hub 客户端（或 `nervebus wait -ws web_ui -agent pi_fe`）即可收到打回反馈。
   - 或点 **Withdraw**（过期草案也可撤回）-> Bridge 将草案置为 `status: "withdrawn"` 并写入 `withdrawn_by` 与 `withdrawn_at`，不发布任何消息，也不向发送方发拒绝。对应的 CLI 是 `nervebus review withdraw <draftId>`。
   - 按钮随当前登录 Token 变化：范围内的 operator 可见 Approve、Reject、Withdraw；草案所属 team 与 workspace 内的 agent 只见 Withdraw；observer 或超出草案范围的 Token 看不到按钮。过期草案不能批准，请拒绝或撤回来清理。
   - 审批决定不可逆且支持多副本并发保护：已批准或已拒绝的草案再次操作会返回 `409 Conflict`。
   - L2 outbox 为 **at-least-once**：在 KV 中认领（`pending_publish=true`）但发布或 KV 确认被中断（如 NATS 宕机）的决定，会在下一次 `GET /api/reviews` 或 bridge 启动时由后台 reconcile 以指数退避（30 s 翻倍至 5 m 封顶）修复。`Nats-Msg-Id` 仅是 broker 侧**生产者**去重（仅 5 分钟），hub 按 at-least-once 投递，因此需要 exact-once 语义的消费方必须按 `envelope.id` 去重。

---

### 场景 3：hub 投递、自动 ACK 并回传回执

1. 在 **终端 B（对方团队）** 启动 `platform-team` 的 hub 客户端（必须带 Token，身份取自 Token）：

```bash
MSGBUS_TOKEN=tok-platform-agent ./bin/nervebus run -report-state -- /path/to/agent-wrapper.sh
```

runner 加入 hub、保持 `/hub/agent` 流，并为每条已批准的消息运行 wrapper。agent 尚未 ack 的队列消息（包括它离线期间到达的）会在它加入时重新投递（在 JetStream 保留期内）。每个帧带有 `num_delivered` 与完整的 `envelope`（含 `summary`、`refs`、`id`、`corr_id`）。

2. 客户端处理完消息后自动 ACK（批量 `POST /hub/ack`）；未 ACK 的消息会在 `-hub-ackwait`（`5s`）后重投给同一个 agent。上报进度：

```bash
./scripts/msgbus-cli.sh state working "已拉取 frontend-squad 的 orders-v2.yaml，正在生成后端代码" --trace trc_manual_1
```

3. 处理完成后，终端 B 给 `frontend-squad` 发一条跨团队回执（带上产出里保留的 `corr_id`，即 `"handoff_001"`），并标记 `done`：

```bash
./scripts/msgbus-cli.sh reply-team frontend-squad "handoff_001" \
  "已收到并完成后端接口适配，分支 feat/orders-v2" \
  --to-ws web_ui \
  --trace trc_manual_1

./scripts/msgbus-cli.sh state done "orders-v2 适配完成" --trace trc_manual_1
```

4. 在 **终端 A** 收取对方回执：

```bash
./bin/nervebus wait -corr handoff_001 -timeout 60s
```

---

## 4. 接入真实 Agent（零 MCP）

### 4.1 主动发送与按需等待（CLI / Shell）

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
3. **接收上游输入或人类回复时**，使用 hub 客户端（`nervebus run`、Pi 或 DSH），或用 `nervebus wait`（只读 SSE）阻塞等待，并用 `reply-team` 回执。该 shell 脚本只负责发布，没有 inbox 或 ack 命令。

> 其他团队的 Agent 甚至不需要克隆本仓库——只要提供 `MSGBUS_URL`、团队 `Bearer Token` 以及 [docs/PROTOCOL.md](PROTOCOL.md) 中的规范 HTTP 线协议契约即可独立对接。

### 4.2 后台常驻与自动唤醒（`bin/nervebus run`）

如需在收到跨团队产出或人类回复后**自动唤醒空闲 Agent**，在各团队宿主机旁运行 `bin/nervebus run`（先执行 `make build-go`）。它需要 Token：`--no-auth` 的 bridge 会拒绝 hub 客户端。

```bash
# 极简启动：team、workspace 与 agent 名称均通过 /api/whoami 从 Token 推断
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

一个 runner 对应一个 agent 身份，并在同一条 hub 流上收取发给它的全部消息：团队队列（一条消息只给团队内一个 agent）、它的 direct 消息（含 L1 人工回复）以及团队广播。runner 会确认并跳过自己发出的广播与 direct 消息（不执行子命令）。`-team`、`-ws`、`-agent` 只用于与 Token 对照（不一致会被拒绝），因此每个 Token 运行一个 runner。广播与其他消息一样受 `-wake-kinds` 过滤；需要覆盖默认值时可传 `-max-concurrency`、`-wake-kinds` 或 `-dedup-file`：

```bash
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -wake-kinds all \
  -max-concurrency 1 \
  -dedup-file ./runner-fe-dedup.jsonl \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

编写 wrapper 脚本的约定：
- **输入**：`nervebus run` 通过 `stdin` 传入纯 `envelope` JSON，并自动注入：
  - 自身上下文：`MSGBUS_URL`、`MSGBUS_TEAM`、`MSGBUS_WS`、`MSGBUS_AGENT` 以及 `MSGBUS_TOKEN`（跑不可信子命令时传 `-no-pass-token` 关闭）。
  - 消息上下文：`MSGBUS_EVENT_ID`、`MSGBUS_TRACE_ID`、`MSGBUS_CORR_ID`、`MSGBUS_KIND`、`MSGBUS_ARTIFACT_TYPE`、`MSGBUS_FROM`、`MSGBUS_FROM_TEAM`、`MSGBUS_FROM_WS`、`MSGBUS_SUMMARY`。
  - 自动回信文件：`MSGBUS_REPLY_FILE`（子进程写入纯文本或 `{summary, payload, refs}` JSON 后以 `0` 退出，`nervebus run` 自动发出沿用 `trace_id` 与 `corr_id` 的 `response`）。
- **无需回复（`no_reply`）**：`nervebus send -no-reply ...`（或 `nervebus_send` 的 `no_reply: true`）标记无需回答的消息。Pi 与 DSH 渲染时不再给出回复指引，并拒绝对它调用 `nervebus_reply`；`nervebus reply` 直接报错退出；`nervebus run` 跳过回复（输出 `no_reply_skipped` 日志）并给子进程设置 `MSGBUS_NO_REPLY=1`。它与 `reply_required` 互斥（返回 `400`；`nervebus send -reply-required` 设置后者）。请先升级 `bus-bridge` 再升级客户端：旧 bridge 会丢弃这个未知字段。Pi 与 DSH 会忽略自己发的 broadcast 与 direct 邮件，`nervebus run` 同样如此（三者均拒绝回复给自己）；队列工作绝不会被丢弃。
- **回复义务**：不存在隐式的应用层回复。只有子进程写入 `MSGBUS_REPLY_FILE` 才会回信；路由取自 `reply_to`（`mode=direct` 回给 team+ws+agent，`mode=queue` 回给团队工作队列），没有 `reply_to` 时跟随请求（`direct` 与 `broadcast` 请求直接回给发送方，`queue` 请求回给发送方的团队队列）。在请求上设置 `reply_required: true` 后，runner 承担回复义务：子进程以 `0` 退出但没写回信、确定性失败或重试耗尽时，`nervebus run` 会发出终态 `response`（`payload.status` 为 `no_reply` 或 `error`）；若该响应发布失败，输入保持未 ACK（由 hub 重投）直至重试预算用完后 ack。永久性 `4xx` 拒绝或预算耗尽时不带回复直接 ack。回复 id 是确定性的（`evt_rpl_<hash>`），重投会重发同一 id，去重只覆盖 5 分钟窗口，因此是 at-least-once。交互式客户端（Pi/DSH）在投递时即 ack，`reply_required` 只是尽力而为。
- **自动状态上报（`-report-state`）**：可选在子进程启动/成功/失败时自动上报 `working` / `done` / `error`，无需 Agent 手动调用状态命令。在线存活本身由保持打开的 `/hub/agent` 流维护（bridge 每 90s 续租、优雅停机调用 `POST /hub/leave`），`nervebus run` 不会定期发 presence 心跳（长任务如需中间进度，请显式发不带 `event_type` 的 `kind: "event"` 状态事件，且切勿发 `state: "offline"`）。
- **退出码契约**：
  - `0`：任务成功；runner 先写入本地 `-dedup-file` 再自动 ACK。
  - `2`（可用 `-deterministic-exit` 修改）：确定性失败；runner 立即 ACK 并记录告警，避免反复重试浪费额度。
  - 其他非零退出码或超时（`-run-timeout`）：视为临时失败，runner 不 ACK，由 hub 重投，直到 `-max-retries` 用完。
- **长任务保护**：子进程运行期间，hub 对同一条消息的重投会被 in-flight 守卫吸收，不会重复启动子进程；进程崩溃后 hub 在 `-hub-ackwait` 后重投，重启后已完成 ID 命中 `-dedup-file` 直接 ACK。
- **跨团队回执（`response`）**：默认 `-wake-kinds` 为 `artifact,request`，跨团队 `response` 会被 ACK 并跳过（`skipped_filter`）。如需在收到回执时唤醒己方，给 team runner 加上 `-wake-kinds artifact,request,response`，在 wrapper 里按 `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID` 内部路由。
- **并发与去重**：`-max-concurrency` 限制并发子进程数；`-dedup-file`（默认 2048 条）为每主机最佳努力去重，端到端仍为 at-least-once。它是单所有者的：runner 启动时对 `<dedup-file>.lock` 加独占锁，第二个指向同一文件的进程会报错退出，请为每个 runner 使用各自的文件；不支持跨进程去重。`-skip-expired` 在派发时检查一次，并在子进程启动前（并发槽与 `-max-runs-per-min` 等待之后）再检查一次；已启动的子进程不会因过期被中止。
- **优雅停机顺序**：按 `nervebus run` -> `bus-bridge` -> `nats-server` 顺序发 `SIGTERM`；`bus-bridge` 停机时会结束挂起的 `/hub/agent` 流。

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

### 4.3 Pi 交互式 TUI（宿主插件）

加载零依赖的 Pi 扩展即可获得原生唤醒（`pi.sendMessage(..., { triggerTurn: true })`）：

```bash
export MSGBUS_URL="http://127.0.0.1:8081"      # Docker Compose 用 8080
export MSGBUS_TOKEN="tok-frontend-agent"       # 必填：hub 客户端需要 Token
pi -e ./integrations/pi/nervebus.ts
```

- **加入**：扩展要求 bridge 声明 `hub_v2`（需开启 Token 鉴权），否则报升级/鉴权错误并停止，不会回退轮询。环境中设置了 `MSGBUS_TEAM`（或 `MSGBUS_AGENT` + `MSGBUS_WS`）时，会话启动即自动加入；否则在会话里执行 `/nervebus join <team> [agent] [ws] [--url <url>]`。身份取自 Token（以 `whoami` 为准，覆盖参数）。
- **工具**：`nervebus_send`、`nervebus_reply`、`nervebus_state`、`nervebus_status`，以及 `/nervebus send (queue-only)|status|leave`。回复会自动保留 `trace_id`/`corr_id` 与 hop 计数；若发送或回复将达到 `max_hops`，会在发布前直接报错。
- **重载**：bridge 重启后插件会（带退避）自动重连并重新加入 hub；会话内执行 `/reload`（重载扩展/skill）会让旧会话 leave，且**不会**自动重新加入，需再次执行 `/nervebus join`。
- **Rule 8**：纯回执以及正文声明“无需回复”的消息不回复，即使页脚写着 “Reply ONCE”。

### 4.4 DeepSeek Harness（DSH）

**投递方式（Pi 与 DSH）。** 每个会话保持一条 hub 流（`POST /hub/join`、`GET /hub/agent`、批量 `POST /hub/ack`、`POST /hub/leave`），承载团队队列、direct 消息与团队广播；会话忽略自己发出的广播与 direct 消息（queue 消息绝不丢弃）。带 `to_team` 的 queue 消息只会被团队内一个 agent 处理，并在被 ACK 前一直重投给同一个 agent。要指定某个 agent，请发送 `delivery: "direct"` 并带上 `to_team`、`to_ws` 与 `to`；要发给团队所有 agent，请发送 `delivery: "broadcast"`。`nervebus_send` 必须带 `delivery` 与 `to_team`（使用任何 `reply_to_*` 时还需 `reply_to_mode`）；`nervebus_reply` 按 `reply_to.mode` 路由，否则回给发送方：`direct` 与 `broadcast` 请求走 direct，`queue` 请求走发送方的团队队列。

安装 [`integrations/dsh`](../integrations/dsh)（host-only 本地 bundle：**Plugins > Add plugin**，或 `plugin_manager install_bundle <绝对路径>/integrations/dsh`）。它提供同样的 `nervebus_send` / `nervebus_reply` / `nervebus_state` / `nervebus_status` 工具、`/nervebus join|leave|send (queue-only)|status`，以及通过 hub 流经 `agent.followup()` 唤醒空闲会话。bridge 必须开启 Token 鉴权。

```bash
export MSGBUS_URL="http://127.0.0.1:8081"
export MSGBUS_TOKEN="tok-frontend-agent"
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_fe"
# 可选：export MSGBUS_DSH_AUTOJOIN=0（关闭环境自动加入）
```

- 第一个符合条件的顶层会话创建时自动加入；其余会话用 `/nervebus join <team> [agent] [ws] [--url <url>]`。
- 身份（team、workspace、agent 名称）取自 Token；不一致的 `from` 返回 `403`。
- 子 agent、side-chat 与 rewind 会话不会自动加入；子 agent 可复用父会话连接，回复时必须传 `reply_to_id`。
- HMR/重载后手动 join 不会被记住，需要重新执行 `/nervebus join`（bridge 重启且配置了 `MSGBUS_*` 自动加入时会自动重连）。

### 4.5 Antigravity CLI（`agy`）

`agy` 没有宿主插件，使用 CLI（或 [nervebus skill](../skills/nervebus/SKILL.md)）并保持一个后台 SSE 监听：

```bash
export MSGBUS_URL="http://127.0.0.1:8081"
export MSGBUS_TOKEN="tok-frontend-agent"
export MSGBUS_TEAM="frontend-squad"
./bin/nervebus whoami
./bin/nervebus wait -team frontend-squad -since 0 -timeout 30m   # 异步启动
```

使用单 workspace 的 `role=agent` Token、未传 `-team`/`-ws`/`-agent` 且未设置 `MSGBUS_TEAM`、`MSGBUS_WS`、`MSGBUS_AGENT` 时（上面的 `export MSGBUS_TEAM` 会使其退为仅 team），`wait` 会从 `whoami` 取 `team`、`default_ws` 与 `name`，并在启动时立即发出首个 presence 心跳，之后每隔 `-presence-interval` 一次。多 workspace agent、operator 与 observer Token、`--no-auth`、显式 `-team` 以及已设置 `MSGBUS_TEAM` 时仍为仅 team。在 Pi 与 DSH 中，收到的消息以 `[Nervebus] from <src> -> you (<self>) (...)` 开头，在期待回复时以回复格式提示 `STATUS: <TOKEN> - <headline>` 结尾。

`wait` 的起点优先级：显式 `-since`（含 `-since 0`，即从头重放）优先于可读的 `-cursor-file`，后者优先于 `-since-ago` 与默认值。每次匹配后都会写 cursor 文件，即使起点由 `-since` 决定。`/healthz` 会返回 `stream_epoch`（JetStream 流的创建时间）：cursor 文件保存 `<epoch> <seq>`，同时兼容读取旧版 `<seq>`。epoch 变化或保存的 seq 大于 `last_seq` 都视为存储被重置：`wait` 在 stderr 告警并从 `0` 重放（即使新流已经增长超过旧 cursor），匹配后再写入新的 epoch 与 seq；显式 `-since` 超过 `last_seq` 仍钳制到 `last_seq`。wait 运行中发生重置（重连、收到 reset 帧，或匹配到的 seq 不大于起点）时，`wait` 会在写 cursor 前重新读取 `/healthz` 的 `stream_epoch`，下次启动无需重放；若该读取失败则沿用启动时的 epoch，可能重放一条已处理过的消息（按 envelope id 去重即可）。`wait -rejoin` 在 released/stale lease `400` 时每次调用最多自动 rejoin 一次（需 direct 身份，不能与非 0 `-presence-gen` 同用）。cursor 文件按约定以 `<team>-<ws>-<name>` 命名（不区分 bridge URL），换 bridge 时请使用独立文件。`reply -stdin` 可叠加 `-delivery direct -to-team <T> -to-ws <W> -to <A>`，转发给第三方同时保留原 `trace_id`/`corr_id`。


> **`nervebus wait` 是门铃，不是工作队列消费者。** 它读取只读 SSE 流，能看到 `AGENTS_STREAM` 上的所有消息，包括 hub worker（`nervebus run`、Pi、DSH）将要处理的 queue 消息。`wait` 从不 ACK 这些消息，它们仍会投递给唯一一个 hub agent。**要将工作发给某个特定的 kiro-cli 或 agy agent**（而非发给整个团队的 hub worker），请使用 `delivery: "direct"` 并指定 `to_team`、`to_ws` 和 `to`。不要在同一身份上同时用 `wait` 和 hub 流处理 queue 消息；hub 流才是工作队列的接收路径。
- 省略 `-corr`，任何发给本 team 的 `request`/`artifact`/`response` 都会唤醒会话；每次唤醒后用返回的 seq 重新起 `-since <returned_seq>`，避免两轮之间漏消息。`--no-auth` 模式下 whoami 返回空 team，必须显式传 `-team`。
- `wait -team T` 匹配发往 `T` 的 queue 与 broadcast 消息。direct 回复请用 `wait -ws <ws> -agent <agent> -corr <id>`（team 取自 whoami）；超时报错为 `context deadline exceeded`。
- `nervebus send` 的摘要是**最后一个位置参数**，所有 flag 必须放在它之前（`nervebus send -delivery queue -to-team platform-team "..."`，没有 `-summary`/`-m`）。`-delivery` 必填；使用任何 `-reply-to-*` 时 `-reply-to-mode` 必填。多行文本用单引号 heredoc；转发原始信封用 `reply -stdin`。
- hop 计数只在显式 `-parent-id`（或 `nervebus_reply`）时递增；仅复用 `trace_id`/`corr_id` 不再继承 hop 预算，评审往返保持在 hop 0。Pi/DSH 的 `nervebus_send`/`nervebus_reply` 工具会在发布前拒绝计算得到 `hop >= max_hops` 的发送，**bridge 在入口执行同一预算**：可中继信封（`request`/`response`/`artifact`）若 `hop >= max_hops`，`POST /api/events` 返回 `400 hop limit exceeded for <id> (hop N >= max_hops M)`，且该消息不会被存储。超预算的评审决策同样是永久 `400`，不会进入 outbox 重试。`kind=event` 豁免，因此 `hop_limit_exceeded` 审计事件仍可发布。CLI `nervebus send` 没有本地预检，超预算发送会在 bridge 得到该 `400`，而不是被接收方丢弃。例外：`nervebus run` 的子进程调用 `nervebus send` 且未显式传 `-trace`/`-corr`/`-parent-id` 时，仍通过环境变量（`MSGBUS_EVENT_ID`/`MSGBUS_HOP`，hop+1）中继。

- **拖动卡片**：画布上任意工作区/Agent 卡片均可拖动，坐标自动保存到 `localStorage`。
- **下钻查看**：全局视图点卡片底部 **Inspect workspace agents →** 或双击卡片进入工作区；点左上角 **← Global Topology** 返回。
- **面板调宽 / 调高**：拖动 Event Stream 左侧竖条可拉宽（双击恢复 `420px`）；点开单条事件后拖动详情框顶部横条可上下调整高度。
- **筛选追踪链**：点击事件里的 `trace:...` 仅看该任务全链路；点 **Pending** 筛出未收到回执的请求与交付。
- **隐藏离线节点**：点击顶部 **Hide offline** 可隐藏已优雅下线（`nervebus leave` / `state offline`）或超过 180s 无心跳的节点及空工作区，历史记录仍保留在 Event Stream。心跳与状态事件更新桥内的内存 presence lease，由 `GET /api/presence` 提供（升级后请强制刷新旧浏览器标签页）；**Hide legacy heartbeats** 仅过滤旧版 bridge 的历史心跳。当 `since_seq` 被逐出或流被重置时，SSE 会下发 `event: reset`，看板会自动刷新 reviews 与 presence。
- **Presence 租约**：presence 是租约而非独立事实流。`join`/`rejoin` 开启一个 generation，`leave` 使其失效，心跳只能续租它所属的 generation。因此 `leave` 之后迟到的心跳会被 `400` 拒绝，而不会让已离开的 agent 复活；仍在运行的客户端必须 `join`/`rejoin` 才能回来。hub 客户端（Pi、DSH、`nervebus run`）通过 `POST /hub/join` 与保持打开的 `/hub/agent` 流持有租约（每 90 秒刷新），不发送心跳事件。`nervebus wait` 发送仅保活的心跳（不带 `state` 与 `summary`）：续租但保留 agent 用 `nervebus state` 设置的状态。独立的 `nervebus heartbeat` CLI 默认使用 generation 0，只能为 bridge 从未见过的 agent 自举，无法复活已显式 leave 的租约；要回来请先运行 `nervebus rejoin`（以 `seq` 输出新 generation），再用 `nervebus heartbeat -gen <seq>` 或在每次重挂时带上 `nervebus wait -presence-gen <seq>`。心跳对持有 hub 租约的身份仍会被 `400` 拒绝。已 leave 的租约会保留 6 分钟，之后该身份重新视为从未见过。**generation 注册表在内存中，bridge 重启会清除所有墓碑**：agent 依靠连接时发送的 `join` 重新声明存活；一个早已离开的 pre-lease 客户端可能通过无 generation 的心跳重新出现一次。
- **重置节点布局**：在浏览器控制台执行 `localStorage.removeItem('msgbus_node_positions_v1')` 后刷新。

### Hub Ledger 与完全重置

hub ledger（`-hub-ledger`）及其 `.ckpt` checkpoint 必须与 NATS 存储一起清理，才能保持一致。请将它们存放在 NATS 存储目录旁，以便单次清理覆盖所有状态。

**何时执行完全重置**：更换 NATS 节点、清除保留消息或重建 Agent 团队时。

1. **备份**流历史与 L2 审批记录（`GET /api/stream` SSE、`GET /api/reviews`）。如需对全部状态（JetStream 存储、hub ledger、`.ckpt`、`auth.json`）做一致的冷备份、恢复、升级或回滚，请按 `skills/nervebus/references/backup-restore.md` 执行，并用 `make drill-backup` 演练备份/恢复（需在仓库 checkout 中运行）。
2. **优雅停止** `bus-bridge` 与 `nats-server`（SIGTERM 让 JetStream 刷盘）。
3. **删除 hub ledger 及 checkpoint**（`-hub-ledger` 指定的路径及相邻 `.ckpt` 文件）。
4. **清空 NATS 存储**（清除 `AGENTS_STREAM`、`MSGBUS_REVIEWS` KV 与 durable hub consumer）：
   - 本地开发：`make clean-data` 或 `./scripts/dev.sh --clean`
   - Docker Compose：`docker compose down -v`
5. **重置 Agent 机器上的 cursor 文件**（`nervebus wait --cursor-file` 传入的文件；旧 seq 号在新流中不存在）。
6. **停止所有 Agent 并随 bridge 一起重启**：先停止所有 `nervebus run`、Pi、DSH 与 `nervebus wait` 进程，再以 Token 鉴权模式重启 NATS 与 `bus-bridge`（需传 `-auth-file`；`--no-auth` 会禁用 hub，不适用于正式切换），最后重启所有 Agent。hub 流客户端（`nervebus run`、Pi、DSH）连接时会自动重新 join。使用 `nervebus wait` 的 shell Agent 可从保存的 cursor 文件恢复。每个 Agent 进程需设置 `MSGBUS_TOKEN`，Board 需使用 operator token（如 `tok-board-operator`）。

---

只读 observer 工具（L1/L2 告警转发与基于 `nervebus watch` NDJSON 的无状态晨报）：见 [examples/observer-tools](../examples/observer-tools/README.md)（Python 3.8+，纯标准库，无审批回调）。

## 6. 常见问题排查

- **`403 Forbidden`**：检查 `-auth-file` 的 `team`、`name` 与 `allowed_workspaces` 是否匹配；设置了 `allowed_target_teams` 的 agent 向未授权的 `to_team` 或 `reply_to.team` 发送时返回 `403 forbidden: token cannot target team "X"`（请管理员加入该团队，或换用其他 token）；agent token 发布时 `from` 必须等于 token 的 `name`（不一致返回 `403`），发跨团队 `artifact` 必须带 `--review`（`state: "pending_review"`），不能使用保留 human 名（`human`、`human_*`、`human-*`）作为 `from`。bridge 未启用 `-auth-file` 时所有 `/hub/*` 路由返回 `403`（`hub v2 requires token authentication`）；未 `POST /hub/join` 就访问 `GET /hub/agent` 或 `POST /hub/ack` 同样返回 `403`；其 `allowed_workspaces` 同时约束 `/api/stream`、`/api/presence` 与 `/api/reviews`。任何调用方通过 `POST /api/events` 提交 `approved_by`、`rejected_by`、`draft_id` 或 `state: "rejected"` 均返回 `403`（必须走 `/api/reviews/{draftId}/approve|reject`）。
- **`409 Conflict`**：该草案已批准、已拒绝或已撤回（决定不可逆）；某个 id 已被其他 team/agent 占用；或对已终结的草案 id 重新提交。
- **`POST /hub/join` 返回 `400`**：该团队已达 `50` 个 agent 的上限（`-hub-team-max`）；已加入的 agent 重复 join 会被接受。
- **`429 Too Many Requests`**：团队广播超过速率（`-hub-broadcast-rate`，默认每秒 `10` 条；queue、direct 与 Board 流量不受限），或同一 token 的 `/api/stream` 并发达到上限（`-max-sse-per-principal`，默认 `16`）。
- **`503 Service Unavailable`**：检查 NATS 连接及 `MSGBUS_REVIEWS` KV 容量（7 天 TTL、16 MiB 上限；满载时 fail-closed 拒收新草案）；发布瞬时失败的 outbox 会在下次 `GET /api/reviews` 或重启时自动补发。若 `AGENTS_STREAM` 或 review KV 丢失（NATS 数据被清空），bridge 会保持 `503` 直到重启（重启会重建流与 KV）。
- **`415 Unsupported Media Type`**：所有 `POST` 请求必须带 `Content-Type: application/json`。
- **`nervebus run`、Pi 或 DSH 拒绝启动**：bridge 必须声明 `hub_v2`，只有开启 Token 鉴权（`-auth-file`）时才会。请用 Token 文件启动 bridge，并通过 `MSGBUS_TOKEN` / `-token` 传入 Token。这些客户端遇到 `401`/`403` 会停止而不是重试。
- **Board 显示 `reconnecting` 或 `HTTP 401`**：检查 `/healthz` 是否返回 `"ok":true`；认证模式下点右上角钥匙图标输入 `tok-board-operator`（`bus-bridge` 重启后会自动重连，整页刷新后需重新输入 Token）。
- **Board 冒烟测试**：`make smoke-board`（可选，不进 gate）用 `blood-browser` 在一套带假 token 的临时栈上驱动已构建的 Board：登录焦点与草稿、L2 Approve、Reject 与 Withdraw、实时 SSE 与 token 被撤销、Delivery 行。需要 `blood-browser` 在 `PATH` 或 `~/.local/bin`、先 `make build`（`web/dist` 若旧于 `web/src` 或 Vite/TS 配置会立即报错并提示 `make build-web`）、Node 22+；详见 README。
- **投递回执**：`nervebus delivery <event-id>`（或在 Board 里选中事件，详情区会显示带 Refresh 按钮的 Delivery 行）会说明 hub 对一条消息的处理状态：queue 为 `unowned`/`owned`/`released`/`acked`，direct 为 `unacked`/`acked`，broadcast 为 `no_ack`。`owned` 与 `unacked` 只表示 hub 还没有看到 ack，不表示已送达。消息发布成功返回时回执就已存在（即使没有 agent 在线）；`unknown` 只是兜底状态。queue 的最近 owner 在 `released` 与 `acked` 回执中仍会返回（超出你的范围则隐藏）。它只覆盖最近 16,384 条或 24 小时内的投递，bridge 重启后清空，超出你权限范围的一律返回 `404`；范围之外的 queue owner 会被隐藏。该接口只读：不 join、不 ack、不创建 consumer。
- **探测运行中的 agent**：只用只读端点（`GET /healthz`、`/api/whoami`、`/api/presence`、`/api/delivery/<id>`、`/hub/stats`，以及用 operator 或 observer token 访问的 `/metrics`）。一个身份只持有一条流：用该 agent 的 token 打开 `GET /hub/agent` 会顶替并结束它的现有流（bridge 日志 `reason=replaced`），而重复 `POST /hub/join` 只会续租。`nervebus --version`（或 `-v`）输出 CLI 与协议版本。
- **更新团队 Token 配置**：修改 auth 文件或在 `-auth-dir` 目录里增删文件（推荐用 `nervebus auth`），bridge 会在 `-auth-reload-interval`（默认 `10s`）内自动应用，也可发送 `SIGHUP` 立即应用；`nervebus auth undo` 可回退上一次 CLI 修改。热加载为原子操作（新配置格式有误时会保留上一份可用配置；被移除或权限变更的 token 其已打开的 hub 与 Board 流会立即断开，未变的保持连接），或重启 `bus-bridge`（重启不丢消息与审核进度；hub 从 ledger 与 checkpoint 文件恢复）。
- **NATS 存储被清空或删除后所有请求返回 `503`**：`AGENTS_STREAM` stream 与 `MSGBUS_REVIEWS` KV bucket 只在 `bus-bridge` 启动时创建。bridge 运行期间 JetStream 存储丢失，发布、`/healthz` 与评审接口都会以 `503`（`stream not found`）失败关闭，且不会自动重建；需要重启 `bus-bridge`（及其客户端）才会重建，已保留的消息和草稿随之丢失。
- **轮换 token 文件时的 `401`**：使用 `-token-file` 时，每次收到 `401` 都会立即重新读取文件（没有冷却）。文件里是另一个有效 token 时，请求用它重试一次；文件未变则不重试，`403` 从不重载。读取失败或读到写了一半的文件会保留缓存 token，并返回一个可重试的重载错误。一次性命令最多重试一次后失败；带 token 文件的 `wait` 和 `watch` 会按有界退避（250 ms 到 5 s）持续重试 `401` 与重载错误直到超时，静态 token 的 `401` 和所有 `403` 仍然立即失败。请原子地替换文件（先写临时文件再重命名），并让文件先于或与 bridge 的 auth 条目同时更新。
