# Nervebus User Guide (Real Agent Integration)

English | [中文](USER_GUIDE_cn.md)

This guide explains how to run the message bus and Visual Board **without the simulator**, connect independent agents from multiple teams over plain intranet HTTP (no MCP required), and exercise L1 human unblock, L2 outbound artifact approval, and automatic pull-based wakeup.

---

## 1. Start the Infrastructure

> **3-minute quickstart (zero LLM)**: To experience a full `A -> B -> A` auto-reply round-trip plus an L1 dual-mode wakeup immediately, run:
>
> ```bash
> make demo-pingpong
> ```
>
> It launches an isolated `nats-server`, `bus-bridge`, and two `nervebus run` processes in a temp directory, runs the cross-team request, `$MSGBUS_REPLY_FILE` auto-reply, `-wake-kinds all` receipt wakeup, and L1 reply wakeup, then cleans up automatically.

### Option A: Docker Compose (Recommended, see [compose.yaml](../compose.yaml))

```bash
# Single gateway at http://127.0.0.1:8080 (Nginx serves the Board + proxies /api/*).
# NATS stays private on msgbus_net with zero host ports; defaults to ./auth.example.json.
docker compose up -d --build
```

When using Docker Compose, point `MSGBUS_URL` to `http://127.0.0.1:8080` and set each team's `MSGBUS_TOKEN` in the steps below. Add `--profile demo` if you want simulated traffic (`sim` authenticates over HTTP with `SIM_TOKEN`, defaulting to `tok-board-operator` for `auth.example.json`; for local `make run-sim` against `make run-bridge-auth`, export `SIM_TOKEN` or `MSGBUS_TOKEN` with an operator token).

### Option B: Local Dev (No Simulator)

If you previously ran the simulator and want a clean canvas, clear `./jetstream` first (`make clean-data` or pass `--clean` to `./scripts/dev.sh`).

**Single-command wrapper (recommended):**

```bash
# NATS JetStream (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081, --no-auth)
./scripts/dev.sh            # or: make dev

# Include the Vite Visual Board (http://127.0.0.1:5173); Ctrl+C stops all processes cleanly
./scripts/dev.sh --web      # or: make dev-web

# Enable token auth (./auth.example.json); see `./scripts/dev.sh --help` for custom ports/flags
./scripts/dev.sh --web --auth

# Shared server / multiple users: use a per-user config (~/.config/nervebus/hub.env) or --port-offset
./scripts/dev.sh --port-offset 1   # shifts default ports to 4223 / 8082 / 5174 unless overridden by env/hub.env (set MSGBUS_URL=http://127.0.0.1:8082 for agents)
```

> **Multi-user hosts**: copy [hub.env.example](../hub.env.example) to `~/.config/nervebus/hub.env` (`chmod 0600`; only non-secret port/path settings — never store tokens in `hub.env`). Process env and CLI flags override `hub.env`. Agents connecting to a non-default port must explicitly pass `-url` or set `MSGBUS_URL`.

Or start NATS, `bus-bridge`, and the Visual Board manually in three terminals (or use `make run-nats`, `make run-bridge` / `make run-bridge-auth`, `make run-web`):

```bash
# Terminal 1: NATS JetStream (loopback only, persisted in ./jetstream)
nats-server -a 127.0.0.1 -p 4222 -js -sd ./jetstream
```

```bash
# Terminal 2: bus-bridge
# Mode A: local --no-auth (every caller is treated as an operator)
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222

# Mode B: multi-team intranet auth with server-enforced L2 gate (see auth.example.json)
./bin/bus-bridge -addr 0.0.0.0:8081 -nats nats://127.0.0.1:4222 -auth-file ./auth.example.json
```

> If operators open the Board from another host in local dev mode, run `npm run dev -- --host` (Vite binds `127.0.0.1` by default) and pass `-cors-origins "http://<board-host>:5173"` to `bus-bridge`. Every `operator` entry in `-auth-file` must define a non-empty `name` for audit stamping (`approved_by` / `rejected_by`).

```bash
# Terminal 3: Visual Board
cd web && npm run dev
# Open http://127.0.0.1:5173
```

> When authentication is enabled (Docker Compose default or `-auth-file ./auth.example.json`), click the key icon in the top-right corner of the Board and enter `tok-board-operator`.

### Option C: Binary Bundle Delivery & Safe Upgrades (No Git / Node / Docker)

Release archives produced by `make dist` split Hub servers from lightweight Agent machines:
- **Hub bundle** (`nervebus-<ver>-<os>-<arch>.tar.gz`): includes `bin/nats-server`, `bin/bus-bridge`, `bin/nervebus`, prebuilt `web/` UI served directly by `bus-bridge -web-dir` on `http://127.0.0.1:8081`, `./nervebus-up.sh`, `auth.example.json`, `hub.env.example`, `VERSION`, and `README.txt`.
- **Agent CLI** (`nervebus-cli-<ver>-<os>-<arch>`): single static binary for team/agent hosts.

Keep mutable state (`NATS_STORE_DIR` for JetStream) and real tokens (`BRIDGE_AUTH_FILE`) outside versioned directories and manage active version with a `current` symlink:

```bash
# Hub install & start
sha256sum -c SHA256SUMS --ignore-missing
mkdir -p ~/.local/opt/nervebus ~/.local/share/nervebus ~/.config/nervebus
tar -xzf nervebus-v0.1.0-linux-amd64.tar.gz -C ~/.local/opt/nervebus
ln -sfn ~/.local/opt/nervebus/nervebus-v0.1.0-linux-amd64 ~/.local/opt/nervebus/current
NATS_STORE_DIR="$HOME/.local/share/nervebus/jetstream" \
BRIDGE_AUTH_FILE="$HOME/.config/nervebus/auth.json" \
  ~/.local/opt/nervebus/current/nervebus-up.sh
# Open http://127.0.0.1:8081
```

**Upgrading & Rollback**:
1. Extract the new Hub tarball alongside the old release (`./nervebus-up.sh` defaults bundle data to `${XDG_DATA_HOME:-~/.local/share}/nervebus/jetstream`; do not modify `NATS_STORE_DIR` while NATS runs).
2. Stop the running Hub cleanly (`Ctrl+C` / `SIGTERM`) so JetStream flushes (`nats-server` must never run two processes against the same store dir), and back up `~/.local/share/nervebus/jetstream`.
3. Repoint `current` to the new release, restart `./nervebus-up.sh`, verify `curl -fsS http://127.0.0.1:8081/healthz` shows the new `bridge_version`, and refresh the browser tab (`index.html` is `no-store`).
4. On agent machines, replace `nervebus` (stop `nervebus run` with `SIGTERM` first, keep a copy of the prior `nervebus` binary, check `nervebus version` + `nervebus health`).
5. **Rollback**: stop the Hub, repoint `current` (and restore prior CLI binary / JetStream backup if needed), and restart.

### Option D: Cloud & Remote Workstation Deployment

When hosting the Hub on a cloud VM or shared server while connecting from remote workstations:

1. **Keep NATS private**: never bind `nats-server` to a public interface without NATS auth. Keep `NATS_ADDR=127.0.0.1:4222` (binary bundle) or private `msgbus_net` (Docker Compose), and expose only the HTTP gateway (`--bridge-addr 0.0.0.0:8081` or `MSGBUS_BIND=0.0.0.0`).
2. **Replace demo tokens**: create a private `auth.json` (`chmod 0600`) instead of `auth.example.json` (which contains public demo tokens) and pass it via `--auth-file` (`BRIDGE_AUTH_FILE` / `MSGBUS_AUTH_FILE`). Never run `--no-auth` on a non-loopback address.
3. **Terminate HTTPS in front of `bus-bridge`**: `bus-bridge` serves plain HTTP only. Over untrusted or public networks, place a TLS reverse proxy (cloud load balancer, Caddy, or Nginx) in front of `127.0.0.1:8081`. Disable proxy buffering and set long read timeouts so SSE (`/api/stream`) and `30s` inbox long-polls (`/api/inbox`) stay open (see [web/nginx.conf](../web/nginx.conf) for `proxy_buffering off`, `proxy_cache off`, and `proxy_read_timeout`).
4. **Same-origin Board vs. CORS**: when accessing the Board through Docker Nginx (`:8080`) or `bus-bridge -web-dir` (`:8081`), UI and `/api/*` share the same origin, so changing the Hub domain/IP does not require `-cors-origins` changes. Set `-cors-origins` (`MSGBUS_CORS_ORIGINS`) only when hosting the frontend on a different origin.
5. **Connect workstations through NAT**: `nervebus`, `nervebus run`, and the Pi extension initiate outbound HTTP/HTTPS connections to `MSGBUS_URL` with `MSGBUS_TOKEN` — workstations behind corporate/home NAT need zero public IPs or inbound firewall ports.

Verify bus health:

```bash
./bin/nervebus health -url http://127.0.0.1:8080   # Use http://127.0.0.1:8081 for local dev
# Expected: {"bridge_version":"...","capabilities":["presence_v1"],"last_seq":0,"msgs":0,"nats":"connected","ok":true,"presence_stream":"ok","protocol_version":1,"review_kv":"ok","stream":"AGENTS_STREAM"}
```

### How `nats-server` and `bus-bridge` Differ

```text
Agents / nervebus / Browser  --HTTP/SSE-->  bus-bridge (validate, auth, L2 gate)  --NATS-->  nats-server (storage, delivery, CAS)
```

| Service | Role | State |
|---|---|---|
| **`nats-server`** (JetStream) | The durable message bus and single source of truth: subject routing, `Nats-Msg-Id` dedup (5m), durable inbox consumers (`MaxDeliver: 5`), ephemeral presence snapshots, and atomic KV CAS for L2 reviews. Stays private on `127.0.0.1:4222` or the internal Docker network (never exposed directly to agents or browsers). | Stateful (`AGENTS_STREAM` 24h / 10k / 64 MiB, `MSGBUS_REVIEWS` 7d / 16 MiB) + ephemeral memory stream (`AGENTS_PRESENCE` 180s / `MaxMsgsPerSubject=1` / 16 MiB). |
| **`bus-bridge`** (Go HTTP/SSE) | The stateless HTTP/SSE gateway and security boundary: validates `Envelope` JSON, enforces Bearer token team isolation and anti-spoofing, enforces the L2 `pending_review` gate for cross-team artifacts, exposes `/api/whoami`, `/api/inbox`, `/api/reviews`, and streams live SSE updates to the Board. | Stateless — safe to restart or scale horizontally without losing messages or reviews. |

Agents talk only to `bus-bridge` over plain HTTP (no NATS SDK needed).

---

## 2. Core Envelope Fields

| Field | Meaning | Notes |
|---|---|---|
| `team` | Sender team | Auth and cross-team ownership boundary (e.g., `frontend-squad`, `platform-team`). |
| `ws` | Workspace | Repository or service domain (e.g., `web_ui`, `core_api`). One team can own multiple workspaces. |
| `from` | Agent ID | Any token matching `^[a-zA-Z0-9_-]{1,64}$`. No pre-registration required; first message adds the node to the Board. |
| `to_team` | Target team | Routes to the durable team inbox `agents.inbox.<to_team>.<topic>` without knowing the target team's internal agent names. |
| `artifact_type` | Deliverable type | E.g., `openapi_spec`, `markdown_report`, `git_diff`. Becomes the inbox sub-topic. |
| `refs` | External pointers | Use for artifacts larger than 64 KiB (`uri`, `content_type`, `sha256`, `title`). |
| `trace_id` / `corr_id` | Trace / correlation ID | `trace_id` links every event in an end-to-end task; `corr_id` (correlation ID) pairs a specific request/artifact with its response, receipt, or review decision (matching `response` clears the Board's **Pending** list). |

---

## 3. Manual Two-Team Walkthrough

[`bin/nervebus`](../cmd/nervebus) is the recommended single static CLI binary (no `bash`/`curl`/`python3` required). For pure shell environments, [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) remains available as a fallback wrapper (`curl` + `python3`). Open two terminals representing **Team A (`frontend-squad`)** and **Team B (`platform-team`)**.

### Setup Terminal Identities

**Terminal A (`frontend-squad` / `web_ui` / `my_fe_agent`)**:

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for local dev
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="my_fe_agent"
export MSGBUS_TOKEN="tok-frontend-agent"    # Omit in --no-auth mode
```

**Terminal B (`platform-team` / `core_api` / `other_api_agent`)**:

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for local dev
export MSGBUS_TEAM="platform-team"
export MSGBUS_WS="core_api"
export MSGBUS_AGENT="other_api_agent"
export MSGBUS_TOKEN="tok-platform-agent"    # Omit in --no-auth mode
```

---

### Scenario 1: Agent Status + L1 Human Unblock

1. Report working and blocked states from **Terminal A**:

```bash
./scripts/msgbus-cli.sh state working "Drafting Orders API v2 specification" --trace trc_manual_1
./scripts/msgbus-cli.sh state blocked "Confirm max_page_size: keep 100 or raise to 200?" --trace trc_manual_1
```

On the Board:
- `web_ui` appears in the Global view and the header highlights `1 blocked/err`.
- Click **Inspect workspace agents →** on `web_ui` to see `my_fe_agent` highlighted in amber `BLOCKED`.

2. In the right-hand **Event Stream**, click the `blocked` event. Type `Raise max_page_size to 200 and send the spec to platform-team` in **L1 Reply / Unblock**, then click **Reply**.

3. Pull `my_fe_agent`'s P2P inbox from **Terminal A**:

```bash
./scripts/msgbus-cli.sh inbox-agent --wait 5s --auto-ack
```

You will receive the `from: "human"` reply. Resume work:

```bash
./scripts/msgbus-cli.sh state working "Confirmed max_page_size=200, finalizing spec" --trace trc_manual_1
```

---

### Scenario 2: L2 Cross-Team Outbound Approval Gate

> With `-auth-file` enabled, agent tokens receive `403` if they publish a cross-team `artifact` without `--review` (`state: "pending_review"`). Cross-team `request` and `response` messages remain autonomous.

1. Submit a cross-team artifact draft from **Terminal A**:

```bash
./scripts/msgbus-cli.sh send-artifact platform-team openapi_spec \
  "Orders API v2 OpenAPI spec (max_page_size=200)" \
  --review \
  --to-ws core_api \
  --ref "https://intranet.local/specs/orders-v2.yaml" \
  --corr "handoff_001" \
  --trace "trc_manual_1"
```

2. Poll `platform-team`'s inbox from **Terminal B** to confirm the unapproved draft is isolated:

```bash
./scripts/msgbus-cli.sh inbox-team
# Returns {"consumer":"...","max_deliver":5,"messages":[]}
```

> **Team names are case-sensitive.** Inbox subjects are `agents.inbox.<team>.>`, so `Frontend` and `frontend` are two different inboxes. Pulling a case-variant of an existing team creates a separate (dead) consumer; `bus-bridge` returns a non-breaking `"warning"` field in the `/api/inbox` response naming the existing case. **Convention: use lowercase team names** in `auth.json`, `to_team`, and `-team`.

3. Open the **L2 Review Gate** tab in the Board:
   - Click **Approve & Forward** -> `bus-bridge` loads the immutable draft from `MSGBUS_REVIEWS` KV (`7d` TTL, `16 MiB` cap), claims the decision with atomic KV CAS, stamps `approved_by` and `draft_id` server-side (preserving caller `corr_id: "handoff_001"`), and publishes to `agents.inbox.platform-team.openapi_spec`.
   - Or click **Reject** with feedback -> `bus-bridge` stamps `rejected_by` and `draft_id` and routes feedback to "my_fe_agent"'s P2P inbox.
   - Decisions are irreversible and multi-replica safe; repeat actions return `409 Conflict`.
   - The L2 outbox is **at-least-once**: a decision claimed in KV (`pending_publish=true`) whose publish or KV confirm was interrupted (e.g. a NATS outage) is healed by a background reconcile on the next `GET /api/reviews` or bridge startup, with exponential backoff (30 s doubling to a 5 m cap). `Nats-Msg-Id` is broker-side *producer* dedup for 5 minutes only and `/api/inbox` returns raw messages, so consumers requiring exact-once effects must dedup by `envelope.id`.

---

### Scenario 3: Asynchronous Pull, Explicit ACK, and Cross-Team Receipt

1. Pull `platform-team`'s durable inbox from **Terminal B** (works even if Team B was offline during approval):

```bash
./scripts/msgbus-cli.sh inbox-team --wait 5s
```

The response includes `max_deliver` plus each message's `num_delivered`, `ack_token`, and full `envelope` (`summary`, `refs`, `id`, `corr_id`).

2. Report progress and acknowledge processing (send `in_progress` to extend the 60s `AckWait` on long jobs, or `nak` to request redelivery):

```bash
./scripts/msgbus-cli.sh state working "Pulled orders-v2.yaml, implementing backend endpoints" --trace trc_manual_1
./scripts/msgbus-cli.sh ack "<ack_token_from_previous_step>" ack
```

3. Send a cross-team receipt back to `frontend-squad` using the preserved `corr_id` (`"handoff_001"`), then mark `done`:

```bash
./scripts/msgbus-cli.sh reply-team frontend-squad "handoff_001" \
  "Spec implemented on branch feat/orders-v2" \
  --to-ws web_ui \
  --trace trc_manual_1

./scripts/msgbus-cli.sh state done "Orders API v2 backend ready" --trace trc_manual_1
```

4. Pull `frontend-squad`'s inbox from **Terminal A** to receive the receipt:

```bash
./scripts/msgbus-cli.sh inbox-team --auto-ack
```

---

## 4. Real Agent Integration (No MCP Required)

### 4.1 On-Demand CLI / Shell Integration

Any agent with shell access can use [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) with environment variables injected at startup:

```bash
export MSGBUS_URL="http://<gateway-host>:8080"
export MSGBUS_TOKEN="<team-bearer-token>"
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_checkout_dev"
```

Add three rules to the agent prompt or skill:
1. Report lifecycle transitions with `msgbus-cli.sh state <working|blocked|done|error> "<summary>"`.
2. Send cross-team deliverables with `msgbus-cli.sh send-artifact <target-team> <artifact-type> "<summary>" --review --ref "<uri>"`.
3. Pull pending work with `msgbus-cli.sh inbox-team --wait 10s` or `msgbus-cli.sh inbox-agent --wait 5s`, call `msgbus-cli.sh ack <ack_token>`, and send receipts via `reply-team`.

> Receiving teams do not need to clone this repository. Give them `MSGBUS_URL`, their `Bearer` token, and the HTTP API documented in [README.md](../README.md).

### 4.2 Automatic Pull Wakeup Daemon (`bin/nervebus run`)

Run `bin/nervebus run` (built via `make build-go` or `Dockerfile` target `nervebus`) beside each team's agent host to wake idle agents automatically on incoming messages:

```bash
# Minimal team inbox wakeup (team, default_ws, and consumer=runner-<host> auto-detected via /api/whoami)
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

Pass `-team`, `-consumer`, `-max-concurrency`, `-wake-kinds`, or `-dedup-file` explicitly whenever you want to override defaults (e.g., multiple runners on the same host).

```bash
# Per-agent P2P / L1 human reply wakeup (at most one runner per ws+agent)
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
# Dual-mode in one process: team inbox + per-agent P2P / L1 replies (ws auto-inferred from token)
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -team frontend-squad \
  -agent my_fe_agent \
  -wake-kinds all \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

Run `make demo-pingpong` to verify a complete zero-LLM `A -> B -> A` auto-reply and L1 dual-mode wakeup flow locally.

Wrapper contract:
- **Input**: `nervebus run` pipes the pure `envelope` JSON (without `ack_token`) on `stdin` and injects:
  - Caller context: `MSGBUS_URL`, `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT`, and `MSGBUS_TOKEN` (pass `-no-pass-token` for untrusted child commands; `ack_token` is never exposed).
  - Message context: `MSGBUS_EVENT_ID`, `MSGBUS_TRACE_ID`, `MSGBUS_CORR_ID`, `MSGBUS_KIND`, `MSGBUS_ARTIFACT_TYPE`, `MSGBUS_FROM`, `MSGBUS_FROM_TEAM`, `MSGBUS_FROM_WS`, `MSGBUS_SUMMARY`.
  - Auto-reply file: `MSGBUS_REPLY_FILE` (write plain text or `{summary, payload, refs}` JSON and exit `0` to have `nervebus run` publish a matching `response` with preserved `trace_id` and `corr_id`).
- **Auto state reporting (`-report-state`)**: optionally emits `working` on start, `done` on exit `0`, and `error` on failure/timeout without needing the child command to call the API.
- **Exit codes**:
  - `0`: success; runner appends to `-dedup-file` and sends `ack`.
  - `2` (configurable via `-deterministic-exit`): permanent failure; runner sends immediate `ack` and logs an alert to avoid burning tokens on retries.
  - Other non-zero exits or `-run-timeout`: transient failure; runner sends `nak` until `-max-retries` (clamped to server `max_deliver`).
- **Long-running tasks**: while the child runs, `nervebus run` sends `in_progress` (JetStream `+WPI`) every `-heartbeat` (`25s` default) to extend the `60s` `AckWait`. If the host crashes, JetStream redelivers after `AckWait`; completed IDs in `-dedup-file` are acked without re-running on restart.
- **Cross-team receipts (`response`)**: `-wake-kinds` defaults to `artifact,request`, so `response` messages are explicitly acked and skipped (`skipped_filter`). To wake on receipts while preserving team black-box decoupling, pass `-wake-kinds artifact,request,response` (or run a dedicated receipt consumer) and dispatch internally by `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID`.
- **Backpressure and dedup**: polling pauses while concurrency slots are full, leaving unread messages safely in JetStream. `-dedup-file` (`2048` entries default) is per-host best-effort; end-to-end delivery remains at-least-once.
- **Graceful shutdown order**: send `SIGTERM` in order `nervebus run` -> `bus-bridge` -> `nats-server`. `bus-bridge` cancels open inbox long-polls immediately via `FetchContext`.

Minimal headless `pi` agent wrapper example (no hardcoded URL/token/team needed):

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

## 5. Visual Board Tips

- **Drag cards**: Workspace and agent cards can be repositioned freely; positions persist in `localStorage`.
- **Drill down**: Click **Inspect workspace agents →** or double-click a workspace card to inspect agents; click **← Global Topology** to return.
- **Resize panels**: Drag the left edge of the Event Stream drawer to widen it (double-click to reset to `420px`), and drag the top bar of the event detail pane vertically.
- **Filter traces**: Click any `trace:...` pill to isolate a task timeline, or click **Pending** to filter unacknowledged requests and deliveries.
- **Hide offline agents**: Click **Hide offline** in the header to hide gracefully stopped (`nervebus leave` / `state offline`) or stale (>180s) agents and empty workspaces while keeping their history in the Event Stream. Heartbeats are served via `GET /api/presence` (`AGENTS_PRESENCE` memory stream; hard-refresh older cached browser tabs). **Hide legacy heartbeats** collapses heartbeat events from older bridges. On `since_seq` eviction or stream reset, SSE emits `event: reset` and the Board refreshes reviews and presence automatically.
- **Reset layout**: Run `localStorage.removeItem('msgbus_node_positions_v1')` in the browser console and reload.

---

## 6. Troubleshooting

- **`403 Forbidden`**: Verify `team` and `allowed_workspaces` in your auth file. Agent tokens must pass `--review` (`state: "pending_review"`) on cross-team `artifact` events and cannot spoof `from: "human*"` or pull another team's `/api/inbox`. Submitting `approved_by`, `rejected_by`, `draft_id`, or `state: "rejected"` on `POST /api/events` returns `403` for all callers (use `/api/reviews/{draftId}/approve|reject`).
- **`409 Conflict`**: The draft has already been approved or rejected; decisions are final.
- **`503 Service Unavailable`**: Check NATS connectivity and `MSGBUS_REVIEWS` KV capacity (`7d` TTL, `16 MiB` cap; fail-closed when full — new drafts are rejected). Outbox entries that fail transiently during publish self-heal on the next `GET /api/reviews` or bridge startup.
- **`415 Unsupported Media Type`**: All `POST` endpoints require `Content-Type: application/json`.
- **`nervebus run` consumer error**: Team mode auto-generates `runner-<host>` when `-consumer` is omitted, rejects `"default"`, and requires `-http-timeout` to exceed `-poll-wait`.
- **Board shows `reconnecting` or `HTTP 401`**: Confirm `/healthz` returns `"ok":true`. In authenticated mode, click the key icon and enter `tok-board-operator` (SSE auto-reconnects across bridge restarts; full page reloads require re-entering the token).
- **Updating auth tokens**: Edit the mounted auth file and send `SIGHUP` to `bus-bridge` for atomic hot-reload (invalid edits keep the last-known-good token map active), or restart `bus-bridge`. Because `bus-bridge` is stateless, restarts preserve all messages, reviews, and consumer offsets.
