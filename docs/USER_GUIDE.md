# Nervebus User Guide (Real Agent Integration)

English | [中文](USER_GUIDE_cn.md)

This guide explains how to run the message bus and Visual Board **without the simulator**, connect independent agents from multiple teams over plain intranet HTTP (no MCP required), and exercise L1 human unblock, L2 outbound artifact approval, and automatic pull-based wakeup.

---

## 1. Start the Infrastructure

### Option A: Docker Compose (Recommended, see [ADR-0011](adr/0011-docker-compose-deployment.md))

```bash
# Single gateway at http://127.0.0.1:8080 (Nginx serves the Board + proxies /api/*).
# NATS stays private on msgbus_net with zero host ports; defaults to ./auth.example.json.
docker compose up -d --build
```

When using Docker Compose, point `MSGBUS_URL` to `http://127.0.0.1:8080` and set each team's `MSGBUS_TOKEN` in the steps below. Add `--profile demo` if you want simulated traffic.

### Option B: Local Multi-Terminal Dev (No Simulator)

If you previously ran the simulator and want a clean canvas, clear `./jetstream` first:

```bash
make clean-data   # rm -rf ./jetstream
```

Start NATS, `bus-bridge`, and the Visual Board in three terminals (or use `make run-nats`, `make run-bridge` / `make run-bridge-auth`, `make run-web`):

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

> If operators open the Board from another host in local dev mode, pass `-cors-origins "http://<board-host>:5173"`. Every `operator` entry in `-auth-file` must define a non-empty `name` for audit stamping (`approved_by` / `rejected_by`).

```bash
# Terminal 3: Visual Board
cd web && npm run dev
# Open http://127.0.0.1:5173
```

> When authentication is enabled (Docker Compose default or `-auth-file ./auth.example.json`), click the key icon in the top-right corner of the Board and enter `tok-board-operator`.

Verify bus health:

```bash
./scripts/msgbus-cli.sh health
# Expected: {"last_seq":0,"msgs":0,"nats":"connected","ok":true,"stream":"AGENTS_STREAM"}
```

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
| `trace_id` / `corr_id` | Trace / correlation | `trace_id` links an end-to-end task; `corr_id` pairs requests or deliverables with receipts and review outcomes. |

---

## 3. Manual Two-Team Walkthrough

[`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) is a zero-dependency wrapper around `curl`. Open two terminals representing **Team A (`frontend-squad`)** and **Team B (`platform-team`)**.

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

3. Open the **L2 Review Gate** tab in the Board:
   - Click **Approve & Forward** -> `bus-bridge` loads the immutable draft from `MSGBUS_REVIEWS` KV (`7d` TTL, `16 MiB` cap), claims the decision with atomic KV CAS, stamps `approved_by` and `draft_id` server-side (preserving caller `corr_id: "handoff_001"`), and publishes to `agents.inbox.platform-team.openapi_spec`.
   - Or click **Reject** with feedback -> `bus-bridge` stamps `rejected_by` and `draft_id` and routes feedback to `my_fe_agent`'s P2P inbox.
   - Decisions are irreversible and multi-replica safe; repeat actions return `409 Conflict`.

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

3. Send a cross-team receipt back to `frontend-squad` using the preserved `corr_id` (`handoff_001`), then mark `done`:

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

> Receiving teams do not need to clone this repository. Give them `MSGBUS_URL`, their `Bearer` token, and the three HTTP endpoints documented in [README.md](../README.md).

### 4.2 Automatic Pull Wakeup Daemon (`bin/bus-runner`, [ADR-0010](adr/0010-agent-wakeup-runner.md))

Run `bin/bus-runner` (built via `make build-go` or `Dockerfile` target `runner`) beside each team's agent host to wake idle agents automatically on incoming messages:

```bash
# Team inbox wakeup (dedicated non-'default' -consumer required)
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
# Per-agent P2P / L1 human reply wakeup (at most one runner per ws+agent)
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

Wrapper contract:
- **Input**: `bus-runner` pipes the pure `envelope` JSON (without `ack_token`) on `stdin` and sets `MSGBUS_EVENT_ID`, `MSGBUS_TRACE_ID`, `MSGBUS_CORR_ID`, `MSGBUS_KIND`, `MSGBUS_FROM`, and `MSGBUS_TEAM`.
- **Exit codes**:
  - `0`: success; runner appends to `-dedup-file` and sends `ack`.
  - `2` (configurable via `-deterministic-exit`): permanent failure; runner sends immediate `ack` and logs an alert to avoid burning tokens on retries.
  - Other non-zero exits or `-run-timeout`: transient failure; runner sends `nak` until `-max-retries` (clamped to server `max_deliver`).
- **Long-running tasks**: while the child runs, `bus-runner` sends `in_progress` (JetStream `+WPI`) every `-heartbeat` (`25s` default) to extend the `60s` `AckWait`. If the host crashes, JetStream redelivers after `AckWait`; completed IDs in `-dedup-file` are acked without re-running on restart.
- **Cross-team receipts (`response`)**: `-wake-kinds` defaults to `artifact,request`, so `response` messages are explicitly acked and skipped (`skipped_filter`). To wake on receipts while preserving team black-box decoupling, pass `-wake-kinds artifact,request,response` (or run a dedicated receipt consumer) and dispatch internally by `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID`.
- **Backpressure and dedup**: polling pauses while concurrency slots are full, leaving unread messages safely in JetStream. `-dedup-file` (`2048` entries default) is per-host best-effort; end-to-end delivery remains at-least-once.
- **Graceful shutdown order**: send `SIGTERM` in order `bus-runner` -> `bus-bridge` -> `nats-server`. `bus-bridge` cancels open inbox long-polls immediately via `FetchContext`.

Minimal headless `pi` agent wrapper example:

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

## 5. Visual Board Tips

- **Drag cards**: Workspace and agent cards can be repositioned freely; positions persist in `localStorage`.
- **Drill down**: Click **Inspect workspace agents →** or double-click a workspace card to inspect agents; click **← Global Topology** to return.
- **Resize panels**: Drag the left edge of the Event Stream drawer to widen it (double-click to reset to `420px`), and drag the top bar of the event detail pane vertically.
- **Filter traces**: Click any `trace:...` pill to isolate a task timeline, or click **Pending** to filter unacknowledged requests and deliveries.
- **Reset layout**: Run `localStorage.removeItem('msgbus_node_positions_v1')` in the browser console and reload.

---

## 6. Troubleshooting

- **`403 Forbidden`**: Verify `team` and `allowed_workspaces` in your auth file. Agent tokens must pass `--review` (`state: "pending_review"`) on cross-team `artifact` events and cannot spoof `from: "human*"` or pull another team's `/api/inbox`. Submitting `approved_by`, `rejected_by`, `draft_id`, or `state: "rejected"` on `POST /api/events` returns `403` for all callers (use `/api/reviews/{draftId}/approve|reject`).
- **`409 Conflict`**: The draft has already been approved or rejected; decisions are final.
- **`503 Service Unavailable`**: Check NATS connectivity and `MSGBUS_REVIEWS` KV capacity (`7d` TTL, `16 MiB` cap; fail-closed when full). Outbox entries that fail transiently during publish self-heal on the next `GET /api/reviews` or bridge startup.
- **`415 Unsupported Media Type`**: All `POST` endpoints require `Content-Type: application/json`.
- **`bus-runner` consumer error**: Team mode requires a dedicated non-`default` `-consumer`, and `-http-timeout` must exceed `-poll-wait`.
- **Board shows `reconnecting` or `HTTP 401`**: Confirm `/healthz` returns `"ok":true`. In authenticated mode, click the key icon and enter `tok-board-operator` (SSE auto-reconnects across bridge restarts; full page reloads require re-entering the token).
- **Updating auth tokens**: Edit the mounted auth file and restart `bus-bridge`. Because `bus-bridge` is stateless, restarts preserve all messages, reviews, and consumer offsets.
