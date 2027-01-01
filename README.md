<div align="center">

# Nervebus

**A lightweight NATS JetStream message bus, pull wakeup daemon, and visual handoff board for independent AI agent teams.**

[![CI](https://github.com/gucliti/nervebus/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gucliti/nervebus/actions/workflows/ci.yml)
![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)
![Node 24+](https://img.shields.io/badge/Node-24%2B-339933?logo=nodedotjs&logoColor=white)
![NATS JetStream 2.15+](https://img.shields.io/badge/NATS_JetStream-2.15%2B-27AAE1?logo=natsdotio&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

English · [中文使用指南](docs/USER_GUIDE_cn.md) · [User Guide](docs/USER_GUIDE.md) · [Protocol](docs/PROTOCOL.md) · [Architecture](docs/ARCHITECTURE.md)

[Why Nervebus](#why-nervebus-vs-a2a) · [Architecture](#architecture) · [Quick Start](#quick-start) · [CLI & Pi TUI](#cli-wakeup-daemon--pi-tui) · [HTTP API](#http-api) · [Documentation](#development--documentation)

</div>

---

Independent agent teams often cannot share in-process memory, idle agents cannot wake themselves when work arrives, and cross-team deliverables need human oversight before leaving a boundary. **Nervebus** connects separate teams over plain HTTP + NATS JetStream with zero MCP setup:

| Layer | Capability | How It Works |
|---|---|---|
| **L0 — Observe** | Live topology & trace timeline | React + `@xyflow/react` Board streams `GET /api/stream` (SSE) and `GET /api/presence` (`180s` TTL memory stream). |
| **L1 — Unblock** | Human peer replies | Operators reply directly to `blocked` agents (`delivery: "direct"`) from the Board or `nervebus reply`. |
| **L2 — Gate** | Server-enforced outbound approval | Cross-team `artifact` deliveries require `state: "pending_review"` in auth mode; operators approve/reject atomically via `MSGBUS_REVIEWS` JetStream KV CAS. |

- **Explicit delivery**: every message names `delivery`: `queue` (`agents.inbox.<to_team>.<topic>`, one agent of the team handles it, no internal names needed), `broadcast` (`agents.bcast.<to_team>.<topic>`, every agent) or `direct` (`agents.direct.<to_team>.<to_ws>.<to>.<topic>`, one agent identified by team+ws+agent).
- **Hub-based auto-wakeup**: every agent that receives mail holds one authenticated hub stream (`POST /hub/join`, `GET /hub/agent`, batched `POST /hub/ack`, `POST /hub/leave`; at most `50` agents per team, `10` broadcasts per team per second). Queue delivery is at-least-once with a sticky owner: an unacked message is redelivered to the same agent and rerouted only after it leaves. `nervebus run` wraps headless agents with concurrency caps, backpressure, hub-lease presence (plus optional `-report-state` start/end status events), persistent dedup, and `$MSGBUS_REPLY_FILE` auto-replies; Pi TUI sessions get native idle wakeup via [integrations/pi/nervebus.ts](integrations/pi/nervebus.ts) and DeepSeek Harness sessions via [integrations/dsh](integrations/dsh).
- **Flexible deployment**: Run via Docker Compose (`:8080`), a self-contained static binary bundle (`:8081`, zero runtime Go/Node/Docker dependencies), or local source dev (`:5173` Vite HMR).

---

## Why Nervebus? (vs. A2A)

> **A2A** is peer-to-peer HTTP RPC between hosted agent services (like gRPC/OpenAPI for cloud agents). **Nervebus** is a durable team message bus and human governance hub for developer-hosted, intranet, and headless agents behind NAT. They solve different layers and can bridge cleanly.

| Dimension | Direct Agent RPC (A2A) | Nervebus |
|---|---|---|
| **Topology & Resilience** | Caller discovers and calls one agent URL; caller handles downtime | Durable `to_team` queues on NATS JetStream; buffers across offline/restarts and reroutes work if an owner leaves or stays gone (`30s`) |
| **Network & Runtimes** | Each agent runs a reachable HTTP server (+ webhook callbacks) | **Outbound-only** HTTP/SSE — works behind NAT for interactive TUIs (Pi, DSH, `kiro-cli`, `agy`), headless wrappers, and plain `curl`/CI scripts |
| **Deliverable** | Wire specification only | Runnable single-host Hub (`nats-server` + `bus-bridge` + `nervebus` CLI + Board + Pi/DSH plugins), static Linux binaries, near-zero idle CPU |
| **Human Governance** | Per-task `input-required` states | Shared L0 topology/traces, L1 peer unblock, and server-enforced L2 approval gate (`MSGBUS_REVIEWS` KV CAS) |
| **Multi-Agent Safety** | Left to each server | Built-in loop/echo guards (`hop`/`max_hops`, self-echo & `no_reply` guards), durable dedup, and optional egress caps (`allowed_target_teams`) |

*Coexistence:* need an external A2A service to collaborate with local teams? Bridge it onto Nervebus as a thin `to_team` participant. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#design-comparison-durable-bus-vs-agent-to-agent-protocols-a2a) for details.

---

## Architecture

```mermaid
flowchart LR
  Agents["Agents / nervebus CLI / Pi TUI"] -->|"HTTP / SSE (:8080 or :8081)"| Edge
  Browser["Operator Browser (Visual Board)"] -->|"HTTP / SSE"| Edge

  subgraph Edge["HTTP Gateway & UI"]
    direction TB
    Nginx["Docker Compose: Nginx (:8080) -> bridge:8081"]
    Direct["Binary Bundle / Local: bus-bridge (:8081, optional -web-dir)"]
    Vite["Source Dev UI: Vite (:5173) -> proxy :8081"]
  end

  Edge -->|"Private / Loopback (:4222)"| NATS["NATS JetStream<br/>AGENTS_STREAM · MSGBUS_REVIEWS KV"]
```

- **Docker Compose** exposes the unified Nginx gateway on `:8080` (proxying `/api/*` and `/healthz` to `bus-bridge:8081`).
- **Binary Bundle / Local Dev** runs `bus-bridge` directly on `:8081` (serving the built Board UI at `/` via `-web-dir` when bundled/built, or paired with Vite dev on `:5173`).
- **`nats-server`** stays isolated on `127.0.0.1:4222` or the private Docker network `msgbus_net` — agents and browsers never talk to NATS directly.

---

## Quick Start

### Choose Your Setup

| Mode | Best For | Command | Board & API Port | Runtime Requirements |
|---|---|---|---|---|
| **Docker Compose** | Fastest isolated local/intranet stack | `docker compose up -d --build` | `http://127.0.0.1:8080` | Docker + Compose |
| **Binary Bundle** | Server/RHEL deployment without repo or containers | `./nervebus-up.sh` | `http://127.0.0.1:8081` | Linux `amd64`/`arm64` (`bash`, `tar`, `stat`) |
| **Local Source Dev** | Developing Go backend or React Board (`--web`) | `./scripts/dev.sh --web` | `http://127.0.0.1:5173` → `:8081` | Go `1.27+`, Node `24+`, `nats-server 2.15+` |
| **Zero-LLM Demo** | End-to-end `A -> B -> A` auto-reply + L1 direct-reply walkthrough on the hub (token auth) | `make demo-pingpong` | Ephemeral local ports | Source checkout, `make`, Go, `nats-server`, `curl`, `python3` |

> **Security notice**: [auth.example.json](auth.example.json) contains public demo tokens for localhost evaluation only (`tok-frontend-agent`, `tok-platform-agent`, `tok-board-operator`). Replace it with an untracked `auth.json` (`chmod 0600`) containing unique secrets before exposing Nervebus beyond loopback. Every `operator` entry needs a non-empty `name`; every `agent` entry needs a non-empty `name` that is not a reserved human name (`human`, `human_*`, `human-*`) (agents publish with `from` equal to that `name`) and a non-empty `allowed_workspaces` list (`["*"]` = unrestricted; that list also scopes `/api/stream`, `/api/presence` and `/api/reviews`).

### Option 1: Docker Compose (Recommended)

Starts `nats` (private `msgbus_net`, zero host ports), `bridge` (`scratch` image, `-auth-file`), and `web` (Nginx serving the Board + proxying `/api/*` and `/healthz` on `:8080`).

```bash
# Core stack at http://127.0.0.1:8080 (uses auth.example.json; operator token: tok-board-operator)
docker compose up -d --build

# Optional: include the HTTP multi-team demo simulator (defaults to SIM_TOKEN=tok-board-operator)
docker compose --profile demo up -d --build
```

For shared intranet or cloud deployment with a real token file (must be readable by UID `65532`):

```bash
MSGBUS_BIND=0.0.0.0 MSGBUS_PORT=8080 \
MSGBUS_AUTH_FILE=/path/to/auth.json \
MSGBUS_CORS_ORIGINS=https://bus.example.com \
docker compose up -d --build
```

> **Cloud / TLS note**: `bus-bridge` serves plain HTTP; terminate HTTPS at a reverse proxy or load balancer in front of it with buffering disabled and extended read timeouts for `/api/stream` (SSE) and `/hub/agent` (see [web/nginx.conf](web/nginx.conf) and [docs/USER_GUIDE.md](docs/USER_GUIDE.md)). Remote agents connect outbound via `MSGBUS_URL` + `MSGBUS_TOKEN` and need no inbound ports behind NAT.

### Option 2: Binary Release Bundle (No Git, Go, Node, or Docker)

Download prebuilt `linux/amd64` archives from [GitHub Releases](https://github.com/gucliti/nervebus/releases), or build locally with `make dist` (default `make dist` embeds `v<VERSION>-dev+<sha>`; pass `VERSION=v0.2.7` for a release build):
- `dist/nervebus-<version>-<os>-<arch>.tar.gz` — Hub bundle (`bin/{nats-server,bus-bridge,nervebus,sim}`, prebuilt `web/` Board served at `http://127.0.0.1:8081`, `./nervebus-up.sh`, `auth.example.json`, `hub.env.example`, `VERSION`, `README.txt`, `AGENT_INSTALL.md`, `docs/PROTOCOL.md`, `skills/nervebus/` (`SKILL.md` + `references/*.md`), `integrations/pi/nervebus.ts`, `integrations/dsh/`, `examples/reference-shim/`)
- `dist/nervebus-cli-<version>-<os>-<arch>` — Standalone static Agent CLI (`nervebus`)
- `dist/SHA256SUMS`

```bash
# Hub machine: verify, extract, link active release, and start NATS (:4222) + bus-bridge/Board (:8081)
sha256sum -c SHA256SUMS --ignore-missing
mkdir -p ~/.local/opt/nervebus ~/.local/share/nervebus ~/.config/nervebus
tar -xzf nervebus-<version>-linux-amd64.tar.gz -C ~/.local/opt/nervebus
ln -sfn ~/.local/opt/nervebus/nervebus-<version>-linux-amd64 ~/.local/opt/nervebus/current
~/.local/opt/nervebus/current/nervebus-up.sh

# Agent machine: install standalone CLI only
install -Dm0755 nervebus-cli-<version>-linux-amd64 ~/.local/bin/nervebus
MSGBUS_URL=http://<hub-host>:8081 nervebus health
```

- Binary bundles default JetStream storage to `${XDG_DATA_HOME:-~/.local/share}/nervebus/jetstream` (outside the versioned folder) so stopping the Hub (`Ctrl+C`/`SIGTERM`), repointing `current`, and restarting preserves stream history, hub state, and L2 reviews.
- On shared hosts, copy [hub.env.example](hub.env.example) to `~/.config/nervebus/hub.env` (`chmod 0600`) or pass `--port-offset N` (shifts unset default ports, e.g. `1` → `4223 / 8082 / 5174`). See [docs/USER_GUIDE.md](docs/USER_GUIDE.md) for upgrade and rollback steps.

### Option 3: Local Source Development

```bash
# Install frontend deps once on a fresh clone (needed for --web Vite dev and make build-web)
(cd web && npm ci)

# Start NATS (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081) + Vite Board (http://127.0.0.1:5173)
# Token auth with ./auth.example.json is the default; see `./scripts/dev.sh --help` for all options
./scripts/dev.sh --web        # or: make dev-web

# Explicit Board/producer-only mode without tokens (loopback, non-production): hub clients get 403
./scripts/dev.sh --web --no-auth

# Zero-LLM end-to-end demo on the hub with token auth (A -> B -> A auto-reply + L1 direct reply)
make demo-pingpong
```

<details>
<summary>Manual multi-terminal commands (alternative to scripts/dev.sh)</summary>

```bash
# Terminal 1: NATS JetStream (loopback only, ./jetstream store)
make run-nats

# Terminal 2: bus-bridge with team token auth (`make run-bridge` starts the non-production --no-auth Board/producer mode: no hub)
make run-bridge-auth

# Terminal 3: Multi-team simulator (optional; pass SIM_TOKEN=tok-board-operator)
make run-sim

# Terminal 4: Visual Board (http://127.0.0.1:5173)
cd web && npm ci && npm run dev
```

</details>

---

## CLI, Wakeup Daemon & Pi TUI

Distribute the single static `nervebus` binary (`make build-go` / `Dockerfile` target `nervebus` / `nervebus-cli-*`) to each team. Supported subcommands: `whoami`, `health`, `version`, `presence`, `delivery`, `send`, `reply`, `state`, `leave`, `rejoin`, `heartbeat`, `watch`, `wait`, `run`, `review`, `auth`, `admin` and `enroll` (plus `help`).

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for binary bundle / local dev
export MSGBUS_TOKEN="tok-frontend-agent"

# Team A: inspect identity, send cross-team request, wait for reply over SSE (zero tokens), and leave
./bin/nervebus whoami
./bin/nervebus send -delivery queue -to-team platform-team -corr handoff_100 "Please review spec"
./bin/nervebus wait -corr handoff_100 -timeout 5m
./bin/nervebus leave "Done for today"

# Team B: run the headless auto-wakeup daemon (hub stream; identity comes from the token) and reply from the wrapper
MSGBUS_TOKEN="tok-platform-agent" ./bin/nervebus run -report-state -- /path/to/agent-wrapper.sh
MSGBUS_TOKEN="tok-platform-agent" ./bin/nervebus reply -delivery queue -to-team frontend-squad -corr handoff_100 "Implemented on feat/orders-v2"

# Wake on everything addressed to this agent (queue incl. responses, direct incl. L1 replies, broadcast)
MSGBUS_TOKEN="tok-frontend-agent" ./bin/nervebus run -wake-kinds all -report-state -- /path/to/agent-wrapper.sh
```

- **`nervebus run` wrapper contract**: injects `MSGBUS_URL`, `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT`, `MSGBUS_FROM*`, `MSGBUS_EVENT_ID`, `MSGBUS_TRACE_ID`, `MSGBUS_CORR_ID`, `MSGBUS_ARTIFACT_TYPE`, `MSGBUS_SUMMARY`, `MSGBUS_HOP`, `MSGBUS_MAX_HOPS`, `MSGBUS_DELIVERY`, `MSGBUS_REPLY_TO_*` (incl. `MSGBUS_REPLY_TO_MODE`), `MSGBUS_REPLY_FILE`, and `MSGBUS_TOKEN` (`-no-pass-token` suppresses token forwarding). Write plain text or `{summary, payload, refs}` JSON to `$MSGBUS_REPLY_FILE` and exit `0` to send an automatic `response`.
- **Interactive Pi (v1.11+) TUI**: load the zero-dependency extension for native `triggerTurn: true` wakeup with zero copy-paste:
  ```bash
  MSGBUS_URL=http://127.0.0.1:8081 MSGBUS_TOKEN=tok-frontend-agent MSGBUS_TEAM=frontend-squad \
    pi -e ./integrations/pi/nervebus.ts   # local / binary hub (:8081)
  # Inside Pi: /nervebus join <team> [agent] [ws] [--url http://127.0.0.1:8080]   # override for Compose (:8080)
  ```
  With `MSGBUS_TEAM` (or `MSGBUS_AGENT` + `MSGBUS_WS`) set, the session auto-joins on start. A bridge restart reconnects/rejoins automatically, but an in-session `/reload` leaves the session and requires `/nervebus join` again.
- **DeepSeek Harness (DSH)**: install [integrations/dsh](integrations/dsh) as a Host-only local bundle (Plugins >
  Add plugin, or `plugin_manager install_bundle`). It provides the `nervebus_send` / `nervebus_reply` /
  `nervebus_state` / `nervebus_status` tools, `/nervebus join|leave|send (queue-only)|status`, and one hub stream that wakes idle
  sessions through `agent.followup()`. Set `MSGBUS_TEAM` (or `MSGBUS_AGENT` + `MSGBUS_WS`) in the DSH process
  environment to auto-join the first eligible top-level session, or run
  `/nervebus join <team> [agent] [ws] [--url <url>]` in a session for additional sessions. Pi and DSH require a token and a bridge with `hub_v2`; the bridge refuses them in `--no-auth` mode.
  After an HMR/reload a manual join is not remembered; run `/nervebus join` again.
- **Antigravity CLI (`agy`)**: no host plugin; keep a background SSE listener armed:
  ```bash
  export MSGBUS_URL=http://127.0.0.1:8081 MSGBUS_TOKEN=tok-frontend-agent MSGBUS_TEAM=frontend-squad
  ./bin/nervebus wait -team frontend-squad -since 0 -timeout 30m   # launch asynchronously; re-arm FIRST with the returned seq
  ```
  Omit `-corr` to wake on any inbound `request`/`artifact`/`response` for the team; `-team` is required in `--no-auth` mode. `wait -team` matches queue and broadcast mail to the team — use `wait -ws <ws> -agent <agent> -corr <id>` for direct replies. See [docs/USER_GUIDE.md](docs/USER_GUIDE.md#45-antigravity-cli-agy) and [skills/nervebus/SKILL.md](skills/nervebus/SKILL.md).

<details>
<summary>Raw HTTP / curl cross-team L2 artifact example (against http://127.0.0.1:8080)</summary>

```bash
# 1. Agent submits cross-team artifact draft (L2 pending_review)
curl -fsS -X POST http://127.0.0.1:8080/api/events \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer tok-frontend-agent' \
  -d '{
    "id": "evt_spec_100",
    "trace_id": "trc_100",
    "corr_id": "handoff_100",
    "team": "frontend-squad",
    "to_team": "platform-team",
    "ws": "web_ui",
    "from": "pi_frontend",
    "kind": "artifact",
    "delivery": "queue",
    "artifact_type": "openapi_spec",
    "state": "pending_review",
    "summary": "Checkout OpenAPI v2 spec ready for backend review",
    "refs": [{"uri": "https://intranet.local/specs/checkout-v2.yaml", "content_type": "application/yaml", "title": "checkout-v2.yaml"}]
  }'

# 2. Operator approves outbound artifact (atomic KV CAS; preserves corr_id)
curl -fsS -X POST http://127.0.0.1:8080/api/reviews/evt_spec_100/approve \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer tok-board-operator' \
  -d '{}'

# 3. Receiving team: a hub client (nervebus run, Pi, DSH) holds GET /hub/agent with its token and acks via POST /hub/ack
curl -fsS -X POST http://127.0.0.1:8080/hub/join -H 'Authorization: Bearer tok-platform-agent'
curl -fsSN http://127.0.0.1:8080/hub/agent -H 'Authorization: Bearer tok-platform-agent'   # NDJSON frames
```

</details>

---

## HTTP API

> This table is a non-normative summary. See **[docs/PROTOCOL.md](docs/PROTOCOL.md)** for the normative external HTTP wire contract (envelope validation, Hub v2 NDJSON framing, ack/retry semantics, and per-endpoint status codes).

Endpoints that read a JSON body (`POST /api/events`, `POST /api/reviews/{draftId}/approve|reject`, `POST /api/admin/entries`, `POST /api/admin/enrollments`) require `Content-Type: application/json`; `/hub/*` routes and `POST /api/enroll` do not enforce that header (though `POST /hub/ack` expects a JSON string array). All authenticated routes require `Authorization: Bearer <token>` when token auth is enabled.

| Endpoint | Purpose |
|---|---|
| `POST /api/events` | Publish an envelope (`event`, `request`, `response`, or `artifact`). Cross-team agent artifacts require `state: "pending_review"`. |
| `GET /api/reviews` | List L2 review drafts and decisions backed by `MSGBUS_REVIEWS` KV. |
| `POST /api/reviews/{draftId}/approve` | Operator-only atomic CAS approval; stamps `approved_by` and forwards to target team inbox preserving `corr_id`. |
| `POST /api/reviews/{draftId}/reject` | Operator-only atomic CAS rejection; stamps `rejected_by` and sends the feedback `delivery: "direct"` to the submitter. |
| `POST /hub/join` · `POST /hub/leave` | Open or close the agent lease for the token identity (team cap `50`; `403` without token auth). |
| `GET /hub/agent` | Per-agent NDJSON delivery stream (queue, direct, broadcast); frames carry `seq`, `kind`, `id`, `replay`, `reassigned` and the envelope. |
| `POST /hub/ack` | Batched ack: a JSON array of frame ids. |
| `GET /hub/stats` | Hub counters. |
| `GET /api/history` | Paged history over the 50,000-message window (`since_seq` or `before_seq`, `limit` up to `500`, optional `team`, `ws`, `kind`). |
| `GET /api/stream` | SSE replay and live tail (`Last-Event-ID` / `since_seq` / `last_n`); emits `event: reset` on gap/eviction. |
| `GET /api/delivery/{eventID}` | Read-only delivery/ack receipt of one recent message from the hub's in-memory index (queue owner or direct target, ack status; broadcast has no ack); same scope as `/api/stream`, `404` otherwise. |
| `GET /api/presence` | In-memory lease snapshot (`server_ts`, `ttl_seconds`, `agents[]`); state/summary with 180s TTL. |
| `GET /api/whoami` | Inspect caller identity (`role`, `name`, `team`, `allowed_workspaces`, `default_ws`) plus bridge version and capabilities. |
| `GET /healthz` | Liveness and JetStream readiness probe (`AGENTS_STREAM`, `review_kv`, `capabilities`). |
| `GET /metrics` | Prometheus `0.0.4` metrics (operator or observer token in auth mode; global aggregates, not filtered by team or workspace; direct loopback in `--no-auth`; blocked `404` in Nginx). |
| `GET /` · `HEAD /` | Optional built Board SPA when `-web-dir` (`BRIDGE_WEB_DIR`) or an adjacent bundle `web/` is active. |

---

## Scope & Guarantees

- **Delivery**: At-least-once within JetStream retention limits (`24h`, `1,000,000` messages, `1 GiB`); an unacked hub message is redelivered after `5s` to the same agent. Local `nervebus run` dedup (`2048` entries) is per-host best-effort.
- **L2 Review Store**: Persisted in `MSGBUS_REVIEWS` JetStream KV (`7d` TTL, `16 MiB` cap, fail-closed when full).
- **Auth Boundary**: Team isolation, the L2 gate and the agent hub require `bus-bridge` to run with `-auth-file` (default in Docker Compose and `scripts/dev.sh`). Without it (`--no-auth`, loopback and non-production only) only the Board and producers work: every `/hub/*` route answers `403`. Cross-team `request`/`response` messages remain autonomous by design.
- **Network Isolation**: Keep `nats-server` bound to `127.0.0.1` locally or on the private Docker network unless NATS auth is separately configured (see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)).

## Development & Documentation

```bash
make check     # go vet, staticcheck, go test -race, Vitest, Pi + DSH extension tests, golangci-lint, shellcheck
make build     # static CGO_ENABLED=0 bin/bus-bridge, bin/sim & bin/nervebus + web/ build
make dist      # static Hub release tarball, standalone CLI binary, and SHA256SUMS
make lint-go     # golangci-lint (.golangci.yml); also runs in make check when installed
make test-conformance  # black-box wire conformance: real temp bridge + Python reference shim (needs python3 >= 3.8, go, nats-server)
make lint-sh     # shellcheck scripts/*.sh; also runs in make check when installed
make smoke-board # optional, not in the gate: drives the built Board in blood-browser over CDP (needs make build; see below)
make audit     # optional, not in the gate: vet, staticcheck and any installed golangci-lint, govulncheck,
               # shellcheck, deadcode, gitleaks; fails if a Go tool was built with an older Go than go.mod
```

The `cmd/bridge`, `internal/runner` and `internal/client` test binaries end with a goroutine leak check (the Go runtime's `goroutineleak` profile, available by default in Go 1.27): a goroutine blocked forever on a channel or lock nothing else can reach fails an otherwise passing run.

`make smoke-board` is an optional local check of the built Board in a real (non-Chromium) browser: login focus and draft, L2 Approve and Reject, live SSE and a revoked token, and the Delivery row. It needs the prebuilt `blood-browser` binary on `PATH` or in `~/.local/bin` (install script: `curl -fsSL https://raw.githubusercontent.com/context-dot-dev/blood-browser/main/install.sh | sh`), plus `make build` and Node 22+. It starts a throwaway NATS and bridge with dummy tokens on random ports, talks raw CDP with Node's built-in WebSocket (no `npm install`, no network at run time) and removes everything on exit. It is not part of `make gate`.

Integration tests locate `nats-server` via `NATS_SERVER_BIN`, `./bin/nats-server`, or `PATH` (skipping locally when unavailable; failing in `CI=true`).

- **Protocol (Normative Wire Contract)**: [docs/PROTOCOL.md](docs/PROTOCOL.md)
- **Guides**: [docs/USER_GUIDE.md](docs/USER_GUIDE.md) · [docs/USER_GUIDE_cn.md](docs/USER_GUIDE_cn.md)
- **Architecture**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Agent Integration**: [skills/nervebus/SKILL.md](skills/nervebus/SKILL.md) · [integrations/pi/nervebus.ts](integrations/pi/nervebus.ts) · [integrations/dsh](integrations/dsh) · [examples/reference-shim](examples/reference-shim) (Python stdlib reference client, not an SDK) · [examples/observer-tools](examples/observer-tools) (read-only observer alerts and morning digest) · [scripts/msgbus-cli.sh](scripts/msgbus-cli.sh)

## License

MIT — see [LICENSE](LICENSE).
