<div align="center">

# Nervebus

**A lightweight NATS JetStream message bus, pull wakeup daemon, and visual handoff board for independent AI agent teams.**

[![CI](https://github.com/gucliti/nervebus/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gucliti/nervebus/actions/workflows/ci.yml)
![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)
![Node 24+](https://img.shields.io/badge/Node-24%2B-339933?logo=nodedotjs&logoColor=white)
![NATS JetStream 2.15+](https://img.shields.io/badge/NATS_JetStream-2.15%2B-27AAE1?logo=natsdotio&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

English · [中文使用指南](docs/USER_GUIDE_cn.md) · [User Guide](docs/USER_GUIDE.md) · [Architecture](docs/ARCHITECTURE.md)

[Quick Start](#quick-start) · [Architecture](#architecture) · [CLI & Pi TUI](#cli-wakeup-daemon--pi-tui) · [HTTP API](#http-api) · [Documentation](#development--documentation)

</div>

---

Independent agent teams often cannot share in-process memory, idle agents cannot wake themselves when work arrives, and cross-team deliverables need human oversight before leaving a boundary. **Nervebus** connects separate teams over plain HTTP + NATS JetStream with zero MCP setup:

| Layer | Capability | How It Works |
|---|---|---|
| **L0 — Observe** | Live topology & trace timeline | React + `@xyflow/react` Board streams `GET /api/stream` (SSE) and `GET /api/presence` (`180s` TTL memory stream). |
| **L1 — Unblock** | Human peer replies | Operators reply directly to `blocked` agents via P2P routing from the Board or `nervebus reply`. |
| **L2 — Gate** | Server-enforced outbound approval | Cross-team `artifact` deliveries require `state: "pending_review"` in auth mode; operators approve/reject atomically via `MSGBUS_REVIEWS` JetStream KV CAS. |

- **Black-box team decoupling**: Send to `to_team` (`agents.inbox.<to_team>.<topic>`) without knowing receiving agents' internal names.
- **Pull-based auto-wakeup**: `nervebus run` wraps headless agents with concurrency caps, backpressure, `+WPI` heartbeats, persistent dedup, and `$MSGBUS_REPLY_FILE` auto-replies; Pi TUI sessions get native idle wakeup via [integrations/pi/nervebus.ts](integrations/pi/nervebus.ts) and DeepSeek Harness sessions via [integrations/dsh](integrations/dsh).
- **Flexible deployment**: Run via Docker Compose (`:8080`), a self-contained static binary bundle (`:8081`, zero runtime Go/Node/Docker dependencies), or local source dev (`:5173` Vite HMR).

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

  Edge -->|"Private / Loopback (:4222)"| NATS["NATS JetStream<br/>AGENTS_STREAM · AGENTS_PRESENCE · MSGBUS_REVIEWS KV"]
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
| **Zero-LLM Demo** | End-to-end `A -> B -> A` + L1 wakeup walkthrough | `make demo-pingpong` | Ephemeral local ports | Source checkout, `make`, Go, `nats-server`, `python3` |

> **Security notice**: [auth.example.json](auth.example.json) contains public demo tokens for localhost evaluation only (`tok-frontend-agent`, `tok-platform-agent`, `tok-board-operator`). Replace it with an untracked `auth.json` (`chmod 0600`) containing unique secrets before exposing Nervebus beyond loopback.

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

> **Cloud / TLS note**: `bus-bridge` serves plain HTTP; terminate HTTPS at a reverse proxy or load balancer in front of it with buffering disabled and extended read timeouts for `/api/stream` (SSE) and `/api/inbox` (see [web/nginx.conf](web/nginx.conf) and [docs/USER_GUIDE.md](docs/USER_GUIDE.md)). Remote agents connect outbound via `MSGBUS_URL` + `MSGBUS_TOKEN` and need no inbound ports behind NAT.

### Option 2: Binary Release Bundle (No Git, Go, Node, or Docker)

Download prebuilt `linux/amd64` archives from [GitHub Releases](https://github.com/gucliti/nervebus/releases), or build locally with `VERSION=v0.1.0 make dist` (default `make dist` embeds `v<VERSION>-dev+<sha>`):
- `dist/nervebus-<version>-<os>-<arch>.tar.gz` — Hub bundle (`bin/{nats-server,bus-bridge,nervebus,sim}`, prebuilt `web/` Board served at `http://127.0.0.1:8081`, `./nervebus-up.sh`, `auth.example.json`, `hub.env.example`, `VERSION`, `README.txt`)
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

- Binary bundles default JetStream storage to `${XDG_DATA_HOME:-~/.local/share}/nervebus/jetstream` (outside the versioned folder) so stopping the Hub (`Ctrl+C`/`SIGTERM`), repointing `current`, and restarting preserves stream history, consumers, and L2 reviews.
- On shared hosts, copy [hub.env.example](hub.env.example) to `~/.config/nervebus/hub.env` (`chmod 0600`) or pass `--port-offset N` (shifts unset default ports, e.g. `1` → `4223 / 8082 / 5174`). See [docs/USER_GUIDE.md](docs/USER_GUIDE.md) for upgrade and rollback steps.

### Option 3: Local Source Development

```bash
# Install frontend deps once on a fresh clone (needed for --web Vite dev and make build-web)
(cd web && npm ci)

# Start NATS (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081) + Vite Board (http://127.0.0.1:5173)
./scripts/dev.sh --web        # or: make dev-web

# Enable team token auth (./auth.example.json); see `./scripts/dev.sh --help` for all options
./scripts/dev.sh --web --auth

# Zero-LLM end-to-end demo (A -> B -> A auto-reply + L1 dual-mode wakeup)
make demo-pingpong
```

<details>
<summary>Manual multi-terminal commands (alternative to scripts/dev.sh)</summary>

```bash
# Terminal 1: NATS JetStream (loopback only, ./jetstream store)
make run-nats

# Terminal 2: bus-bridge (--no-auth local mode; use `make run-bridge-auth` for team token isolation)
make run-bridge

# Terminal 3: Multi-team simulator (optional; pass SIM_TOKEN=tok-board-operator with run-bridge-auth)
make run-sim

# Terminal 4: Visual Board (http://127.0.0.1:5173)
cd web && npm ci && npm run dev
```

</details>

---

## CLI, Wakeup Daemon & Pi TUI

Distribute the single static `nervebus` binary (`make build-go` / `Dockerfile` target `nervebus` / `nervebus-cli-*`) to each team. Supported subcommands: `whoami`, `health`, `version`, `send`, `reply`, `state`, `leave`, `inbox`, `wait`, `ack`, and `run`.

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for binary bundle / local dev
export MSGBUS_TOKEN="tok-frontend-agent"

# Team A: inspect identity, send cross-team request, wait for reply over SSE (zero tokens), and leave
./bin/nervebus whoami
./bin/nervebus send -to-team platform-team -corr handoff_100 "Please review spec"
./bin/nervebus wait -corr handoff_100 -timeout 5m
./bin/nervebus leave "Done for today"

# Team B: pull durable inbox & reply (or run headless auto-wakeup daemon)
MSGBUS_TOKEN="tok-platform-agent" ./bin/nervebus inbox -wait 5s
MSGBUS_TOKEN="tok-platform-agent" ./bin/nervebus reply -to-team frontend-squad -corr handoff_100 "Implemented on feat/orders-v2"
MSGBUS_TOKEN="tok-platform-agent" ./bin/nervebus run -report-state -- /path/to/agent-wrapper.sh

# Dual-mode in one process: team inbox (including responses) + per-agent P2P / L1 replies
./bin/nervebus run -team frontend-squad -agent my_fe_agent -wake-kinds all -report-state -- /path/to/agent-wrapper.sh
```

- **`nervebus run` wrapper contract**: injects `MSGBUS_URL`, `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT`, `MSGBUS_FROM*`, `MSGBUS_EVENT_ID`, `MSGBUS_TRACE_ID`, `MSGBUS_CORR_ID`, `MSGBUS_ARTIFACT_TYPE`, `MSGBUS_SUMMARY`, `MSGBUS_HOP`, `MSGBUS_MAX_HOPS`, `MSGBUS_REPLY_TO_*`, `MSGBUS_REPLY_FILE`, and `MSGBUS_TOKEN` (`-no-pass-token` suppresses token forwarding; `ack_token` is never exposed). Write plain text or `{summary, payload, refs}` JSON to `$MSGBUS_REPLY_FILE` and exit `0` to send an automatic `response`.
- **Interactive Pi (v1.11+) TUI**: load the zero-dependency extension for native `triggerTurn: true` wakeup with zero copy-paste:
  ```bash
  MSGBUS_URL=http://127.0.0.1:8081 pi -e ./integrations/pi/nervebus.ts   # local / binary hub (:8081)
  # Inside Pi: /nervebus join <team> [agent] [ws] [--url http://127.0.0.1:8080]   # override for Compose (:8080)
  ```
- **DeepSeek Harness (DSH)**: install [integrations/dsh](integrations/dsh) as a Host-only local bundle (Plugins >
  Add plugin, or `plugin_manager install_bundle`). It provides the `nervebus_send` / `nervebus_reply` /
  `nervebus_state` tools, `/nervebus join|leave|send|status`, and background inbox polling that wakes idle
  sessions through `agent.followup()`. Set `MSGBUS_TEAM` (or `MSGBUS_AGENT` + `MSGBUS_WS`) in the DSH process
  environment to auto-join the first eligible top-level session, or run
  `/nervebus join <team> [agent] [ws] [--url <url>] [--consumer <name>]` in a session for additional sessions.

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

# 3. Receiving team pulls durable inbox and explicitly acks
curl -fsS 'http://127.0.0.1:8080/api/inbox?team=platform-team&max=10&wait=5s' \
  -H 'Authorization: Bearer tok-platform-agent'

curl -fsS -X POST http://127.0.0.1:8080/api/inbox/ack \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer tok-platform-agent' \
  -d '{"ack_token": "<ack_token_from_inbox_response>", "action": "ack"}'
```

</details>

---

## HTTP API

All `POST` endpoints require `Content-Type: application/json` and `Authorization: Bearer <token>` when `-auth-file` is enabled.

| Endpoint | Purpose |
|---|---|
| `POST /api/events` | Publish an envelope (`event`, `request`, `response`, or `artifact`). Cross-team agent artifacts require `state: "pending_review"`. |
| `GET /api/reviews` | List L2 review drafts and decisions backed by `MSGBUS_REVIEWS` KV. |
| `POST /api/reviews/{draftId}/approve` | Operator-only atomic CAS approval; stamps `approved_by` and forwards to target team inbox preserving `corr_id`. |
| `POST /api/reviews/{draftId}/reject` | Operator-only atomic CAS rejection; stamps `rejected_by` and routes feedback to sender P2P inbox. |
| `GET /api/inbox` | Long-poll durable JetStream inbox (`?team=<t>&consumer=<c>` or `?ws=<w>&agent=<a>`, `max`, `wait`, `auto_ack`, `deliver_new`). |
| `POST /api/inbox/ack` | Explicitly `ack`, `nak`, or extend `AckWait` with `in_progress` (`+WPI`). |
| `GET /api/stream` | SSE replay and live tail (`Last-Event-ID` / `since_seq` / `last_n`); emits `event: reset` on gap/eviction. |
| `GET /api/presence` | Ephemeral liveness snapshot (`server_ts`, `ttl_seconds`, `agents[]`) backed by `AGENTS_PRESENCE` memory stream. |
| `GET /api/consumers` · `DELETE /api/consumers/{name}` | Scoped consumer listing and operator-only durable consumer pruning (`max_per_owner=16`, `stream_max_consumers=256`). |
| `GET /api/whoami` | Inspect caller identity (`role`, `name`, `team`, `allowed_workspaces`, `default_ws`) plus bridge version and capabilities. |
| `GET /healthz` | Liveness and JetStream readiness probe (`AGENTS_STREAM`, `presence_stream`, `review_kv`, `capabilities`). |
| `GET /metrics` | Prometheus `0.0.4` metrics (operator-only in auth mode; direct loopback in `--no-auth`; blocked `404` in Nginx). |
| `GET /` · `HEAD /` | Optional built Board SPA when `-web-dir` (`BRIDGE_WEB_DIR`) or an adjacent bundle `web/` is active. |

---

## Scope & Guarantees

- **Delivery**: At-least-once within JetStream retention limits (`24h`, `10,000` messages, `64 MiB`, `MaxDeliver: 5`). Local `nervebus run` dedup (`2048` entries) is per-host best-effort.
- **L2 Review Store**: Persisted in `MSGBUS_REVIEWS` JetStream KV (`7d` TTL, `16 MiB` cap, fail-closed when full).
- **Auth Boundary**: Team isolation and the L2 gate are enforced when `bus-bridge` runs with `-auth-file` (default in Docker Compose). Cross-team `request`/`response` messages remain autonomous by design.
- **Network Isolation**: Keep `nats-server` bound to `127.0.0.1` locally or on the private Docker network unless NATS auth is separately configured (see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)).

## Development & Documentation

```bash
make check     # go vet, staticcheck, go test -race, Vitest, and Pi + DSH extension tests
make build     # static CGO_ENABLED=0 bin/bus-bridge, bin/sim & bin/nervebus + web/ build
make dist      # static Hub release tarball, standalone CLI binary, and SHA256SUMS
```

Integration tests locate `nats-server` via `NATS_SERVER_BIN`, `./bin/nats-server`, or `PATH` (skipping locally when unavailable; failing in `CI=true`).

- **Guides**: [docs/USER_GUIDE.md](docs/USER_GUIDE.md) · [docs/USER_GUIDE_cn.md](docs/USER_GUIDE_cn.md)
- **Architecture**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Agent Integration**: [skills/nervebus/SKILL.md](skills/nervebus/SKILL.md) · [integrations/pi/nervebus.ts](integrations/pi/nervebus.ts) · [integrations/dsh](integrations/dsh) · [scripts/msgbus-cli.sh](scripts/msgbus-cli.sh)

## License

MIT — see [LICENSE](LICENSE).
