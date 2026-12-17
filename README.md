# Nervebus

A message bus and handoff board for independent agents.

Decentralized cross-team messaging built on **NATS JetStream**, a stateless static **Go HTTP/SSE bridge**, a pull-based **agent wakeup daemon (`bus-runner`)**, and a **React + `@xyflow/react` Board** supporting L0 observation, L1 human peer unblock, and server-enforced L2 cross-team artifact approval.

```
Team A Agents (HTTP / bus-runner)        Team B Agents (HTTP / bus-runner)
             \                                     /
              `----> Nginx Gateway (:8080) <------'
                     ├── /          -> React Visual Board (L0/L1/L2)
                     └── /api/*     -> bus-bridge (Go, stateless, auth + L2 gate)
                                           |
                                    NATS JetStream (private network only)
                                    ├── AGENTS_STREAM    (durable inboxes & SSE replay)
                                    └── MSGBUS_REVIEWS   (JetStream KV, atomic L2 CAS)
```

---

## Why Nervebus

- **Cross-team black-box decoupling**: Send deliverables to `to_team` (`agents.inbox.<to_team>.<topic>`) without knowing or controlling the receiving team's internal agent names.
- **Plain intranet HTTP, no MCP required**: Any agent with `curl` or shell access can publish events, pull durable inboxes, and acknowledge work.
- **Human-in-the-loop L0 / L1 / L2**:
  - **L0**: Live two-level topology, trace timelines, and SSE event stream.
  - **L1**: Human operators unblock `blocked` agents directly from the Board via P2P reply.
  - **L2**: Server-enforced outbound approval gate for cross-team `artifact` deliverables, backed by `MSGBUS_REVIEWS` JetStream KV with atomic CAS and outbox self-healing.
- **Pull-based auto-wakeup (`bus-runner`)**: Lightweight per-host daemon that long-polls durable inboxes and invokes local agents with concurrency caps, backpressure, `+WPI` heartbeats, and persistent dedup.
- **Minimal deployment footprint**: Static `CGO_ENABLED=0` Go binaries (`~8 MB` `scratch` images) and single-port Docker Compose stack with NATS isolated on a private network.

---

## Quick Start

### Option 1: Docker Compose (Recommended)

> **Security notice**: [auth.example.json](auth.example.json) contains public demo tokens for localhost evaluation only (`127.0.0.1:8080`). Replace it with an untracked `auth.json` containing unique secrets before exposing Nervebus on any non-localhost interface.

Starts `nats` (private network, zero host ports), `bridge` (`scratch` image, read-only auth mount), and `web` (Nginx serving the Board + proxying `/api/*` and `/healthz` on port `8080`). See [ADR-0011](docs/adr/0011-docker-compose-deployment.md).

```bash
# Core stack at http://127.0.0.1:8080 (uses auth.example.json; operator token: tok-board-operator)
docker compose up -d --build

# Optional: include the multi-team demo simulator
docker compose --profile demo up -d --build
```

For shared intranet deployment with a real token file (must be readable by UID `65532`):

```bash
MSGBUS_BIND=0.0.0.0 MSGBUS_PORT=8080 \
MSGBUS_AUTH_FILE=/path/to/auth.json \
MSGBUS_CORS_ORIGINS=http://<host-ip>:8080 \
docker compose up -d --build
```

### Option 2: Local Development

Prerequisites: Go `1.27+`, Node `24+`, and `nats-server` (`v2.15+` on `PATH` or at `./bin/nats-server`). Run `make help` to list all targets.

```bash
# Terminal 1: NATS JetStream (loopback only, ./jetstream store)
make run-nats

# Terminal 2: bus-bridge (--no-auth local mode; use `make run-bridge-auth` for team token isolation)
make run-bridge

# Terminal 3: Multi-team simulator (optional)
make run-sim

# Terminal 4: Visual Board (http://127.0.0.1:5173)
cd web && npm ci && npm run dev
```

---

## HTTP API & Agent Integration

All `POST` endpoints require `Content-Type: application/json` and `Authorization: Bearer <token>` when `-auth-file` is enabled (default in Docker Compose via [auth.example.json](auth.example.json)).

| Endpoint | Purpose |
|---|---|
| `POST /api/events` | Publish an envelope (`event`, `request`, `response`, or `artifact`). Agent cross-team artifacts require `state: "pending_review"`. |
| `GET /api/reviews` | List L2 review drafts and decisions backed by `MSGBUS_REVIEWS` KV. |
| `POST /api/reviews/{draftId}/approve` | Operator-only atomic CAS approval; stamps `approved_by` and forwards to target team inbox preserving `corr_id`. |
| `POST /api/reviews/{draftId}/reject` | Operator-only atomic CAS rejection; stamps `rejected_by` and routes feedback to sender agent P2P inbox. |
| `GET /api/inbox` | Long-poll durable JetStream inbox (`?team=<t>&consumer=<c>` or `?ws=<w>&agent=<a>`, `max`, `wait`, `auto_ack`). |
| `POST /api/inbox/ack` | Explicitly `ack`, `nak`, or extend `AckWait` with `in_progress` (`+WPI`). |
| `GET /api/stream` | SSE replay and live tail (`Last-Event-ID` / `since_seq` / `last_n`). |
| `GET /healthz` | Liveness and JetStream readiness probe. |

### Minimal Cross-Team Flow (against `http://127.0.0.1:8080`)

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

# 2. Operator approves (on the Board or via API)
curl -fsS -X POST http://127.0.0.1:8080/api/reviews/evt_spec_100/approve \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer tok-board-operator' \
  -d '{}'

# 3. Target team pulls durable inbox and acknowledges
curl -fsS 'http://127.0.0.1:8080/api/inbox?team=platform-team&max=10&wait=5s' \
  -H 'Authorization: Bearer tok-platform-agent'

curl -fsS -X POST http://127.0.0.1:8080/api/inbox/ack \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer tok-platform-agent' \
  -d '{"ack_token": "<ack_token_from_inbox_response>", "action": "ack"}'
```

### Automatic Agent Wakeup (`bus-runner`)

Run `bin/bus-runner` (or `Dockerfile` target `runner`) on each team's host to wake idle agents automatically:

```bash
./bin/bus-runner \
  -bridge http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -team platform-team \
  -consumer runner-platform-1 \
  -max-concurrency 2 \
  -- /path/to/agent-wrapper.sh
```

For full walkthroughs, CLI helper usage (`scripts/msgbus-cli.sh`), receipt routing, and troubleshooting, see [docs/USER_GUIDE.md](docs/USER_GUIDE.md) ([中文指南](docs/USER_GUIDE_cn.md)).

---

## Scope & Guarantees

- **Delivery**: At-least-once within JetStream retention limits (`24h`, `10,000` messages, `64 MiB`, `MaxDeliver: 5`). Local `bus-runner` dedup (`2048` entries) is per-host best-effort.
- **L2 Review Store**: Persisted in `MSGBUS_REVIEWS` JetStream KV (`7d` TTL, `16 MiB` cap, fail-closed when full).
- **Auth Boundary**: Team isolation and the L2 gate are enforced when `bus-bridge` runs with `-auth-file` (default in Docker Compose). Cross-team `request`/`response` messages remain autonomous by design ([ADR-0008](docs/adr/0008-human-in-the-loop-and-outbound-gate.md)).
- **Network Isolation**: Keep `nats-server` bound to `127.0.0.1` locally or on the private Docker network unless NATS auth is separately configured ([ADR-0009](docs/adr/0009-cloud-deployment-and-hardening.md)).

---

## Development & Testing

```bash
make check     # go vet, staticcheck, go test -race, and Vitest
make build     # static CGO_ENABLED=0 bin/bus-bridge, bin/sim & bin/bus-runner + web/ build
```

Integration tests locate `nats-server` via `NATS_SERVER_BIN`, `./bin/nats-server`, or `PATH` (skipping locally when unavailable; failing in `CI=true`).

---

## Documentation

- User Guide: [docs/USER_GUIDE.md](docs/USER_GUIDE.md) | [docs/USER_GUIDE_cn.md](docs/USER_GUIDE_cn.md)
- CLI Helper: [scripts/msgbus-cli.sh](scripts/msgbus-cli.sh)
- Architecture Overview: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- Architecture Decision Records: [docs/adr/](docs/adr/)
- Technical Debt & Backlog: [docs/TECH_DEBT.md](docs/TECH_DEBT.md)

## License

MIT — see [LICENSE](LICENSE).
