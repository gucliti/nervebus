# Nervebus Architecture Overview

A self-contained technical reference for Nervebus: NATS JetStream persistence, the stateless Go HTTP/SSE bridge, the static `nervebus` CLI/runner, Pi integration, and the React Visual Board.

## Topology

```
┌─────────────────────────────────  NATS Server (JetStream)  ─────────────────────────────────┐
│ stream AGENTS_STREAM    subjects agents.>    FileStorage   24h / 10k msgs / 64MiB / DupWin 5m │
│ stream AGENTS_PRESENCE  subjects presence.>  MemoryStorage 180s / MaxMsgsPerSubject=1 / 16MiB │
│ kv     MSGBUS_REVIEWS   review drafts/decisions            TTL 7d / 16MiB                     │
└─────────────────────────────────────────────────────────▲─────────────────┬─────────────────┘
                                                          │ validated       │ OrderedConsumer (SSE / presence)
                                                          │ NATS / KV ops   │ + durable pull consumers (Inbox)
┌──────────────────┐                                 ┌────┴─────────────────▼───┐
│  cmd/sim         ├──POST /api/events──────────────►│  bus-bridge (Go)         │
│  (HTTP client)   │                                 │  stdlib + jetstream      │
├──────────────────┤  POST /api/events               │  (+ optional -web-dir)   │
│ Pi Extension /   │  GET /api/inbox, POST /inbox/ack│                          │
│ nervebus CLI/run │◄───────────────────────────────►└────────────┬─────────────┘
└──────────────────┘                                              │ SSE GET /api/stream + /api/presence
                                                                  │ HTTP POST /api/events, /api/reviews/*
                                                            ┌─────▼───────────────┐
                                                            │  React + Vite + TS  │
                                                            │  Board (L0/L1/L2)   │
                                                            │  @xyflow/react      │
                                                            │  Tailwind v4        │
                                                            └─────────────────────┘
```

## Components

| Component | Role | State |
|---|---|---|
| `nats-server` | JetStream bus, durable log, 5m `Nats-Msg-Id` dedup, durable team/agent pull consumers (`MaxDeliver: 5`), ephemeral `AGENTS_PRESENCE`, and `MSGBUS_REVIEWS` KV bucket (`7d` TTL, `16 MiB` cap) | File storage under `NATS_STORE_DIR` (`./jetstream` in repo dev; `~/.local/share/nervebus/jetstream` in bundles) |
| `internal/bus` | Shared Go `Envelope` schema, token validation, 5-level subject routing, protocol/schema constants, and idempotent stream/KV bootstrap | None |
| `internal/api` | Shared wire DTOs (`ErrorResponse`, `PublishResponse`, `WhoAmIResponse`, `HealthResponse`, `SSEEnvelope`, presence/review types) | None |
| `internal/client` | Shared HTTP client (`WhoAmI`, `PublishEvent`, `PullInbox`, `Ack`, `Health`) with Bearer token file hot-reload on `401` | None |
| `cmd/bridge` → `bin/bus-bridge` | HTTP pre-bind before NATS connect; validation & ingest (`POST /api/events`), SSE replay/tail (`GET /api/stream`), ephemeral presence (`GET /api/presence`), durable HTTP inbox (`GET /api/inbox`, `POST /api/inbox/ack`), consumer ops (`GET/DELETE /api/consumers`), KV-backed atomic L2 reviews (`GET /api/reviews`, `POST /api/reviews/{draftId}/approve\|reject`), team token auth, `/healthz`, Prometheus `/metrics`, CORS allowlist, and optional `-web-dir` static UI hosting (`os.OpenRoot`) | **Ephemeral caches only** (`2s` reviews, `5s` presence gen-guarded snapshots; JetStream holds all authoritative state) |
| `cmd/nervebus` → `bin/nervebus` | Unified static CLI and pull daemon (`whoami`, `health`, `version`, `send`, `reply`, `state`, `leave`, `inbox`, SSE `wait`, `ack`, `run`) with concurrency caps, backpressure, persistent dedup, and `+WPI` heartbeats | Local dedup file (`runner-dedup.jsonl`) |
| `cmd/sim` → `bin/sim` | Multi-team traffic simulator publishing via `internal/client` (`/healthz` + `WhoAmI` operator check, `POST /api/events`) | None |
| `integrations/pi/nervebus.ts` | Single-file zero-dependency Pi TUI extension with `/nervebus join\|send\|status\|leave`, native `triggerTurn` idle wakeup, fast SSE rejoin, and `protocol_version` checks | Bounded in-memory `seenIds` dedup |
| `integrations/dsh/index.js` | Host-only DeepSeek Harness bundle: `nervebus_send`/`reply`/`state` tools, `/nervebus join\|leave\|send\|status`, per-session inbox long-polling and `agent.followup()` wakeup | Per-session in-memory connection and dedup |
| `web/` | Visual Board: two-level topology, Trace/Inspector drawer (L0), peer reply/unblock (L1), outbound review gate (L2), served via Vite dev (`--web`), Nginx (`compose.yaml`), or `bus-bridge -web-dir` | In-memory reducer (node layout in `localStorage`) |
| `scripts/dev.sh` & `scripts/dist.sh` | Hub launcher (strict `hub.env` config, `--port-offset`, conflict detection, graceful shutdown) and reproducible release tarball + standalone CLI packager (`make dist`) | Config at `~/.config/nervebus/hub.env` |

## Envelope Schema (JSON)

```json
{
  "id": "evt_unique_id",             // optional on HTTP ingest; bridge auto-fills (SSE backfills seq_<n> if direct pub omits)
  "ts": "2026-12-16T11:30:00.120Z",  // optional on HTTP ingest; bridge auto-fills (SSE backfills NATS timestamp if omitted)
  "received_at": "2026-12-16T11:30:00.125Z", // SSE-only server timestamp (rejected on POST /api/events, omitted on /api/inbox)
  "schema_version": 1,               // optional; defaults to 1 when omitted
  "trace_id": "trc_001",             // end-to-end collaboration trace
  "corr_id": "msg_001",              // request/response or cross-team receipt pairing (preserved across L2 approval)
  "draft_id": "evt_draft_001",       // stamped by /api/reviews/* to pair decision events with pending drafts
  "team": "frontend-squad",          // sender team (required for cross-team delivery & auth; defaults to ws in local --no-auth mode)
  "to_team": "platform-team",        // optional; target team for cross-team inbox delivery
  "ws": "web_ui",                    // sender workspace (required token; "inbox" reserved)
  "to_ws": "core_api",               // optional; target workspace for intra-team routing or hint
  "from": "pi_frontend",             // required token (e.g. "human*" reserved for operator callers in auth mode)
  "to": "pi_api",                    // required for intra-team request|response; optional for event|artifact|cross-team inbox
  "kind": "artifact",                // required: request | response | event | artifact
  "event_type": "heartbeat",         // optional only for kind=="event": join | rejoin | heartbeat | leave
  "artifact_type": "openapi_spec",   // optional token for kind=="artifact" (drives inbox topic)
  "state": "pending_review",         // event: idle|working|blocked|done|error|offline; artifact: optional pending_review; response: optional rejected
  "approved_by": "human_ops",        // stamped server-side by operator on L2 approval
  "rejected_by": "human_ops",        // stamped server-side by operator on L2 rejection
  "summary": "human-readable one-liner",
  "payload": {},                     // small inline payload (whole envelope <= 64 KiB)
  "reply_to": {                      // optional direct-relay origin for A -> B -> C -> A forwarding
    "team": "team-a",
    "ws": "ws_a",
    "agent": "agent_a",
    "corr_id": "c_chain_1"
  },
  "hop": 0,                          // optional relay hop counter, incremented on each forward
  "max_hops": 8,                     // optional hop budget; runner stops auto-waking at hop >= max_hops (default 8)
  "refs": [                          // pointers for artifacts exceeding 64 KiB
    { "uri": "https://.../spec.yaml", "content_type": "application/yaml", "sha256": "...", "title": "API Spec v2" }
  ]
}
```

**Validation (`POST /api/events`, `Content-Type: application/json`, max body `64 KiB`):**
- Subject tokens (`team`, `to_team`, `ws`, `to_ws`, `from`, `to` except `"*"`, `artifact_type`, `state` when present) must match `^[a-zA-Z0-9_-]{1,64}$`.
- `ws` and `to_ws` cannot be the reserved literal `"inbox"`.
- `ts`, when supplied, must be valid RFC3339.
- `kind` must be one of `request | response | event | artifact`.
- When `kind == "event"`, `state` is required (`idle | working | blocked | done | error | offline`). Optional `event_type` must be `join | rejoin | heartbeat | leave` (`join`/`rejoin`/`heartbeat` require `idle|working`; `leave` requires `offline`).
- When `kind == "artifact"`, `state` is optional; if set, must be `"pending_review"` and requires a cross-team `to_team` target.
- When `kind == "response"`, `state` is optional; if set, must be `"rejected"` (L2 draft rejection, operator-only).
- When `kind == "request" | "response"` and `to_team` is absent (or `to_team == team`), `to` is required.
- When `to_team` is set and `to_team != team`, `team` is required.
- `schema_version`, `hop`, and `max_hops` are optional non-negative integers; `schema_version` defaults to `1`, `hop` to `0`, and `nervebus run` applies `max_hops = 8` when omitted.
- When `reply_to` is present, at least one of `team` or `agent` is required; any supplied fields (`team`, `ws`, `agent`, `corr_id`) must be valid tokens (`reply_to.ws` cannot be `"inbox"`).
- `POST /api/events` rejects caller-supplied `received_at` (`400 Bad Request`). Review and privileged fields (`approved_by`, `rejected_by`, `draft_id`, `state: "rejected"`) are rejected (`403 Forbidden`) for all callers — review decisions must go through `/api/reviews/{draftId}/approve|reject`. In authenticated mode, `agent` tokens cannot spoof `from: human*` and must set `state: "pending_review"` on cross-team `artifact` messages.

## Subject Routing (Shared in `internal/bus`)

Let `dest_ws = to_ws || ws` and `topic = artifact_type || kind` (priority order):

1. `kind == "event"` → `agents.<ws>.evt.<from>.<state>` (always sender's `ws`)
2. `kind == "artifact"` and `state == "pending_review"` → `agents.<ws>.review.<from>.<topic>` (L2 outbound draft; held inside sender's `ws`, never visible in target team's inbox)
3. `to_team != ""` and `to_team != team` → `agents.inbox.<to_team>.<topic>` (cross-team durable inbox; decouples target team's internal agent names)
4. `to == ""` or `to == "*"` or `to == "broadcast"` → `agents.<dest_ws>.ws.<kind>` (workspace broadcast)
5. otherwise → `agents.<dest_ws>.msg.<from>.<to>` (P2P message, including L1 human replies)

## HTTP API & Static UI (`bus-bridge`)

| Endpoint | Purpose | Auth / Scope |
|---|---|---|
| `POST /api/events` | Validate envelope (`application/json`), fill `id`/`ts`/`schema_version`, publish to JetStream (`Nats-Msg-Id`), return `202 {id, subject, seq, duplicate}` | Token `team` must match `envelope.team`; agent cross-team `artifact` requires `pending_review`; `human*` `from` requires `operator` |
| `GET /api/reviews` | Stateless L2 review queue backed by `MSGBUS_REVIEWS` KV (`7d` TTL, `16 MiB`, outbox self-healing; `Cache-Control: no-store`) | `operator` sees all teams; agent token scoped to own `team` |
| `POST /api/reviews/{draftId}/approve` | Atomically claim decision via KV `Create` CAS (`409` on repeat/concurrent decision), stamp `approved_by`, forward to `agents.inbox.<to_team>.<topic>` (`evt_apv_<draftId>`) | `operator` only (`application/json`) |
| `POST /api/reviews/{draftId}/reject` | Atomically claim decision via KV `Create` CAS (`409` on repeat/concurrent decision), publish `state: "rejected"` + `rejected_by` feedback response to sender P2P subject | `operator` only (`application/json`) |
| `GET /api/inbox` | Pull durable JetStream messages (`?team=<t>&consumer=<c>` or `?ws=<w>&agent=<a>`, `max`, `wait`, `auto_ack`, `Cache-Control: no-store`); returns `max_deliver` and per-item `num_delivered` | Strictly own `team` inbox or own `allowed_workspaces` agent inbox (`403` cross-team) |
| `POST /api/inbox/ack` | Stateless explicit `+ACK` / `-NAK` / `+WPI` (`ack` / `nak` / `in_progress`) using validated `ack_token` (`application/json`) | Verified against caller's authorized consumer prefix |
| `GET /api/consumers` / `DELETE /api/consumers/{name}` | List team/workspace-scoped durable consumers or prune stale durable consumers (`max_per_owner=16`, `stream_max_consumers=256`) | `GET` scoped by caller; `DELETE` `operator`-only |
| `GET /api/stream` | SSE replay + live tail (`Last-Event-ID` / `since_seq` / `last_n`, default 200); emits `event: reset` on eviction/reset and attaches SSE-only server `received_at` | Bearer header only (no cookie fallback); `operator` sees full topology, agent scoped to own `team` |
| `GET /api/presence` | Ephemeral liveness snapshot (`server_ts`, `ttl_seconds`, `agents[]`) from `AGENTS_PRESENCE` via `DeliverLastPerSubjectPolicy` ordered consumer + 5s gen-guarded cache | `operator` sees all; agent scoped to own `team` + `allowed_workspaces` |
| `GET /api/whoami` | Return caller `role`, `name`, `team`, `allowed_workspaces`, `default_ws`, `bridge_version`, `protocol_version`, `capabilities` (`Cache-Control: no-store`) | Any valid caller (`operator` in `--no-auth`) |
| `GET /healthz` | Liveness/readiness check (NATS connected + `AGENTS_STREAM`, `presence_stream`, `review_kv`, `bridge_version`, `protocol_version`, `capabilities`) | Public / intranet health probe |
| `GET /metrics` | Prometheus `0.0.4` metrics (`build_info`, `advisory_capture_up`, `stream_{up,msgs,bytes,consumers,last_seq}`, `max_deliveries_total`, `sse_clients`, `ordered_consumers_inflight`). Advisories are best-effort & per-process via queue group `nervebus-advisory-capture`. | Auth mode: `operator` Bearer only (no CORS); `--no-auth`: direct loopback `RemoteAddr` only (blocked `404` in Nginx) |
| `GET/HEAD /`, `/assets/*` | Optional built SPA UI when `-web-dir` (`BRIDGE_WEB_DIR`) is set or an adjacent bundle `web/` (`<exe>/../web/dist` or `<exe>/../web` with `assets/`) is detected; rooted with `os.OpenRoot` (`no-store` `index.html`, immutable `/assets/*`, JSON `404` preserved for `/api/*`) | Static read-only (`GET`/`HEAD`, outside CORS) |

*(Local single-dev mode may run with `--no-auth`; multi-team and remote deployments should load an auth file via `-auth-file`.)*

**Outbox replay is at-least-once.** A decision claimed in KV with `pending_publish=true` (the publish to `AGENTS_STREAM` or the KV confirm was never completed, e.g. a NATS outage or a crash between publish and mark) is healed by a background reconcile on the next review read, with exponential backoff (30 s doubling to a 5 m cap, reset on success). The heal is not bounded by the 5-minute `DuplicatesWindow`: entries older than the window are still processed, so a long outage (>5m) heals on recovery instead of permanently losing the approved decision. Note the dedup guarantees: `Nats-Msg-Id` is broker-side *producer* dedup for 5 minutes only; `GET /api/inbox` returns raw messages with no server-side dedup; Pi/DSH `seenIds` and the web reducer are in-memory and bounded; the runner `DedupStore` is local best-effort. Therefore replay after >5m or a crash-before-mark is at-least-once, and consumers requiring exact-once effects must dedup by `envelope.id`. Missing or unparseable `ts` on an outbox entry fails closed (no auto-republish).

## Front-End State Model (Reducer)

- `events: Map<id, Envelope>` — single insertion-ordered bounded map (max 10,000, FIFO eviction), deduped by `envelope.id`
- `agents: Map<"${ws}/${agentId}", {ws, team, id, state, summary, stateUpdatedAt, lastSeenAt}>` — any message upserts `${ws}/${from}` (updating `lastSeenAt`); non-broadcast `to` upserts placeholder `${dest_ws}/${to}` (`lastSeenAt: null`); only `kind == "event"` mutates `state`/`summary`.
- `presence(agentKey)` — `false` immediately on `state == "offline"` (`leave`); otherwise `lastSeenAt` (or `GET /api/presence` overlay polled every 12 s) within 180 s of `Date.now()`.
- `edges`, `crossWs`, `crossTeam` — animated for 3 s using authority timestamp checks (`received_at` when fresh, preventing replay flash).
- `reviews: Map<draftId, {draft, status, decisionEvent?}>` — `pending_review` drafts paired by `corr_id` / `draft_id` with approved artifacts or rejected responses.
- `traces: Map<traceId, eventId[]>` & `pendingCorrs: Map<corrId, requestOrArtifactEvent>` — powers trace timeline & unacknowledged delivery alerts (`reply_to.corr_id || corr_id` keys so forwarded hops never overwrite origins).
- SSE framing emits `id: <nats_seq>`; reconnects send `Last-Event-ID`. When `since_seq` is evicted or ahead of reset, bridge emits `event: reset` so the Board refreshes reviews and `/api/presence`.
- Ephemeral presence plane: `POST /api/events` routes heartbeats to `AGENTS_PRESENCE` (`presence.<ws>.<agent>`, `MaxMsgsPerSubject=1`, `MaxAge=180s`), purges on `leave`/`offline`, and serves `GET /api/presence`.

## Ports & Bind Defaults

| Service | Local Dev / Binary Bundle (`scripts/dev.sh`) | Docker Compose (`compose.yaml`) |
|---|---|---|
| NATS client | `127.0.0.1:4222` (overridable via `hub.env` / `--port-offset` / `--nats-addr`) | Private `msgbus_net` only (`nats:4222`, zero host ports) |
| bus-bridge HTTP | `127.0.0.1:8081` (also serves built Board if `-web-dir` / adjacent bundle UI present) | Private `msgbus_net` only (`bridge:8081`, proxied by Nginx) |
| Board + Gateway | Vite dev `127.0.0.1:5173` when `--web` (`strictPort: true`, proxies `/api` & `/healthz` → `BRIDGE_ADDR`) | Nginx `${MSGBUS_BIND:-127.0.0.1}:${MSGBUS_PORT:-8080}` (serves `web/dist`, proxies `/api/*` & `/healthz`, blocks `/metrics`) |

## Security & Operational Boundaries

- **Network isolation & TLS**: Keep `nats-server` bound to loopback (`127.0.0.1`) or an isolated private VPC/Docker network. Place TLS termination (Load Balancer, Caddy, or Nginx) with `proxy_buffering off` and extended read timeouts in front of `bus-bridge` before exposing over untrusted networks.
- **Auth & config hygiene**: Replace `auth.example.json` before shared/remote exposure; keep `auth.json` at mode `0600` (never store tokens inside `hub.env`).
- **JetStream sizing & single-node limits**: `AGENTS_STREAM` retains `24h` / `10k` msgs / `64 MiB`; `MSGBUS_REVIEWS` holds `7d` / `16 MiB` (fail-closed when full); single-node JetStream without multi-node replication targets small-to-medium multi-team hubs.

## Design Comparison: Durable Bus vs. Agent-to-Agent Protocols (A2A)

Direct peer protocols such as **A2A (Agent2Agent)** standardize 1-to-1 HTTP task RPC between hosted agent servers (using Agent Cards for discovery and webhooks/SSE for async updates). **Nervebus** solves a complementary operational problem — coordinating local, intranet, and developer-hosted agent teams without requiring every agent to run an externally reachable server:

| Dimension | Direct Agent RPC (A2A) | Nervebus |
|---|---|---|
| **Architecture** | Wire specification implemented per agent service | Complete runnable hub (`nats-server` + `bus-bridge` + `nervebus` CLI/runner + Pi extension + Board) |
| **Network & NAT** | Peer-to-peer HTTP; webhook callbacks require reachable endpoints | Outbound-only pull and SSE from workstations/TUI windows behind NAT |
| **Agent Runtimes** | Hosted web/cloud agent services | Interactive TUI coding agents, headless `nervebus run` wrappers, and plain shell/`curl` scripts |
| **Team Decoupling** | Client discovers and calls a specific agent server | Durable team queues (`to_team` -> `agents.inbox.<to_team>.<topic>`); JetStream buffers work across restarts (`MaxDeliver: 5`) |
| **Human Governance** | Per-agent `input-required` task states; no shared cross-team UI | Unified L0 topology/traces, L1 peer unblock, and server-enforced L2 approval gate (`MSGBUS_REVIEWS` KV CAS) |

Both models can coexist: an external A2A service can be bridged onto Nervebus as a `to_team` participant when cross-organization agent services need to join local engineering teams.
