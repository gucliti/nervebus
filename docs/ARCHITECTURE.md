# Architecture Overview — Multi-Agent Message Bus & Visual Topology MVP

Single source of truth: the ADRs in this directory. This file is the one-page map.

## Topology

```
┌─────────────────────────────────  NATS Server (JetStream)  ─────────────────────────────────┐
│ stream AGENTS_STREAM  subjects agents.>  LimitsPolicy  24h / 10k msgs / 64MiB / DupWin 5m   │
└──────▲──────────────────────────────▲─────────────────────────────────────┬─────────────────┘
       │ direct js.Publish            │ HTTP (intranet) / direct NATS       │ ephemeral OrderedConsumer (SSE)
       │ (uncontrolled path)          │ POST /api/events                    │ + durable pull consumers (Inbox)
┌──────┴───────────┐            ┌─────┴────────────┐                 ┌──────┴──────────────┐
│  cmd/sim         │            │ Other Teams'     │◄──GET /api/inbox│  bus-bridge (Go)    │
│  (Go, nats.go)   │            │ Pi Agents (HTTP) │──POST /inbox/ack│  stdlib + jetstream │
└──────────────────┘            └──────────────────┘                 └──────┬──────────────┘
       └──────────── shares internal/bus (envelope, validation, subjects) ──┘
                                                                            │ SSE  GET  /api/stream
                                                                            │ HTTP POST /api/events (L1/L2 Human)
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
| `bin/nats-server` | Bus + durable log + dedup + durable team/agent inboxes + `MSGBUS_REVIEWS` KV bucket (JetStream) | file storage under `./jetstream` |
| `internal/bus` | Shared Go envelope schema, token validation, subject mapping, idempotent stream and review-KV bootstrap | none |
| `cmd/bridge` → `bin/bus-bridge` | Validate + ingest (`POST /api/events`), SSE fan-out (`GET /api/stream`), durable HTTP inbox (`GET /api/inbox`, `POST /api/inbox/ack`), KV-backed atomic L2 reviews (`GET /api/reviews`, `POST /api/reviews/{draftId}/approve|reject`), team token auth, `/healthz`, CORS allowlist | **none** (stateless; JetStream handles dedup, atomic KV reviews & inbox acks, ADR-0004/0007/0008) |
| `cmd/sim` | Simulates multi-team agents across workspaces (P2P, state events, pending review draft, cross-team inbox delivery & receipt) | none |
| `cmd/runner` → `bin/bus-runner` | Optional local pull daemon that wakes Pi Agents via long-polling with concurrency caps, backpressure, persistent dedup, failure classification, and `+WPI` heartbeats (ADR-0010) | local dedup file (`runner-dedup.jsonl`) |
| `web/` | Visual Board: two-level topology, Trace/Inspector drawer (L0), peer reply/unblock (L1), outbound review gate (L2) | in-memory (derived from log) |

## Envelope (JSON)

```json
{
  "id": "evt_unique_id",             // optional on HTTP ingest; bridge auto-fills (SSE backfills seq_<n> if direct pub omits)
  "ts": "2026-12-16T11:30:00.120Z",  // optional on HTTP ingest; bridge auto-fills (SSE backfills NATS timestamp if omitted)
  "trace_id": "trc_001",             // end-to-end collaboration trace
  "corr_id": "msg_001",              // request/response or cross-team receipt pairing (preserved across L2 approval)
  "draft_id": "evt_draft_001",       // optional; stamped by /api/reviews/* to pair decision events with pending drafts
  "team": "frontend-squad",          // sender team (required for cross-team delivery & auth; defaults to ws in local --no-auth mode)
  "to_team": "platform-team",        // optional; target team for cross-team inbox delivery (ADR-0007)
  "ws": "web_ui",                    // sender workspace (required, token; "inbox" reserved)
  "to_ws": "core_api",               // optional; target workspace for intra-team routing or hint (ADR-0002)
  "from": "pi_frontend",             // required (token; e.g. "human" for operator actions)
  "to": "pi_api",                    // required for intra-team request|response; optional for event|artifact|cross-team inbox
  "kind": "artifact",                // required: request | response | event | artifact
  "artifact_type": "openapi_spec",   // optional token for kind=="artifact" (drives inbox topic)
  "state": "pending_review",         // event: idle|working|blocked|done|error; artifact: optional pending_review; response: optional rejected
  "approved_by": "human_ops",        // optional; stamped by operator when approving an L2 outbound artifact (ADR-0008)
  "rejected_by": "human_ops",        // optional; stamped by operator when rejecting an L2 draft (ADR-0008)
  "summary": "human-readable one-liner",
  "payload": {},                     // small inline payload (whole envelope <= 64 KiB)
  "refs": [                          // large artifact pointers (ADR-0007)
    { "uri": "https://.../spec.yaml", "content_type": "application/yaml", "sha256": "...", "title": "API Spec v2" }
  ]
}
```

**Validation (`POST /api/events`, `Content-Type: application/json`, max body `64 KiB`):**
- Subject tokens (`team`, `to_team`, `ws`, `to_ws`, `from`, `to` except `"*"`, `artifact_type`, `state` when present) must match `^[a-zA-Z0-9_-]{1,64}$`.
- `ws` and `to_ws` cannot be the reserved literal `"inbox"`.
- `ts`, when supplied, must be valid RFC3339.
- `kind` must be one of `request | response | event | artifact`.
- When `kind == "event"`, `state` is required (`idle | working | blocked | done | error`).
- When `kind == "artifact"`, `state` is optional; if set, must be `"pending_review"` and requires a cross-team `to_team` target.
- When `kind == "response"`, `state` is optional; if set, must be `"rejected"` (L2 draft rejection, operator-only).
- When `kind == "request" | "response"` and `to_team` is absent (or `to_team == team`), `to` is required.
- When `to_team` is set and `to_team != team`, `team` is required.
- Generic `POST /api/events` rejects `approved_by`, `rejected_by`, `draft_id`, and `state: "rejected"` for all callers (review decisions must go through `/api/reviews/{draftId}/approve|reject`). In authenticated mode, `agent` tokens also cannot spoof `from: human*` and must set `state: "pending_review"` on cross-team `artifact` messages.

## Subject routing (shared in `internal/bus`)

Let `dest_ws = to_ws || ws` and `topic = artifact_type || kind` (priority order):

1. `kind == "event"` → `agents.<ws>.evt.<from>.<state>` (always sender's `ws`)
2. `kind == "artifact"` and `state == "pending_review"` → `agents.<ws>.review.<from>.<topic>` (L2 outbound draft; held inside sender's `ws`, never visible in target team's inbox)
3. `to_team != ""` and `to_team != team` → `agents.inbox.<to_team>.<topic>` (cross-team durable inbox; decouples target team's internal agent names)
4. `to == ""` or `to == "*"` or `to == "broadcast"` → `agents.<dest_ws>.ws.<kind>` (workspace broadcast)
5. otherwise → `agents.<dest_ws>.msg.<from>.<to>` (P2P message, including L1 human replies)

## HTTP API (`bus-bridge`)

| Endpoint | Purpose | Auth / Scope (ADR-0007 / ADR-0008) |
|---|---|---|
| `POST /api/events` | Validate envelope (`application/json`), auto-fill `id`/`ts`, publish to JetStream (`Nats-Msg-Id`), return `202 {id, subject, seq, duplicate}` | Token `team` must match `envelope.team`; agent cross-team `artifact` requires `pending_review`; `human*` `from` requires `operator`; `approved_by`, `rejected_by`, and `state: "rejected"` are rejected (use `/api/reviews/*`) |
| `GET /api/reviews` | Stateless L2 review queue backed by `MSGBUS_REVIEWS` JetStream KV (`7d` TTL, `16 MiB`, outbox self-healing, merged with retained direct-NATS drafts; `Cache-Control: no-store`) | `operator` sees all teams; agent token scoped to own `team` |
| `POST /api/reviews/{draftId}/approve` | Load immutable pending draft, atomically claim decision via KV `Create` CAS (`409` on concurrent/repeat decision), stamp `approved_by` server-side, forward to `agents.inbox.<to_team>.<topic>` (`evt_apv_<draftId>`) | `operator` only (`application/json`) |
| `POST /api/reviews/{draftId}/reject` | Load pending draft, atomically claim decision via KV `Create` CAS (`409` on concurrent/repeat decision), and publish `state: "rejected"` + server-stamped `rejected_by` feedback response to sender agent P2P subject | `operator` only (`application/json`) |
| `GET /api/inbox` | Pull durable JetStream messages (`?team=<t>&consumer=<c>` or `?ws=<w>&agent=<a>`, `max`, `wait`, `auto_ack`, `Cache-Control: no-store`); returns `max_deliver` and per-item `num_delivered` | Strictly own `team` inbox or own `allowed_workspaces` agent inbox (`403` cross-team) |
| `POST /api/inbox/ack` | Stateless explicit `+ACK` / `-NAK` / `+WPI` (`ack` / `nak` / `in_progress`) using validated `ack_token` (`application/json`) | Verified against caller's authorized consumer prefix |
| `GET /api/stream` | SSE replay + live tail (`Last-Event-ID` / `since_seq` / `last_n`, default 200, ADR-0003) | Bearer header only (no cookie fallback); `operator` sees full topology, agent scoped to own `team` |
| `GET /healthz` | Liveness/readiness check (NATS connected + `AGENTS_STREAM` reachable) | Public / intranet health probe |

*(Local single-dev mode may run with `--no-auth`; multi-team intranet deployments load the static team token map.)*

## Front-end state model (reducer)

- `events: Map<id, Envelope>` — single insertion-ordered bounded map (max 10,000, FIFO eviction), deduped by `envelope.id` (ADR-0004)
- `agents: Map<"${ws}/${agentId}", {ws, team, id, state, summary, stateUpdatedAt, lastSeenAt}>`
  - Any message upserts `${ws}/${from}` (updating `lastSeenAt` from `envelope.ts`; default `state: "unknown"`).
  - Intra-team non-broadcast `to` upserts placeholder `${dest_ws}/${to}` (`lastSeenAt: null`) so edges never point to missing nodes.
  - Only `kind == "event"` with non-empty `state` mutates `state`, `summary`, and `stateUpdatedAt` (applied in JetStream `OrderedConsumer` arrival order after `envelope.id` dedup).
- `presence(agentKey)` — `lastSeenAt` within 120 s of `Date.now()` (5 s tick)
- `edges: Map<"${srcKey}→${dstKey}", {lastKind, lastSummary, lastTs, activeUntil}>` — animated 3 s only if message `ts` is within 3 s of `Date.now()` (prevents replay flash)
- `crossWs: Map<"${ws}→${to_ws}", {count, lastTs, activeUntil}>` & `crossTeam: Map<"${team}→${to_team}", {count, pendingReceipts, lastTs, activeUntil}>`
- `reviews: Map<draftId, {draft, status: "pending" | "approved" | "rejected", decisionEvent?}>` — derived from `pending_review` drafts paired by `corr_id` with approved artifacts or rejected responses (ADR-0008)
- `traces: Map<traceId, eventId[]>` & `pendingCorrs: Map<corrId, requestOrArtifactEvent>` — powers Inspector trace timeline & unacknowledged delivery alerts
- `view: {level: "global" | "workspace", ws?: string}` — drill-down state
- SSE framing emits `id: <nats_seq>` → browser reconnect sends `Last-Event-ID: <nats_seq>` → bridge maps to `since_seq` (ADR-0003)

## Ports & Bind Defaults

| Service | Local Dev Default | Docker Compose (`compose.yaml`, [ADR-0011](adr/0011-docker-compose-deployment.md)) |
|---|---|---|
| NATS client | `127.0.0.1:4222` | Private `msgbus_net` only (`nats:4222`, no host port) |
| bus-bridge HTTP | `127.0.0.1:8081` (configurable via flag/env) | Private `msgbus_net` only (`bridge:8081`, proxied by `web`) |
| Board + Gateway | Vite `127.0.0.1:5173` (proxies `/api` → `127.0.0.1:8081`) | Nginx `${MSGBUS_BIND:-127.0.0.1}:${MSGBUS_PORT:-8080}` (serves `web/dist`, proxies `/api/*` and `/healthz`) |

## Proposed ADRs (Planned)

- [ADR-0009](adr/0009-cloud-deployment-and-hardening.md) — Cloud deployment security, TLS/mTLS, OIDC/JWT auth, R3 JetStream cluster, and operational controls.
