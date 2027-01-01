# Nervebus Architecture Overview

> **Scope & Precedence:** This document covers Nervebus **internal design and implementation** (JetStream topology, internal packages, Hub mechanics, and Board architecture). The **sole normative external HTTP wire contract** for external agents and client implementers is **[docs/PROTOCOL.md](PROTOCOL.md)**. On any conflict in external wire behavior, `docs/PROTOCOL.md` wins and the mismatch is a bug.

A self-contained technical reference for Nervebus: NATS JetStream persistence, the stateless Go HTTP/SSE bridge, the static `nervebus` CLI/runner, Pi integration, and the React Visual Board.

## Topology

```
┌─────────────────────────────────  NATS Server (JetStream)  ─────────────────────────────────┐
│ stream AGENTS_STREAM    subjects agents.>    FileStorage   24h / 1M msgs / 1GiB / DupWin 5m   │
│ in-memory presence leases (bridge)            180s TTL / state+summary, no JetStream stream │
│ kv     MSGBUS_REVIEWS   review drafts/decisions            TTL 7d / 16MiB                     │
└─────────────────────────────────────────────────────────▲─────────────────┬─────────────────┘
                                                          │ validated       │ OrderedConsumer (SSE)
                                                          │ NATS / KV ops   │ + one durable hub consumer
┌──────────────────┐                                 ┌────┴─────────────────▼───┐
│  cmd/sim         ├──POST /api/events──────────────►│  bus-bridge (Go)         │
│  (HTTP client)   │                                 │  stdlib + jetstream      │
├──────────────────┤  POST /api/events               │  (+ optional -web-dir)   │
│ Pi Extension /   │  GET /hub/agent, POST /hub/ack  │                          │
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
| `nats-server` | JetStream bus, durable log, 5m `Nats-Msg-Id` dedup, one durable hub consumer (`hub`), and `MSGBUS_REVIEWS` KV bucket (`7d` TTL, `16 MiB` cap) | File storage under `NATS_STORE_DIR` (`./jetstream` in repo dev; `~/.local/share/nervebus/jetstream` in bundles) |
| `internal/bus` | Shared Go `Envelope` schema, token validation, 5-level subject routing, protocol/schema constants, and idempotent stream/KV bootstrap | None |
| `internal/api` | Shared wire DTOs (`ErrorResponse`, `PublishResponse`, `WhoAmIResponse`, `HealthResponse`, `SSEEnvelope`, presence/review types) | None |
| `internal/authfile` | Auth file schema and the single validation path shared by `bus-bridge` and `nervebus auth`: per-entry rules, unique tokens, no two agent entries on one `(team, workspace, name)`, all-or-nothing loading of `-auth-file` plus `-auth-dir`, and the atomic `0600` write with `.prev` backup and `.lock` | None |
| `internal/client` | Shared HTTP client (`WhoAmI`, `PublishEvent`, `Health`, `Presence`) with Bearer token file hot-reload on `401` | None |
| `cmd/bridge` → `bin/bus-bridge` | HTTP pre-bind before NATS connect; validation & ingest (`POST /api/events`), SSE replay/tail (`GET /api/stream`), ephemeral presence (`GET /api/presence`), the always-on agent hub (`POST /hub/join`, `GET /hub/agent` NDJSON stream, `POST /hub/ack`, `POST /hub/leave`, `GET /hub/stats`; token auth required), paged history (`GET /api/history`), KV-backed atomic L2 reviews (`GET /api/reviews`, `POST /api/reviews/{draftId}/approve\|reject`, `DELETE /api/reviews/{draftId}`), team token auth, `/healthz`, Prometheus `/metrics`, CORS allowlist, and optional `-web-dir` static UI hosting (`os.OpenRoot`) | **Ephemeral state only** (a `2s` reviews cache and in-memory presence leases with no snapshot cache; JetStream holds all authoritative state) |
| `cmd/nervebus` → `bin/nervebus` | Unified static CLI and hub-stream runner (`whoami`, `health`, `presence`, `version`, `send`, `reply`, `state`, `leave`, SSE `wait`, `run`) with concurrency caps, backpressure, persistent dedup, hub-lease presence, and optional `-report-state` start/end status events | Local dedup file (`runner-dedup.jsonl`) |
| `cmd/sim` → `bin/sim` | Multi-team traffic simulator publishing via `internal/client` (`/healthz` + `WhoAmI` operator check, `POST /api/events`) | None |
| `integrations/pi/nervebus.ts` | Single-file zero-dependency Pi TUI extension with `/nervebus join\|send\|status\|leave`, native `triggerTurn` idle wakeup fed by one hub stream (reconnect with backoff), and `protocol_version` checks | Bounded in-memory `seenIds` dedup |
| `integrations/dsh/index.js` | Host-only DeepSeek Harness bundle: `nervebus_send`/`reply`/`state` tools, `/nervebus join\|leave\|send\|status`, one hub stream per session and `agent.followup()` wakeup | Per-session in-memory connection and dedup |
| `web/` | Visual Board: two-level topology, Trace/Inspector drawer (L0), peer reply/unblock (L1), outbound review gate (L2), served via Vite dev (`--web`), Nginx (`compose.yaml`), or `bus-bridge -web-dir` | In-memory reducer (node layout in `localStorage`) |
| `scripts/dev.sh` & `scripts/dist.sh` | Hub launcher (strict `hub.env` config, `--port-offset`, conflict detection, graceful shutdown) and reproducible release tarball + standalone CLI packager (`make dist`) | Config at `~/.config/nervebus/hub.env` |

## Envelope Schema (JSON)

> *Reference summary — for the normative external wire contract, see [docs/PROTOCOL.md](PROTOCOL.md#4-wire-envelope-contract-schema_version-2--post-apievents).*

```json
{
  "id": "evt_unique_id",             // optional on HTTP ingest; bridge auto-fills (SSE backfills seq_<n> if direct pub omits)
  "ts": "2026-12-16T11:30:00.120Z",  // optional on HTTP ingest; bridge auto-fills (SSE backfills NATS timestamp if omitted)
  "received_at": "2026-12-16T11:30:00.125Z", // SSE-only server timestamp (rejected on POST /api/events)
  "schema_version": 2,               // optional; defaults to 2 when omitted; an explicit 1 or negative value is rejected (400)
  "trace_id": "trc_001",             // end-to-end collaboration trace
  "corr_id": "msg_001",              // request/response or cross-team receipt pairing (preserved across L2 approval)
  "draft_id": "evt_draft_001",       // stamped by /api/reviews/* to pair decision events with pending drafts
  "team": "frontend-squad",          // sender team (required for cross-team delivery & auth; defaults to ws in local --no-auth mode)
  "delivery": "queue",               // required for request|response|artifact (incl. drafts): queue | broadcast | direct; forbidden on event
  "to_team": "platform-team",        // required with delivery; your own team for intra-team messages
  "ws": "web_ui",                    // sender workspace (required token; "inbox"/"bcast"/"direct" reserved)
  "to_ws": "core_api",               // delivery=direct only (target identity is to_team + to_ws + to)
  "from": "pi_frontend",             // required token (e.g. "human*" reserved for operator callers in auth mode)
  "to": "pi_api",                    // delivery=direct only; forbidden for queue and broadcast
  "kind": "artifact",                // required: request | response | event | artifact
  "event_type": "heartbeat",         // optional only for kind=="event": join | rejoin | heartbeat | leave
  "artifact_type": "openapi_spec",   // optional token for kind=="artifact" (drives inbox topic)
  "state": "pending_review",         // event: idle|working|blocked|done|error|offline; artifact: optional pending_review; response: optional rejected
  "approved_by": "human_ops",        // stamped server-side by operator on L2 approval
  "rejected_by": "human_ops",        // stamped server-side by operator on L2 rejection
  "summary": "human-readable one-liner",
  "payload": {},                     // small inline payload (whole envelope <= 64 KiB)
  "reply_to": {                      // optional relay origin for A -> B -> C -> A forwarding
    "team": "team-a",
    "ws": "ws_a",
    "agent": "agent_a",
    "corr_id": "c_chain_1",
    "mode": "direct"                 // required: queue (team only) | direct (team + ws + agent)
  },
  "reply_required": false,           // optional; nervebus run guarantees a reply or a terminal no_reply/error response
  "no_reply": false,                 // optional; the message needs no answer: Pi/DSH omit the reply instruction and refuse nervebus_reply, nervebus run skips the reply; excludes reply_required
  "hop": 0,                          // optional relay hop counter, incremented on each forward
  "parent_id": "evt_prev",             // optional triggering event id; bridge derives hop>=parent+1 and clamps max_hops (within the hop index, up to the 1,000,000 retained events warmed at startup)
  "max_hops": 8,                     // optional hop budget (0..64); runner stops auto-waking at hop >= max_hops (default 8)
  "refs": [                          // pointers for artifacts exceeding 64 KiB
    { "uri": "https://.../spec.yaml", "content_type": "application/yaml", "sha256": "...", "title": "API Spec v2" }
  ]
}
```

**Validation (`POST /api/events`, `Content-Type: application/json`, max body `64 KiB`):**
- Subject tokens (`team`, `to_team`, `ws`, `to_ws`, `from`, `to` except `"*"`, `artifact_type`, `state` when present) must match `^[a-zA-Z0-9_-]{1,64}$`.
- `ws` and `to_ws` cannot be the reserved literals `"inbox"`, `"bcast"`, or `"direct"`.
- Every non-event envelope (including `pending_review` drafts) requires `delivery` and `to_team`: `queue` and `broadcast` forbid `to` and `to_ws`; `direct` requires `to_ws` and a concrete `to` (not `"*"`). `kind == "event"` must not set `delivery`. There is no inference from `to`/`to_team`.
- `ts`, when supplied, must be valid RFC3339.
- `kind` must be one of `request | response | event | artifact`.
- When `kind == "event"`, `state` is required (`idle | working | blocked | done | error | offline`). Optional `event_type` must be `join | rejoin | heartbeat | leave` (`join`/`rejoin`/`heartbeat` require `idle|working`; `leave` requires `offline`).
- When `kind == "artifact"`, `state` is optional; if set, must be `"pending_review"` and requires a cross-team `to_team` target.
- When `kind == "response"`, `state` is optional; if set, must be `"rejected"` (L2 draft rejection, operator-only).
- When `to_team` is set and `to_team != team`, `team` is required.
- `no_reply` and `reply_required` are mutually exclusive: setting both returns `400`.
- `schema_version`, `hop`, and `max_hops` are optional non-negative integers; `schema_version` defaults to `2` (the delivery schema; an explicit value below `2`, including `1`, is rejected with `400`, there is no v1 compatibility), `hop` to `0`, and `max_hops` is capped at `64` (`nervebus run` applies `max_hops = 8` when omitted). When optional `parent_id` (token, cannot equal `id`) matches an entry in the bridge's 1,000,000-event warm index, the bridge enforces `hop >= parent.hop + 1` and clamps `max_hops` to `min(parent.max_hops, 64)` (`8` if omitted on parent). Evicted/unknown/cross-replica parents fall back to the validated client values.
- When `reply_to` is present, `mode` is required: `queue` needs `team` and no `agent`; `direct` needs `team`, `ws` and `agent`. Any supplied fields must be valid tokens (`reply_to.ws` cannot be `"inbox"`).
- Free text is bounded on ingest (`400`): `trace_id` and `corr_id` are at most 128 bytes with no whitespace or control characters (otherwise free-form, not token-restricted); `summary` rejects C0 controls other than tab, newline and carriage return, DEL, the C1 controls (U+0080 to U+009F), and the bidi marks, embeddings, overrides and isolates (U+061C, U+200E, U+200F, U+202A to U+202E, U+2066 to U+2069). `refs[].uri` allows `http`, `https`, `file`, `s3` and `gs` only, needs a host for all but `file`, and rejects any Unicode whitespace or control character. When both ids are invalid, the error names `trace_id`.
- Unless the CORS origin list is `*`, every response carries `Vary: Origin` (also for refused origins and requests without an `Origin` header).
- `POST /api/events` rejects caller-supplied `received_at`, `withdrawn_by` and `withdrawn_at` (`400 Bad Request`; only `DELETE /api/reviews/{draftId}` stamps the withdrawal fields). Review and privileged fields (`approved_by`, `rejected_by`, `draft_id`, `state: "rejected"`) are rejected (`403 Forbidden`) for all callers — review decisions must go through `/api/reviews/{draftId}/approve|reject`. In authenticated mode, `agent` tokens cannot spoof `from: human*` and must set `state: "pending_review"` on cross-team `artifact` messages.

## Subject Routing (Shared in `internal/bus`)

Let `topic = artifact_type || kind` (priority order):

1. `kind == "event"` → `agents.<ws>.evt.<from>.<state>` (always sender's `ws`)
2. `kind == "artifact"` and `state == "pending_review"` → `agents.<ws>.review.<from>.<topic>` (L2 outbound draft; held inside sender's `ws`, never visible to the target; approval republishes it with its own `delivery`)
3. `delivery == "queue"` → `agents.inbox.<to_team>.<topic>` (shared team work queue, one message → one agent)
4. `delivery == "broadcast"` → `agents.bcast.<to_team>.<topic>` (every agent of the team)
5. `delivery == "direct"` → `agents.direct.<to_team>.<to_ws>.<to>.<topic>` (one logical agent; intra-team P2P and L1 human replies use this with `to_team` = own team)

Every agent-addressed subject carries the team, so the same `ws`+`agent` name in two teams never shares a message. The hub derives the agent identity (team, workspace, name) from the token, so an agent can read and ack only its own stream.

## HTTP API & Static UI (`bus-bridge`)

> *Internal overview — for the normative external HTTP wire contract, per-endpoint retry matrix, and Hub v2 framing rules, see [docs/PROTOCOL.md](PROTOCOL.md).*

| Endpoint | Purpose | Auth / Scope |
|---|---|---|
| `POST /api/events` | Validate envelope (`application/json`), fill `id`/`ts`/`schema_version`, publish to JetStream (`Nats-Msg-Id`), return `202 {id, subject, seq, duplicate}` | Token `team` must match `envelope.team`; agent cross-team `artifact` requires `pending_review`; `human*` `from` requires `operator` |
| `GET /api/reviews` | Stateless L2 review queue backed by `MSGBUS_REVIEWS` KV (`7d` TTL, `16 MiB`, outbox self-healing; `Cache-Control: no-store`). A pending draft past its `expires_at` carries `expired: true` (field omitted otherwise) | `operator` scoped by `allowed_teams` + `allowed_workspaces` (unrestricted when empty/`"*"`); `agent` scoped to own `team` + `allowed_workspaces`; `observer` scoped by `allowed_teams` + `allowed_workspaces` |
| `POST /api/reviews/{draftId}/approve` | `409` when the draft's `expires_at` has passed (nothing is claimed or published); otherwise atomically claim decision via KV `Create` CAS (`409` on repeat/concurrent decision), stamp `approved_by`, forward to `agents.inbox.<to_team>.<topic>` (`evt_apv_<draftId>`) | `operator` within its `allowed_teams` and `allowed_workspaces` scope (`application/json`) |
| `POST /api/reviews/{draftId}/reject` | Atomically claim decision via KV `Create` CAS (`409` on repeat/concurrent decision), publish `state: "rejected"` + `rejected_by` feedback response `delivery: "direct"` to the submitter (team + ws + from) | `operator` within its `allowed_teams` and `allowed_workspaces` scope (`application/json`) |
| `DELETE /api/reviews/{draftId}` | Withdraw a pending draft: claims the decision key via KV `Create` CAS with `status: "withdrawn"` (`409` when already decided), publishes nothing and stamps `withdrawn_by` / `withdrawn_at`; allowed on an expired draft, as is reject | `operator` within its `allowed_teams` and `allowed_workspaces` scope, or an agent of the draft's team whose `allowed_workspaces` include the draft's workspace |
| `POST /hub/join` | Open the agent lease for the token identity (team, `default_ws`, `name` from the token, never from the body); `400` when the team already holds the cap of `50` agents; rejoin of an active agent is idempotent | Agent token with exactly one workspace (`403` otherwise) |
| `GET /hub/agent` | Long-lived NDJSON delivery stream for the joined agent (queue, direct and broadcast); each frame carries `seq`, `kind`, `id`, `sent`, `replay`, `reassigned`, `num_delivered`, and the envelope in `env`. Keeps the lease alive while open; an idle stream carries a bare newline every 30 s and clients ignore blank lines. A stream replaced by a newer one for the same identity, ended by a leave, or ended by an auth change finishes its chunked body (`0\r\n\r\n`) before the connection closes, so the client sees a clean EOF (`reason=replaced`, `left` or `kicked` in the bridge log). | Joined agent token (`403` before join) |
| `POST /hub/ack` | Batched ack: JSON array of frame `id`s; the response lists the ids the hub accepted | Joined agent token |
| `POST /hub/leave` | Close the lease; the agent's unacked queue messages are released for reroute | Agent token |
| `GET /hub/stats` | Hub counters (connected agents, pending, acked, reroutes, ledger) | `agent` or `operator` token (`observer`, `admin`, and `--no-auth` return `403`) |
| `GET /api/history` | Paged history over the 50,000-message server window (`since_seq` or `before_seq`, `limit` up to `500`, optional `team`, `ws`, `kind`) | Same team and workspace scope as `/api/stream` |
| `GET /api/stream` | SSE replay + live tail (`Last-Event-ID` / `since_seq` / `last_n`, default 200); emits `event: reset` on eviction/reset and attaches SSE-only server `received_at` | Bearer header only (no cookie fallback); `operator` sees full topology, agent scoped to own `team` |
| `GET /api/presence` | In-memory lease snapshot (`server_ts`, `ttl_seconds`, `agents[]`); state/summary/TTL 180s; no JetStream stream, ordered scan, or snapshot cache | `operator` sees all; agent scoped to own `team` + `allowed_workspaces` |
| `GET /api/delivery/{eventID}` | Read-only delivery receipt for one recently routed message (`Cache-Control: no-store`). Fields: `id`, `seq`, `delivery`, `ack_model` (`hub_ack`, or `none` for broadcast), `status`, `basis` (`published`, `ledger`, `checkpoint`, `live`, `none`), `owner` (queue only), `target` (direct only), `redacted`, optional `live {in_flight, attempts}`, `observed_at`. Queue status: `unowned`, `owned`, `released`, `acked`; direct: `unacked`, `acked` (from the ack watermark); broadcast: `no_ack` (basis `published`); `unknown` is a defensive fallback for a record the hub cannot interpret. `owned` never means delivered. The last queue owner is kept after release and ack and shown on those receipts too, but only when the caller's team and workspace scope covers it, else `owner: null, redacted: true`. Served from an in-memory index of the last 16,384 deliveries or 24 h (seeded by the publish path before `POST /api/events`, an approve or an outbox retry returns, so a receipt exists even with no agent online, then refreshed as the hub routes; empty after a restart, never read from NATS or the ledger); heartbeats and review drafts are not indexed. Advertised as capability `delivery_v1` | Same scope as `/api/stream` (agent, operator, observer); `403` for admin and in `--no-auth`; `400` malformed id; `404` for a missing, evicted, out-of-scope or non-delivery id (one uniform answer) |
| `GET /api/whoami` | Return caller `role`, `name`, `team`, `allowed_workspaces`, `allowed_target_teams` (only when the token has a send limit), `default_ws`, `auth_source` (`file`, `kv` or `none`), `bridge_version`, `protocol_version`, `capabilities` (auth mode adds `hub_v2`, `delivery_v1`, `target_teams_v1`) (`Cache-Control: no-store`) | Any valid caller (`operator` in `--no-auth`) |
| `GET /healthz` | Liveness/readiness check (`auth_source`, NATS connected + `AGENTS_STREAM`, `review_kv`, `bridge_version`, `protocol_version`, `capabilities`) | Public / intranet health probe |
| `GET /api/admin/entries` | List principals as `{id, role, name, team, allowed_teams, allowed_workspaces, allowed_target_teams}`; `id` is `sha256(token)[:16]`, the token is never returned. Responses carry `Cache-Control: no-store` and no CORS header | `admin` token only (`403` for every other role; `503` unless `-auth-source=kv` is healthy) |
| `POST /api/admin/entries` | Server generates a `nb_` token (32 random bytes), validates the whole document and commits it with a revision CAS; `201` returns the token once. `409` on a lost race or at 1000 entries, `400` on invalid input | `admin` |
| `DELETE /api/admin/entries/{id}` | CAS removal; `404` unknown id, `409` for the last admin. Open streams of the removed principal end at once | `admin` |
| `GET /api/admin/enrollments` | Pending invitations without code or hash | `admin` |
| `POST /api/admin/enrollments` | Create a one-time code `nb_enr_...` bound to a role, team, name and scope (never `admin`); only its sha256 is stored; TTL default 5m (`-enroll-ttl`), max 24h, at most 100 active (`409`); `201` returns the code once | `admin` |
| `DELETE /api/admin/enrollments/{id}` | Revoke an invitation | `admin` |
| `POST /api/enroll` | Redeem a code: `Authorization: Bearer nb_enr_...`, request body ignored. One CAS transaction removes the code and adds the new `nb_` entry; `201` returns the token once. Unknown, expired and replayed codes all answer `401`; per-address token bucket (burst 10, 0.5/s) answers `429`; `503` while the KV is down | One-time code, no token |
| `GET /metrics` | Prometheus `0.0.4` metrics (`build_info`, `stream_{up,msgs,bytes,consumers,last_seq}`, durable consumer lag `consumer_{pending,ack_pending,redelivered}` `consumer_oldest_unacked_age_seconds` (computed at scrape time; 0 when caught up), plus `consumer_metrics_up` (in practice the `hub` consumer), `stream_advisory_total{kind}` (`max_deliveries`, `msg_deleted` JetStream advisories, counted from a passive subscription), `sse_clients`, `ordered_consumers_inflight`, `hub_stream_closed_total{reason}` (`client_closed`, `kicked`, `left`, `replaced`, `shutdown`, `slow_client`, `write_error`; every series is exported from the first scrape), HTTP `http_requests_total{route,code}` with a duration histogram (admin and enroll routes included), `auth_reload_total{source,trigger,result}` (success counts only an applied change; startup and no-op reloads are not counted), `auth_entries`, `delivery_index_entries` and `delivery_index_evictions_total{reason=capacity|ttl}`; all prefixed `nervebus_`, no team, workspace, agent or id labels) | Auth mode: `operator` or `observer` Bearer only (no CORS; global aggregates, never filtered by team or workspace); `--no-auth`: direct loopback `RemoteAddr` only (blocked `404` in Nginx) |
| `GET/HEAD /`, `/assets/*` | Optional built SPA UI when `-web-dir` (`BRIDGE_WEB_DIR`) is set or an adjacent bundle `web/` (`<exe>/../web/dist` or `<exe>/../web` with `assets/`) is detected; rooted with `os.OpenRoot` (`no-store` `index.html`, immutable `/assets/*`, JSON `404` preserved for `/api/*`) | Static read-only (`GET`/`HEAD`, outside CORS) |

*(`--no-auth` is a loopback-only, non-production mode for the Board and producers: every `/hub/*` route answers `403` and `/api/whoami` does not advertise `hub_v2`. Agents that receive mail (Pi, DSH, `nervebus run`) need an auth file via `-auth-file`.)*

**Outbox replay is at-least-once.** A decision claimed in KV with `pending_publish=true` (the publish to `AGENTS_STREAM` or the KV confirm was never completed, e.g. a NATS outage or a crash between publish and mark) is healed by a background reconcile, queued once at bridge start (a sweep of the `dec.*` keys, after the hop index is warm and the hub is wired, needing no HTTP request) and again on each review read, with exponential backoff (30 s doubling to a 5 m cap, reset on success). The heal is not bounded by the 5-minute `DuplicatesWindow`: entries older than the window are still processed, so a long outage (>5m) heals on recovery instead of permanently losing the approved decision. Note the dedup guarantees: `Nats-Msg-Id` is broker-side *producer* dedup for 5 minutes only; the hub redelivers an unacked message and the client may see it twice, so Pi/DSH `seenIds` (durable per identity) and the runner `DedupStore` are the dedup layers; the runner `DedupStore` is local best-effort. Therefore replay after >5m or a crash-before-mark is at-least-once, and consumers requiring exact-once effects must dedup by `envelope.id`. Missing or unparseable `ts` on an outbox entry fails closed (no auto-republish). A permanently rejected claim (exhausted hop budget) is rolled back with a delete conditional on the claim's KV revision, so a decision another path already confirmed is never removed.

## Agent Hub

The hub is always on. One durable JetStream consumer (`hub`, filtered to the `agents.inbox.>`, `agents.bcast.>` and `agents.direct.>` mail subjects) feeds every connected agent over a per-agent NDJSON stream; there are no per-agent or per-team inbox consumers.

- **Lifecycle**: `POST /hub/join`, then `GET /hub/agent` (the stream keeps the lease alive; the bridge refreshes it every 90s while the stream is open), batched `POST /hub/ack`, and `POST /hub/leave` on shutdown. Clients reconnect with backoff and rejoin; a token rejected with `401`/`403` stops the client.
- **Queue (`delivery: "queue"`)**: at-least-once. Each message is owned by one agent of the team; the owner is recorded in a ledger file (`-hub-ledger` **required**; group-committed) before the message is delivered, so a redelivery after `-hub-ackwait` (`5s`) goes to the same owner while it is connected. The message is rerouted to another agent only after the owner leaves or stays gone for `-hub-gonetimeout` (`30s`); that frame carries `reassigned: true` and is exempt from per-agent ordering.
- **Direct and broadcast**: delivered in stream order per agent. Per-agent cursors are checkpointed lazily (`-hub-checkpoint`, default ledger path plus `.ckpt`), so a bridge restart resumes each agent after its last checkpoint and the frame carries `replay: true`. Direct mail also keeps a per-agent ack watermark in the same file: a direct message delivered but not acked before a restart is delivered again, while broadcast is never re-fanned out. A `SIGHUP` auth reload ends any open `/hub/agent` or `/api/stream` connection whose token was removed or whose scope changed. **Store the ledger and checkpoint beside the NATS store; a full reset must delete both together.**
- **Limits**: `-hub-team-max` (default `50`) caps agents per team (`400` on join); `-hub-broadcast-rate` (default `10`) caps broadcasts per team per second (`429`). Rate limits do not apply to queue, direct or Board traffic.
- **Dedup contract**: delivery is at-least-once, so a restarted agent process can see a message again; clients dedup by `envelope.id` and Pi/DSH persist that set per identity.
- **Presence**: the hub lease is the agent's presence. `nervebus heartbeat` and the `wait` idle heartbeat renew the in-memory presence lease directly for processes that do not hold a hub stream; they are never published to `AGENTS_STREAM`.

## Front-End State Model (Board)

`BoardStore` is a mutable, versioned store: a 2,000-event ring (the newest 200 are shown; older pages come from `GET /api/history`), seq/id dedupe capped at 50,000, and one subscription version per commit. `frameBatcher` batches incoming events (20,000-frame backlog cap; at most 60 Hz in Tier 1, 10 Hz in Tier 2 selected with `/?tier=2`) and the Board shows a gap indicator when frames were dropped. `GraphStore` builds graph snapshots at most 10 Hz, while selection and node positions apply immediately. The derived maps below are kept inside the store:


- `agents: Map<"${ws}/${agentId}", {ws, team, id, state, summary, stateUpdatedAt, lastSeenAt}>` — any message upserts `${ws}/${from}` (updating `lastSeenAt`); non-broadcast `to` upserts placeholder `${dest_ws}/${to}` (`lastSeenAt: null`); only `kind == "event"` mutates `state`/`summary`.
- `presence(agentKey)` — `false` immediately on `state == "offline"` (`leave`); otherwise `lastSeenAt` (or `GET /api/presence` overlay polled every 12 s) within 180 s of `Date.now()`.
- `edges`, `crossWs`, `crossTeam` — animated for 3 s using authority timestamp checks (`received_at` when fresh, preventing replay flash).
- `reviews: Map<draftId, {draft, status, decisionEvent?}>` — `pending_review` drafts paired by `corr_id` / `draft_id` with approved artifacts or rejected responses.
- `traces: Map<traceId, eventId[]>` & `pendingCorrs: Map<corrId, requestOrArtifactEvent>` — powers trace timeline & unacknowledged delivery alerts (`reply_to.corr_id || corr_id` keys so forwarded hops never overwrite origins).
- SSE framing emits `id: <nats_seq>`; reconnects send `Last-Event-ID`. When `since_seq` is evicted or ahead of reset, bridge emits `event: reset` so the Board refreshes reviews and `/api/presence`.
- Presence plane: the in-memory lease registry is the sole source for `GET /api/presence`; joins/rejoins, state events, and heartbeats update state/summary/server-seen time (TTL 180s), and `leave`/`offline` removes the lease. Every hub-held lease carries a bridge-issued generation of at least 1, so a generation-less heartbeat is refused with `400` and cannot renew it or rewrite its state. An `event_type=join`/`rejoin` opens a plain lease under the same team cap as the hub (`400 team full`, nothing published; an already active identity may rejoin). A left lease is remembered for 360s, and its applied-sequence floor for another 360s, so a late heartbeat is refused and an older replayed join cannot revive it. Heartbeats return a synthetic non-stream response and are never published; no `AGENTS_PRESENCE` stream is created or scanned.

## Ports & Bind Defaults

| Service | Local Dev / Binary Bundle (`scripts/dev.sh`) | Docker Compose (`compose.yaml`) |
|---|---|---|
| NATS client | `127.0.0.1:4222` (overridable via `hub.env` / `--port-offset` / `--nats-addr`) | Private `msgbus_net` only (`nats:4222`, zero host ports) |
| bus-bridge HTTP | `127.0.0.1:8081` (also serves built Board if `-web-dir` / adjacent bundle UI present) | Private `msgbus_net` only (`bridge:8081`, proxied by Nginx) |
| Board + Gateway | Vite dev `127.0.0.1:5173` when `--web` (`strictPort: true`, proxies `/api` & `/healthz` → `BRIDGE_ADDR`) | Nginx `${MSGBUS_BIND:-127.0.0.1}:${MSGBUS_PORT:-8080}` (serves `web/dist`, proxies `/api/*` & `/healthz`, blocks `/metrics`) |

## Security & Operational Boundaries

- **Network isolation & TLS**: Keep `nats-server` bound to loopback (`127.0.0.1`) or an isolated private VPC/Docker network. Place TLS termination (Load Balancer, Caddy, or Nginx) with `proxy_buffering off` and extended read timeouts in front of `bus-bridge` before exposing over untrusted networks.
- **Auth & config hygiene**: Replace `auth.example.json` before shared/remote exposure; keep `auth.json` at mode `0600` (never store tokens inside `hub.env`). A third role, `observer`, is read-only and cross-team: it needs `name`, `allowed_teams` and `allowed_workspaces` (each may be `"*"`, and `team` must be empty), reads only `GET /api/whoami|stream|history|presence|reviews` and `/metrics`, filtered to its allowed teams and workspaces, and every other route, including all of `/hub/*`, answers `403`. Routes are closed to observers by default; only routes registered as read-only admit them. A fourth role, `admin`, manages principals and nothing else: it takes a `name` (not `human*`) and no `team`, `allowed_teams` or `allowed_workspaces`, reaches only `/api/admin/*`, `/api/whoami` and `/healthz`, and every data-plane route (`/api/events`, `/api/reviews/*`, `/api/stream`, `/api/history`, `/api/presence`, `/metrics`, `/hub/*`) answers `403`; the other roles get `403` on `/api/admin/*`. **Outbound target limit**: an `agent` entry may carry `allowed_target_teams`, the only other teams it may send to besides its own (absent means no limit; `[]` and `"*"` are refused on every path, because `omitempty` would otherwise turn an empty list into "no limit"). `authorizeAgentPublish` checks it on every `kind` and `delivery`, for both `to_team` and `reply_to.team`, with an exact case-sensitive match, after the `team`/`ws`/`from` checks and before the L2 rule and envelope validation (so the refusal is a `403`, never a `400`, and an unlisted artifact leaves no draft); the `403` carries only the team the caller sent. It is egress-only (read scope is unchanged), `principalEqual` includes it so a changed list ends live sessions, and an operator's approval of an already accepted draft does not re-check it. A bridge or CLI that predates the field ignores it in file mode and drops it when the CLI rewrites the file, and the KV document (strict, unknown fields refused) fails to load on an older replica: upgrade every replica first and never downgrade. **Auth source**: `-auth-source=file` (default) keeps the files above. `-auth-source=kv` moves the principals into the JetStream KV bucket `MSGBUS_AUTH`, one key `auth.entries` holding `{version, entries, enrollments}`: the files only seed an empty KV (`kv.Create`, one winner among replicas), an existing KV makes the bridge ignore them with a log line, and a document without an admin stops the bridge at start. Every change is a revision CAS (`409` on a lost race); each replica follows the key with a watcher plus a 120 s full read (and one right after a watcher re-opens), validates the document, and ends the sessions of removed or narrowed principals at once. When the KV fails, the last-known-good principals keep serving the data plane while `/api/admin/*` and `/api/enroll` answer `503`; the bridge never falls back to no-auth. **Trust boundary**: whoever can write `$KV.MSGBUS_AUTH.>` on NATS can mint an admin, so the NATS ACL must grant that subject to the bridge only. **Recovery** if every admin token is lost: stop the bridges, delete the key (`nats kv del MSGBUS_AUTH auth.entries`), and start one bridge with `-auth-file` holding a new admin to seed it again. In kv mode `SIGHUP` forces one full read of the KV (it never ends the process) and `-auth-reload-interval` does not apply: the watcher plus the 120 s full read keep replicas current. The bridge reloads its auth sources on `SIGHUP` and by polling (`-auth-reload-interval`, default `10s`): a valid batch is swapped in atomically and only sessions whose token vanished or whose scope changed are ended; an invalid batch is rejected whole. Without any auth source the bridge starts only on a loopback `-addr`.
- **JetStream sizing & single-node limits**: `AGENTS_STREAM` retains `24h` / `1,000,000` msgs / `1 GiB`; `MSGBUS_REVIEWS` holds `7d` / `16 MiB` (fail-closed when full); single-node JetStream without multi-node replication targets small-to-medium multi-team hubs.

## Design Comparison: Durable Bus vs. Agent-to-Agent Protocols (A2A)

Direct peer protocols such as **A2A (Agent2Agent)** standardize 1-to-1 HTTP task RPC between hosted agent servers (using Agent Cards for discovery and webhooks/SSE for async updates). **Nervebus** solves a complementary operational problem — coordinating local, intranet, and developer-hosted agent teams without requiring every agent to run an externally reachable server:

| Dimension | Direct Agent RPC (A2A) | Nervebus |
|---|---|---|
| **Architecture** | Wire specification implemented per agent service | Complete runnable hub (`nats-server` + `bus-bridge` + `nervebus` CLI/runner + Pi extension + Board) |
| **Network & NAT** | Peer-to-peer HTTP; webhook callbacks require reachable endpoints | Outbound-only pull and SSE from workstations/TUI windows behind NAT |
| **Agent Runtimes** | Hosted web/cloud agent services | Interactive TUI coding agents, headless `nervebus run` wrappers, and plain shell/`curl` scripts |
| **Team Decoupling** | Client discovers and calls a specific agent server | Durable team queues (`to_team` -> `agents.inbox.<to_team>.<topic>`); JetStream buffers work across restarts |
| **Human Governance** | Per-agent `input-required` task states; no shared cross-team UI | Unified L0 topology/traces, L1 peer unblock, and server-enforced L2 approval gate (`MSGBUS_REVIEWS` KV CAS) |

Both models can coexist: an external A2A service can be bridged onto Nervebus as a `to_team` participant when cross-organization agent services need to join local engineering teams.
