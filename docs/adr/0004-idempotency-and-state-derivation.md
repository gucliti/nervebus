# ADR-0004: Idempotency, state derivation, and presence TTL

- Status: accepted
- Date: 2026-12-16

## Context

The bus is an append-only log; the same logical event may be delivered twice (producer retry, SSE reconnect with overlapping replay). Consumers must be idempotent. Also, "agent state" and "agent online" are not stored anywhere — they must be derived from the log.

## Decision

### Idempotent dedup (two layers, zero bridge state)

- **Bus / Ingest path (JetStream native dedup)**: `AGENTS_STREAM` enables `Duplicates: 5m`. When `POST /api/events` publishes to JetStream, the bridge sets `Nats-Msg-Id` via `jetstream.WithMsgID(env.ID)` (auto-generating `evt_<16 hex>` if `id` is omitted). JetStream atomically rejects duplicate `id`s within the duplicate window and returns `ack.Duplicate == true`; the bridge returns `202 {"id", "subject", "seq", "duplicate": ack.Duplicate}` without keeping any in-memory LRU. Direct NATS publishers (including `cmd/sim`) should also pass `jetstream.WithMsgID(env.ID)`.
- **Front-end (read path)**: a single insertion-ordered `Map<string, Envelope>` in the reducer (bounded to 10,000 entries, FIFO-evicting the oldest key) provides both O(1) duplicate suppression and bounded event history.
- Dedup key is always `envelope.id`, never the NATS sequence (sequence resets if the stream is recreated; NATS sequence is used solely for SSE `Last-Event-ID` cursor resumption).

### State derivation & presence

- **Agent identity**: keyed by `${ws}/${agent_id}` so agents sharing a role name in different workspaces do not collide.
- **Node upsert & presence**:
  - Any message upserts `${ws}/${from}` into `agents` (default `state: "unknown"` if no `kind == "event"` has been seen) and updates `lastSeenAt` from `envelope.ts`.
  - If `to` names a specific peer (not `""`, `"*"`, or `"broadcast"`), upsert a placeholder `${dest_ws}/${to}` (`state: "unknown"`, `lastSeenAt: null`) if absent so edges never dangle — receiving a message does **not** mark `to` online.
  - **Presence (online)**: an agent is "online" iff `lastSeenAt != null` and `Date.now() - Date.parse(lastSeenAt) <= 120_000` (refreshed on a 5 s tick). Workspace cards show online agent count from this map.
- **State transitions**: only `kind == "event"` with non-empty `state` mutates `agent.state`, `summary`, and `stateUpdatedAt`. Because `OrderedConsumer` delivers strictly in stream order and duplicates are dropped by `envelope.id` first, applying transitions in stream arrival order avoids both cross-host clock-skew inversions and post-stream-reset sequence lockups.
- **Edge animations**: `activeUntil` (3 s pulse) is only armed when `Date.now() - Date.parse(envelope.ts) < 3_000`, preventing historical replay on page load from flashing old edges; a short UI timer clears expired pulses promptly.
- **Review queue & pending receipts (L0/L2 derivation)**:
  - `kind == "artifact"` with `state == "pending_review"` enters `reviews[env.id] = { draft: env, status: "pending" }`.
  - A subsequent delivered `kind == "artifact"` (without `pending_review`) whose `corr_id` matches a draft transitions it to `"approved"`; a `kind == "response"` with `state == "rejected"` and matching `corr_id` transitions it to `"rejected"`.
  - Cross-team artifacts and requests with a `corr_id` are tracked as pending receipts until a `kind == "response"` with the same `corr_id` arrives.
- No server-side presence or approval store — consistent with ADR-0001 and ADR-0008 (bridge is completely stateless).

## Consequences

- + Reconnects and producer retries are safe end-to-end, even across bridge restarts or multiple bridge replicas.
- + Bridge holds zero in-memory state (no LRU poisoning on transient publish errors, no restart gap).
- + State is a pure function of the log — replaying the stream from scratch reproduces the same UI.
- - JetStream dedup covers the 5 m `Duplicates` window; retries arriving after 5 m may append a second log entry, still safely deduplicated by the front-end `Map` on `envelope.id`.
- - The 120 s presence TTL is a heuristic: a genuinely idle agent looks "offline" after 2 min. Acceptable for an MVP console; a future `state: idle` heartbeat from agents would fix it cleanly.
