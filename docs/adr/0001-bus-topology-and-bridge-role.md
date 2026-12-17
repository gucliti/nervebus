# ADR-0001: NATS JetStream as single source of truth; Go bridge is a sidecar, not an orchestrator

- Status: accepted
- Date: 2026-12-16

## Context

Headless agents (independent Pi Agent instances) must not be strongly controlled by a single orchestrator. They join a message bus as independent nodes. A web front-end observes and interacts with the bus in real time, showing workspace topology and per-agent message flow.

Candidate topologies:

1. Bridge holds all state (agents, messages); NATS is only transport.
2. NATS JetStream holds all state; bridge is a stateless sidecar (ingest + fan-out).
3. No JetStream; bridge re-implements replay with in-memory ring buffers.

## Decision

Option 2.

- NATS Server runs as a single local binary (`bin/nats-server`, bound to `127.0.0.1:4222` by default) with JetStream enabled and file storage under `./jetstream` (configurable via `-sd`).
- One stream `AGENTS_STREAM`, subjects `agents.>`, `LimitsPolicy`, `MaxAge 24h`, `MaxMsgs 10000`, `MaxBytes 64MiB`, `MaxMsgSize 64KiB`, `Duplicates 5m`, file storage.
- Both `bus-bridge` and `cmd/sim` idempotently bootstrap `AGENTS_STREAM` (`CreateOrUpdateStream`) on startup via shared `internal/bus`, retrying with backoff if NATS is still starting.
- The Go bridge (`bus-bridge`, bound to `127.0.0.1:8081` by default, configurable for intranet use) is a thin HTTP gateway doing four stateless things:
  1. `POST /api/events` — enforce `64 KiB` body limit, validate the JSON envelope, subject tokens, and team token boundary (ADR-0007), fill missing `id`/`ts`, map to a NATS subject, publish to JetStream with `Nats-Msg-Id: <id>`, return `202 {id, subject, seq, duplicate}`.
  2. `GET /api/inbox` & `POST /api/inbox/ack` — stateless durable pull & explicit ack proxy over JetStream so independent Pi Agents in other teams can reliably consume their own inbox over intranet HTTP without MCP or NATS SDKs (ADR-0007).
  3. `GET /api/stream` — SSE: replay (via `Last-Event-ID` / `since_seq` / `last_n`, default 200) then live tail, from one ephemeral JetStream `OrderedConsumer` (ADR-0003).
  4. `GET /healthz` (verifies active NATS connection and stream reachability; returns `503` if degraded) + CORS (including `OPTIONS` preflight, `Authorization`, and `Last-Event-ID` headers).
- The bridge is **completely stateless**: no agent state, no routing table, no in-memory dedup cache, no in-memory ack map, no approval database, no orchestration logic. Agent state and L2 review queues are *derived* by consumers (front-end reducer) from the event log (ADR-0004, ADR-0008).
- Graceful shutdown: on `SIGINT`/`SIGTERM`, cancel active SSE stream contexts before `http.Server.Shutdown`, then drain the NATS connection.
- Uncontrolled agents may also publish directly to NATS (the simulator does this); the bridge's HTTP entry is the *trusted* path, not the only path.

## Consequences

- + The bus is the source of truth: any consumer (front-end, other bridges, human tooling) can replay the same history.
- + Bridge is trivially restartable and completely stateless; crash or restart loses nothing (including dedup window, which lives in JetStream).
- + "Agent state" (idle/working/blocked/done/error) is a derived view = the latest `kind=="event"` with non-empty `state` per agent. No extra API needed.
- - The bridge cannot answer "who is online" directly; the front-end infers presence from recent events (TTL window).
- - JetStream file storage under `./jetstream` must survive restarts for the 24h replay promise.
