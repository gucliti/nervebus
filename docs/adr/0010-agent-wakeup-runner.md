# ADR-0010: Agent Auto-Wakeup via Lightweight Pull Runner

- Status: accepted
- Date: 2026-12-17

## Context

`msgbus` uses a decentralized pull model (`GET /api/inbox` and `POST /api/inbox/ack`). `bus-bridge` never pushes to agent processes, and teams do not run a shared orchestrator or MCP server.

Pi Agents with shell access can publish events and pull inboxes on demand via `scripts/msgbus-cli.sh`. However, an idle Pi Agent cannot wake itself up when another team delivers an artifact or when an operator sends an L1 reply.

An automatic wakeup mechanism must satisfy four constraints:

1. **Low idle cost**: Avoid busy-loop polling that wastes CPU or memory when no messages arrive.
2. **Burst and cost control**: Prevent message spikes or deterministic failures from spawning unbounded Pi Agent runs or excessive LLM spend.
3. **Safe queue lifecycle**: Prevent silent message loss, shared-consumer races, and duplicate execution across crashes.
4. **Long-running turns**: Align multi-minute agent runs with JetStream `inboxAckWait` (`60s`).

## Decision

Keep `bus-bridge` pull-only and zero-push. Implement an optional, standalone Go pull runner (`cmd/runner` -> `bin/bus-runner`, static binary per ADR-0005, added to `Makefile` `build-go`/`clean` and covered by `make check` / `test-race`) deployed beside each team's Pi Agent host.

### 1. Consumer Ownership, Routing Scope, and Long-Polling

- **Dedicated consumer name (required)**: A team runner must configure an explicit runner-owned consumer name (for example, `runner-<name>`), never the `default` consumer used by `scripts/msgbus-cli.sh inbox-team`. Durable JetStream consumers are competing queues; sharing `default` with interactive CLI use steals messages and creates 60-second blind windows.
- **Routing scope (black-box team decoupling)**:
  - A **team runner** pulls `?team=<team>&consumer=<runner_consumer>` (`agents.inbox.<team>.>`), receiving cross-team deliverables and cross-team `response` receipts without exposing internal workspace or agent names to other teams.
  - A **per-agent runner** pulls `?ws=<ws>&agent=<agent>` (`agents.<ws>.msg.*.<agent>`), receiving same-workspace P2P messages and L1 human replies. Because cross-team `response` messages route to `agents.inbox.<to_team>.response` (ADR-0002 priority rule 3), they land in the team inbox, not the per-agent inbox.
  - Under the default wake filter (`artifact,request`), a team runner explicitly `ack`s and skips cross-team `response` receipts. Teams that want automatic wakeup on cross-team receipts opt in with `-wake-kinds artifact,request,response` (or a dedicated receipt consumer) and dispatch internally by `corr_id` / `trace_id` inside their own wrapper script.
- **Long-poll loop**: Pull with `wait=25s` (bounded by `maxInboxWait = 30s`) and `auto_ack=false`. Idle requests block server-side on JetStream `Fetch` and return an empty `200` on expiry, keeping idle CPU near zero and memory at a few MiB.
- **Client HTTP timeout**: The runner's HTTP read timeout must exceed `maxInboxWait` (default `45s`) so healthy idle polls are never misclassified as network errors.
- **Error backoff**: On network or `5xx` errors, apply capped exponential backoff (`1s` to `30s`).
- **Per-pull overhead note**: Each `GET /api/inbox` request currently calls `CreateOrUpdateConsumer` before fetching; this is negligible for small intranet fleets and can be cached if runner counts grow.

### 2. Wake Filter and Mandatory Disposal Policy

`GET /api/inbox` does not filter by `kind` on the server.

- The runner must define an explicit wake filter. Default: wake on `kind=artifact` and `kind=request` (with optional `artifact_type` allowlist).
- **Mandatory disposal of non-matching messages**: Any pulled message that does not match the wake filter (for example, `kind=response` receipts on an artifact-only runner) must be **explicitly `ack`ed and logged as skipped**. Leaving unwanted messages unacked causes JetStream to redeliver them `inboxMaxDeliver` (`5`) times and then terminalize them on that consumer.

### 3. Concurrency Cap, Backpressure, and Cost Guard

- **Per-host concurrency cap**: Enforce a fixed worker semaphore `max_concurrency` (default `1` to `3`). `max_concurrency` is per host; if two hosts share one team consumer name, combined concurrency is the sum of both hosts. For per-agent mode, run at most one runner per `ws`+`agent` (the consumer name is derived from `ws`+`agent` without a separate `consumer` parameter).
- **Demand-driven backpressure**: Call `GET /api/inbox` only when `available_slots > 0`, requesting `max = available_slots`. When all slots are busy, stop pulling; unfetched messages stay buffered safely in JetStream and do not consume `inboxMaxDeliver` attempts.
- **Rate and run limits**: Support `max_runs_per_minute` and per-run `run_timeout`.
- **Worst-case cost bound**: Without early failure classification (§4), one failing message can execute up to `inboxMaxDeliver * run_timeout` (`5 * run_timeout`).
- **Batch coalescing deferred**: Merging multiple messages by `trace_id` into one agent run is deferred. `ack_token` is per message and a pull batch is not trace-grouped, so partial failure inside a merged batch has ambiguous `nak` semantics.

### 4. Execution, Failure Classification, and Persistent Deduplication

- **Envelope handoff**: Pass only the `envelope` JSON (never `ack_token`) to the child Pi Agent over `stdin` (envelopes are `<= 64 KiB`). If a temp file is used, create it with mode `0600` and remove it on exit.
- **Persistent deduplication (per-host best-effort)**: Record completed `envelope.id` values in a bounded local state file (default `2048` entries, surviving runner restarts and retaining at least `inboxMaxDeliver * AckWait` plus margin). If a pulled `envelope.id` is already recorded as completed, **immediately `ack` and log** without invoking the agent. This dedup file is per-host and bounded (not cross-host exactly-once); end-to-end delivery remains at-least-once.
- **Bridge prerequisite (`num_delivered` and `max_deliver`)**: Extend `GET /api/inbox` to include `max_deliver` at the response level and `num_delivered` per item (from JetStream `msg.Metadata().NumDelivered`) so the runner can clamp `max_retries` to the consumer's real `MaxDeliver` and distinguish first delivery from final retry.
- **Failure classification**: Each team's agent wrapper is responsible for mapping its own failure modes onto this exit-code contract:
  - Exit `0`: persist `envelope.id` to the local dedup file, then call `POST /api/inbox/ack` with `action: "ack"`.
  - Deterministic failure (configured permanent-error exit code, default exit `2`): **call `ack` immediately and log/alert** so broken tasks do not burn repeated LLM turns.
  - Transient failure (other non-zero exit or `run_timeout`): clamp `max_retries` to `max_deliver` (`inboxMaxDeliver = 5`); if `num_delivered < max_retries`, call `POST /api/inbox/ack` with `action: "nak"`; on the final attempt, call `ack` and emit an alert log so operators see the failure explicitly.

### 5. Long-Running Turns (`+WPI` Heartbeat and Crash Recovery)

Current bridge inbox consumers use `inboxAckWait = 60s`, which is shorter than many Pi Agent coding turns.

- **Bridge prerequisite (`in_progress`)**: Extend `POST /api/inbox/ack` to accept `action: "in_progress"`, sending JetStream `+WPI` via fire-and-forget `Publish` (not `Request`) on the validated ack reply subject.
- **Heartbeat and liveness**: While the child Pi Agent process is alive, the runner sends `action: "in_progress"` every `20s–30s`. `+WPI` is also the crash-recovery signal: if the runner dies mid-turn, heartbeats stop, `inboxAckWait` expires after `60s`, and JetStream redelivers the message automatically.

### 6. Delivery Guarantees, Security, Observability, and MCP

- **Delivery guarantees**: End-to-end at-least-once within JetStream retention (`24h` / `10,000` msgs / `64 MiB`). Redelivery can reorder messages; idempotency for external side effects inside agent runs remains each team's responsibility (ADR-0007). After a long stall or offline window, backlog drains at `max_concurrency` throughput up to the stream retention ceiling.
- **Token scope**: The runner's team `agent` token can both pull and `ack`/`nak` the team inbox. Store the token with `0600` permissions and treat the runner host as part of the team trust boundary.
- **Observability**: Emit structured JSON logs per pull, skip, dedup hit, run start/finish, and ack/nak with `envelope.id`, `trace_id`, `num_delivered`, duration, and exit code. Queue depth and run-duration metrics ride on ADR-0009.
- **No MCP dependency**: Shell-capable Pi Agents continue using `scripts/msgbus-cli.sh` or direct HTTP. A local stdio MCP wrapper remains optional only for sandboxed clients without shell access.

## Alternatives Considered

- **Persistent SSE client (`GET /api/stream`) as wakeup trigger**: Rejected. SSE is a read-only observation view with a default 200-message replay window and no ack, competing-consumer, or redelivery semantics. `GET /api/inbox` + `POST /api/inbox/ack` is the only consumer model matching durable at-least-once work execution.

## Verification Plan

Before accepting implementation, cover the following scenarios with real-NATS integration tests under `go test -race`:

1. Long-poll wake on incoming artifact and `ack` on exit `0`.
2. Filter disposal: non-matching message (e.g. `kind=response`) is explicitly `ack`ed and never redelivered.
3. Backpressure: full `max_concurrency` stops pulling; freeing a slot drains buffered JetStream messages without loss.
4. `+WPI` lifecycle: periodic `in_progress` prevents redelivery past `AckWait`; killing the runner stops `+WPI` and triggers redelivery.
5. Crash-before-ack dedup: runner restart loads the local dedup file, immediately `ack`s a redelivered `envelope.id`, and does not re-run the agent.
6. Failure classification: transient failure `nak`s up to retry cap; deterministic exit code `ack`s immediately without burning remaining attempts.
7. Cross-team receipt wakeup: Team B replies to Team A's cross-team `request` via `agents.inbox.<teamA>.response`, waking Team A's opt-in team runner (`-wake-kinds artifact,request,response`) with the matching `corr_id`.

## Consequences

- + Keeps `bus-bridge` stateless and pull-only with no agent registry or server push state.
- + Bounds local resource usage and LLM spend via hard concurrency limits, failure classification, rate caps, and JetStream backpressure.
- + Works across teams and agent frameworks with zero changes inside Pi Agent internals.
- - Requires two small bridge API additions: `action: "in_progress"` (`+WPI`) on `POST /api/inbox/ack`, and `num_delivered`/`max_deliver` on `GET /api/inbox`.
- - Adds one small local Go daemon per host to supervise (for example, `systemd` or container sidecar) plus a local dedup state file.
