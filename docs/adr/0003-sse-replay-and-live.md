# ADR-0003: SSE replay + live tail via a single ephemeral JetStream OrderedConsumer

- Status: accepted
- Date: 2026-12-16

## Context

`GET /api/stream` must (a) replay history (`Last-Event-ID` / `since_seq` or `last_n`, default 200) and (b) then keep pushing live messages, over one SSE connection, with proper backpressure, client-disconnect handling, and heartbeats.

Options:

1. Two phases: read history with a one-shot consumer, then open a live subscription. Two code paths, a gap/dup risk at the seam.
2. Legacy ephemeral push consumer (`js.Subscribe`). Deprecated in `nats.go/jetstream` and prone to `SlowConsumer` drops when browser tabs stall.
3. One ephemeral JetStream `OrderedConsumer` (`stream.OrderedConsumer` in `github.com/nats-io/nats.go/jetstream`) with `DeliverByStartSequencePolicy` / `DeliverAllPolicy`, consumed via `cons.Messages()` (`Next()`), which naturally replays from the computed start sequence and continues live.

## Decision

Option 3.

### Replay start-sequence computation (overflow- and empty-stream-safe)

Read stream state (`FirstSeq`, `LastSeq`, `Msgs`) and parse cursor precedence: `Last-Event-ID` HTTP header → `?since_seq=` query param (distinguishing explicit `0` from omitted) → `?last_n=` query param (default `200`, clamped to `[1, 2000]`).

1. **Empty stream (`Msgs == 0`)**: use `DeliverAllPolicy` (avoids invalid `OptStartSeq: 0`; delivers from seq 1 once messages arrive).
2. **`since_seq` / `Last-Event-ID` provided**:
   - If `since_seq > LastSeq` (stream was reset/recreated): fall back to `last_n` replay instead of stalling forever waiting for an unreachable sequence.
   - Otherwise: `startSeq = max(since_seq + 1, FirstSeq)` with `DeliverByStartSequencePolicy`.
3. **`last_n` (or neither provided)**:
   - Avoid `uint64` underflow: if `LastSeq >= last_n`, `startSeq = max(LastSeq - last_n + 1, FirstSeq)`, else `startSeq = FirstSeq`; use `DeliverByStartSequencePolicy`.

### SSE framing, defensive egress, and HTTP hygiene

- **SSE framing**:
  - `id: <nats_seq>` (the uint64 JetStream stream sequence, so browser `EventSource` automatically sends `Last-Event-ID: <nats_seq>` on reconnect and the stateless bridge maps it directly to `since_seq`).
  - `event: msg`
  - `data: <envelope JSON>` (carries `envelope.id` for front-end dedup per ADR-0004).
- **Defensive egress for direct NATS publishers**: because uncontrolled agents bypass `POST /api/events`, the SSE loop validates JSON (logging and skipping malformed frames without breaking the stream) and backfills missing `id` (`seq_<nats_seq>`) and missing `ts` (from JetStream `msg.Metadata().Timestamp`).
- **Headers & flushing**: set `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`; clear the per-request write deadline (`WriteTimeout: 0` or `http.ResponseController.SetWriteDeadline(time.Time{})`); immediately flush an initial `: connected\n\n` comment so `EventSource.onopen` fires even on an empty stream.
- **Heartbeat & concurrency**: a single goroutine owns `http.ResponseWriter` writes, using `select` over incoming messages, `r.Context().Done()`, and a 15s `time.Timer` reset after each emitted event (emits `: ping\n\n` only when idle).
- **Disconnect cleanup**: cancelling `r.Context()` stops the `MessagesContext` iterator and lets JetStream clean up the ephemeral `OrderedConsumer` automatically.
- **CORS & Auth**: allow `Authorization`, `Content-Type`, and `Last-Event-ID` in `Access-Control-Allow-Headers` for origins matching `-cors-origins`, and handle `OPTIONS` preflight. Cookie authentication is disabled to prevent CSRF; authenticated SSE clients use `fetch` with `Authorization: Bearer`.

## Consequences

- + One code path for replay and live; no duplicate/missing window at the seam.
- + Pull-based `OrderedConsumer` provides natural backpressure to slow SSE clients and automatic sequence-gap recovery.
- + SSE `id: <nats_seq>` makes `Last-Event-ID` reconnect truly stateless and resilient to stream resets.
- + Ephemeral consumer means no persistent-consumer bookkeeping and automatic cleanup.
- - Each SSE client holds one consumer; for an MVP with a handful of clients this is fine. (JetStream caps concurrent consumers per stream at 250 by default — well above MVP scale.)
- - If chatty non-event traffic exceeds `last_n` (200), older agent `kind == "event"` state messages may fall outside initial replay. Acceptable for MVP; if needed later, a `DeliverLastPerSubjectPolicy` snapshot over `agents.*.evt.>` (at most 5 states × N agents) can be emitted before the ordered tail without adding bridge state.
