# ADR-0006: Simulator publishes directly to NATS; curl example uses the bridge HTTP entry

- Status: accepted
- Date: 2026-12-16

## Context

The core idea is that headless agents are *uncontrolled* nodes — they are not required to go through the bridge. The MVP must prove both access paths work:

1. Direct NATS publish (the "uncontrolled agent" path, also exercises JetStream persistence).
2. `POST /api/events` via the bridge (the "trusted entry" path, with validation + id/ts auto-fill).

## Decision

- The simulator (`cmd/sim`) is a small Go tool that connects to NATS, idempotently ensures `AGENTS_STREAM` exists, and publishes envelopes **directly via JetStream** (`js.Publish` with `jetstream.WithMsgID(env.ID)` — not core `nc.Publish`) to the subjects defined in ADR-0002.
- Both `cmd/bridge` and `cmd/sim` import a shared `internal/bus` Go package for the envelope struct, validation, subject mapping, and stream bootstrap.
- The simulator models agents across two teams and workspaces (e.g., `pi_frontend` and `pi_qa` in `team: frontend-squad`, `ws: web_ui`; `pi_api` in `team: platform-team`, `ws: core_api`) across multi-turn collaboration: intra-team requests/responses, state transitions (`idle` → `working` → `blocked` / `done` / `error`), an L2 `pending_review` artifact draft awaiting Board approval, and a cross-team artifact delivered via `to_team` to `agents.inbox.<to_team>.<artifact_type>` with a `corr_id` receipt response.
- The README provides `curl` examples for real Pi Agent integration over intranet HTTP: posting an event (`POST /api/events`), pulling a team inbox (`GET /api/inbox`), and acknowledging delivery (`POST /api/inbox/ack`).
- The simulator is deterministic-ish (fixed script with small delays), loops, and exits cleanly on SIGINT.

## Consequences

- + Both ingestion paths are exercised by the MVP, not just the HTTP one.
- + Using `js.Publish` verifies JetStream persistence and `Nats-Msg-Id` dedup even when the bridge is down (agents keep talking; the UI catches up on reconnect via replay).
- + Sharing `internal/bus` eliminates subject-mapping drift between `cmd/bridge` and `cmd/sim`.
- - External non-Go direct NATS publishers (future real agents not using HTTP) still need to follow the documented subject rules in ADR-0002.
