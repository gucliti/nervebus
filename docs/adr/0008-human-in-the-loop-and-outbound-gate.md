# ADR-0008: Human-in-the-Loop model (L0 Observation, L1 Peer Reply, L2 Outbound Approval Gate)

- Status: accepted
- Date: 2026-12-16

## Context

Humans need a visual Board to observe multi-agent message flow and intervene when necessary, **without** turning the bus into a centralized orchestrator and **without** assuming control over other teams' Pi Agents.

Two real operational needs emerge:
1. Unblocking our own agents when they enter `state: "blocked"` or `error`.
2. Preventing unverified or hallucinated outputs from our agents from being dumped directly into another team's inbox.

## Decision

Model humans as **peer nodes on the same bus** (`from: "human"` or `from: "human_<name>"`, `role: "operator"`), using the exact same envelope protocol and `POST /api/events` endpoint, structured in three progressive layers — all included in the design and derived purely from the JetStream event log:

### L0 — Visual Observation Board (read-only baseline)

- Two-level drill-down topology (Team / Workspace overview → Workspace Agent flow) plus Inspector Drawer.
- Trace & correlation visibility: filter events by `trace_id`, pair `request ↔ response` via `corr_id`, and highlight:
  - Agents in `blocked` or `error` state;
  - Pending cross-team deliveries / requests that have not yet received a matching `corr_id` response;
  - Artifacts awaiting human review (L2 queue).

### L1 — Peer Reply & Unblock (no protocol change)

- From the Inspector Drawer on any event (typically a `blocked` state or a local agent's question), a human can compose and send a standard envelope via `POST /api/events` with `from: "human"` (or operator ID), auto-populating `ws`, `team`, `to`, `trace_id`, and `corr_id`.
- The reply routes via normal P2P subject `agents.<ws>.msg.human.<agent>` so our Pi Agent picks it up from its inbox (`GET /api/inbox?ws=...&agent=...`) and resumes work.
- Humans may also manually dispatch a `request` or `artifact` to any workspace or team inbox via the same composer.

### L2 — Outbound Approval Gate (protecting cross-team boundaries)

Because we cannot control downstream teams' Pi Agents, human review sits at **our own outbound boundary**:

1. **Draft submission (server-enforced for artifacts)**: When auth is enabled, `agent` tokens cannot publish cross-team `kind: "artifact"` directly; they must set `state: "pending_review"`. Cross-team `request` and `response` messages remain allowed for autonomous agent coordination.
   - Routing sends drafts to **`agents.<ws>.review.<from>.<topic>`** (inside the sender's workspace), keeping them out of `agents.inbox.<to_team>.>`.
2. **Approve & Forward (`POST /api/reviews/{draftId}/approve`, operator-only)**:
   - The bridge loads the immutable draft from the `MSGBUS_REVIEWS` JetStream KV bucket (falling back to `AGENTS_STREAM` for direct-NATS publishers such as `cmd/sim`), atomically claims `dec.<draftId>` via KV `Create` (CAS — concurrent approve/reject returns `409`), stamps `approved_by` from the authenticated operator principal, clears `state`, sets `draft_id: draft.id` (preserving the sender's `corr_id` if provided, else defaulting `corr_id` to `draft.id`), and publishes to **`agents.inbox.<to_team>.<topic>`** with deterministic ID `evt_apv_<draftId>`.
   - The Board loads full queue state via `GET /api/reviews` and transitions drafts to `approved` only when a matching artifact carries `approved_by`.
3. **Reject / Request Revision (`POST /api/reviews/{draftId}/reject`, operator-only)**:
   - The bridge loads the pending draft, atomically claims `dec.<draftId>` via KV `Create` (CAS — concurrent approve/reject returns `409`), and publishes `kind: "response"`, `state: "rejected"`, `rejected_by: <operator>`, `draft_id: draft.id`, `corr_id: draft.corr_id || draft.id`, `from: <operator>`, `to: draft.from` to `agents.<draft.ws>.msg.<operator>.<draft.from>`.
   - Both `deriveReviews` and the Board transition the draft to `rejected` only when a matching response carries `rejected_by`.

## Consequences

- + Zero external database or bridge-local state: `MSGBUS_REVIEWS` lives inside the same NATS JetStream server (`7d` TTL, `16 MiB` cap), so HTTP-submitted drafts and operator decisions survive beyond `AGENTS_STREAM`'s `24h / 10k` retention window and concurrent approve/reject requests resolve atomically (`409` to losers).
- + Crash-safe outbox healing: KV decision claims start with `pending_publish: true` (omitted once published and on legacy records, so upgrades do not replay historical decisions), publish using a request-detached timeout context (`context.WithoutCancel`), keep the claim on transient publish failure instead of unconditionally deleting it, and self-heal on startup or `GET /api/reviews` via deterministic IDs.
- + Single authoritative decision path: generic `POST /api/events` rejects `approved_by`, `rejected_by`, and `state: "rejected"` for all callers; only `/api/reviews/{draftId}/approve|reject` can record review decisions.
- + Respects team boundaries: unapproved drafts never leak to downstream teams' inboxes, and humans never need invasive control over other teams' agents.
- + Every human decision (unblock reply, approval, rejection) is recorded in JetStream alongside agent messages under the same `trace_id`, with server-stamped operator identity (`approved_by` / `rejected_by`).
- + `GET /api/reviews` merges `MSGBUS_REVIEWS` KV entries with any direct-NATS drafts on `AGENTS_STREAM`, and snapshot or KV scan timeouts/cancellations return an explicit `503` error instead of partial results.
- - L2 server enforcement applies to cross-team `kind: "artifact"` on the authenticated HTTP bridge path only (`-auth-file`; `--no-auth` mode treats all callers as operators). **Accepted risk**: cross-team `request`/`response` messages and their `payload` remain ungated by design, because agents within a team are trusted and autonomous coordination is a goal. Long-term compliance archival requires external export (ADR-0009).
- - Review decisions are final: `approve`/`reject` return `409` unless the draft is still `pending`, and `pending_review` requires a cross-team `to_team`.
