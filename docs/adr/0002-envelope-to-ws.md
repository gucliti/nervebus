# ADR-0002: Message envelope — `to_ws`, `to_team`, and subject routing rules

- Status: accepted
- Date: 2026-12-16

## Context

Subject spec (all under `AGENTS_STREAM`'s `agents.>`):

- State event: `agents.<ws>.evt.<from>.<state>`
- Outbound review draft (L2): `agents.<ws>.review.<from>.<topic>`
- Cross-team inbox: `agents.inbox.<to_team>.<topic>`
- Workspace broadcast: `agents.<dest_ws>.ws.<kind>`
- Intra-team P2P: `agents.<dest_ws>.msg.<from>.<to>`

The envelope originally had a single `ws` field (sender's workspace). Two cross-boundary routing needs emerged:
1. Cross-workspace messaging within a team (e.g., `web_ui` → `core_api`), where routing under the sender's `ws` prevented target-workspace subscribers from receiving incoming messages.
2. Cross-team artifact delivery to independent Pi Agents owned by another team (ADR-0007), where upstream senders must address a target `team` without knowing that team's internal agent names, plus an optional L2 outbound review gate (ADR-0008).

## Decision

Extend the envelope with optional `to_ws`, `to_team`, `artifact_type`, and `approved_by`, with strict priority routing:

- `ws` = sender's workspace (required; reserved literal `"inbox"` is forbidden).
- `to_ws` = optional target workspace; absent ⇒ `dest_ws = ws`.
- `team` = sender's team (required for cross-team delivery and authenticated bridge mode; defaults to `ws` in local `--no-auth` mode).
- `to_team` = optional target team for cross-team inbox delivery (ADR-0007); never auto-filled.
- `artifact_type` = optional semantic token for `kind == "artifact"` (e.g., `openapi_spec`, `markdown_report`); sets `<topic> = artifact_type || kind`.
- **Subject routing** (shared in `internal/bus`, evaluated in order):
  1. `kind == "event"` → `agents.<ws>.evt.<from>.<state>` (always sender's `ws`).
  2. `kind == "artifact"` and `state == "pending_review"` → `agents.<ws>.review.<from>.<topic>` (stays inside sender's `ws` until operator approves, ADR-0008).
  3. `to_team != ""` and `to_team != team` → `agents.inbox.<to_team>.<topic>` (decoupled cross-team inbox, ADR-0007).
  4. `to == ""` or `to == "*"` or `to == "broadcast"` → `agents.<dest_ws>.ws.<kind>`.
  5. Otherwise → `agents.<dest_ws>.msg.<from>.<to>`.
- **Validation** (enforced on HTTP ingest and shared via `internal/bus`):
  - Every subject token (`team`, `to_team`, `ws`, `to_ws`, `from`, `to` except literal `"*"`, `artifact_type`, `state` when present) must match `^[a-zA-Z0-9_-]{1,64}$` to prevent NATS wildcard (`*`, `>`) or delimiter (`.`) injection.
  - `ws != "inbox"`.
  - `kind` is required (`request | response | event | artifact`).
  - `state` is required when `kind == "event"` (`idle | working | blocked | done | error`); optional `"pending_review"` on `artifact`; optional `"rejected"` on `response`.
  - `to` is required for intra-team `request` and `response`, and optional for `event`, `artifact`, and cross-team `to_team` deliveries.
- **Agent identity**: agents are scoped by workspace (`${ws}/${agent_id}`), so identical role names in different workspaces do not collide.

## Consequences

- + Intra-team cross-workspace and inter-team edges in the topology view are explicit and immediate — no cold-start delay, no registry divergence.
- + Cross-team senders address `to_team` (and `artifact_type`) without coupling to downstream teams' internal Pi Agent names, while L2 `pending_review` drafts remain isolated inside the sender's workspace.
- + Backward compatible: local producers omitting `to_ws` and `to_team` route under `ws` as before.
- - Consumers must remember: `ws`/`team` = source, `to_ws`/`to_team` = destination.
- - The bus itself does not enforce that `to` exists inside `to_ws` or that a consumer is active on `to_team`; JetStream retains undelivered inbox messages up to stream limits.
