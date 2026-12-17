# ADR-0007: Cross-team artifact delivery, durable HTTP inbox, and team permission boundaries

- Status: accepted
- Date: 2026-12-16

## Context

The core requirement is delivering outputs (`kind: "artifact"` and cross-team requests/responses) from our own Pi Agents to **other teams' independent Pi Agents** that we do not control:

- Other teams run their own Pi Agents internally; upstream senders must not hardcode or depend on another team's internal agent names.
- Intranet HTTP is available across teams, whereas MCP integration is currently restricted for security reasons.
- Other teams' agents may be offline or busy when an output is published; deliverables should be retained for at-least-once delivery within the stream's configured retention window (`24h / 10,000 msgs / 64 MiB`, `MaxDeliver: 5`).
- Teams require isolation: Team A may deliver outputs into Team B's inbox, but must not spoof Team B's identity or read Team B's internal traffic or inbox.

## Decision

### 1. Team-level inbox routing (decoupled from internal agent names)

- Add optional `to_team` and `artifact_type` fields to the envelope (see ADR-0002 for full routing precedence).
- When `to_team` is set and `to_team != team` (and the message is not held in `pending_review`, see ADR-0008), the message routes to:
  ```
  agents.inbox.<to_team>.<topic>
  ```
  where `<topic>` is `artifact_type` if present, otherwise `kind`.
- The reserved token `inbox` is forbidden as a `ws` name so `agents.inbox.<team>.>` never collides with workspace subjects `agents.<ws>.>`.
- Target-team agents acknowledge receipt or reply by posting `kind: "response"` with `to_team: <sender_team>` and matching `corr_id` / `trace_id`.

### 2. Artifact contract (signaling plane, not blob store)

- JetStream remains a signaling and metadata plane (`MaxMsgSize: 64 KiB`).
- For `kind == "artifact"`:
  - `artifact_type` (optional token, e.g. `markdown_report`, `openapi_spec`, `git_diff`, `json_data`) classifies the output and drives inbox topic routing.
  - Small outputs (`< 64 KiB` total envelope) may be inlined in `payload`.
  - Large outputs (files, diffs, builds, datasets) use structured `refs` entries:
    ```json
    { "uri": "https://.../report.md", "content_type": "text/markdown", "sha256": "...", "title": "API Spec v2" }
    ```
    pointing to shared intranet HTTP storage, Git, or object storage.

### 3. Stateless durable HTTP inbox on `bus-bridge`

To let independent Pi Agents integrate over plain intranet HTTP (without NATS client libraries or MCP), `bus-bridge` exposes two thin endpoints backed directly by JetStream durable pull consumers:

1. **`GET /api/inbox`** — pull up to `max` (default 10, max 50) pending messages with optional long-poll `wait` (default `0s`, max `30s`), returning `Cache-Control: no-store`:
   - **Team inbox mode**: `?team=<team>&consumer=<name>` → JetStream durable pull consumer `inb_<len(team)>_<team>_<name>` (default `<name> = "default"`, `AckExplicitPolicy`, `AckWait: 60s`, `MaxDeliver: 5`) filtering `agents.inbox.<team>.>`. Length-prefixing prevents parsing ambiguity when tokens contain underscores.
   - **Agent P2P inbox mode** (for local agents receiving P2P messages or L1 human replies): `?ws=<ws>&agent=<agent_id>` → durable pull consumer `agt_<len(ws)>_<ws>_<agent_id>` filtering `agents.<ws>.msg.*.<agent_id>`.
   - Returns `{ "messages": [{ "seq", "subject", "ack_token", "envelope" }] }`.
   - Optional `?auto_ack=true` acknowledges immediately for simple scripts (at-most-once); default is explicit ack (at-least-once).
2. **`POST /api/inbox/ack`** — body `{ "ack_token": "...", "action": "ack" | "nak" }`:
   - `ack_token` wraps the JetStream message reply subject (`$JS.ACK.AGENTS_STREAM.<consumer>...`).
   - The bridge validates that the subject strictly matches `^\$JS\.ACK\.AGENTS_STREAM\.<authorized_consumer>\.` before publishing `+ACK` (with `nc.Request` double-ack) or `-NAK` to NATS.
   - Because JetStream acks are pure NATS publishes to the reply subject, **`bus-bridge` holds zero in-memory ack state** and remains fully stateless across restarts.

### 4. Lightweight team permission boundary

- `bus-bridge` supports an optional static token map (via `-auth-file` / `BRIDGE_AUTH_FILE`) mapping Bearer token → `{ name, team, allowed_workspaces, role: "agent" | "operator" }` (disabled only in local dev with `--no-auth`, no cookie fallback):
  - **`POST /api/events`**: `envelope.team` must match the caller's token `team`, `agent` tokens cannot spoof `human*` senders or set `approved_by`, and cross-team `artifact` publishes from agents must use `state: "pending_review"` (ADR-0008). Cross-team `request` and `response` messages remain allowed.
  - **`GET /api/inbox` & `POST /api/inbox/ack`**: callers may only read/ack their own `team` inbox or their own `allowed_workspaces` agent inboxes (`403` otherwise).
  - **`GET /api/stream`**: requires `role: "operator"` for global Board visibility (or filters to caller's own `team` if given an agent token).
- HTTP `POST` endpoints enforce `Content-Type: application/json`, and CORS uses an explicit `-cors-origins` allowlist.
- Keep `nats-server` bound to loopback (`127.0.0.1`) unless NATS user pub/sub permissions are separately configured (see ADR-0009).

## Consequences

- + Completely decouples teams: Team A delivers outputs to `to_team` without knowing or controlling Team B's Pi Agents.
- + Plain intranet HTTP (`POST /api/events`, `GET /api/inbox`, `POST /api/inbox/ack`) lets any Pi Agent integrate via `curl` or a tiny HTTP helper without MCP or NATS SDKs.
- + Durable pull consumers provide at-least-once delivery for offline/busy agents within the JetStream retention window (`24h / 10k msgs / 64 MiB`, up to 5 deliveries), while `bus-bridge` remains 100% stateless.
- + Write-only cross-team inbox + token-enforced read isolation establishes a clean multi-team trust boundary without an orchestrator or database.
- - Durable consumers persist metadata in JetStream; `consumer` names should remain bounded (e.g., team-level `"default"` or fixed role names, not random per-request IDs).
- - Large artifacts require an external reachable URI (`refs`); the bus itself does not host binary blobs.
