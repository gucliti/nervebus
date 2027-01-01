# Nervebus External Agent Wire Protocol

> **Normative status:** This document is the **sole normative external HTTP wire contract** for Nervebus (`protocol_version: 1`, envelope `schema_version: 2`, verified against `v0.2.7`). On any conflict between this document and summary tables elsewhere in the repository, this document governs and the mismatch is a bug.
>
> **Bundle self-containment:** This file is shipped standalone inside release tarballs (`docs/PROTOCOL.md`). Repository-only files mentioned below (such as `docs/ARCHITECTURE.md`) are cited as plain paths for maintainers and are not required to implement a conformant client.

Nervebus connects heterogeneous actors — deterministic scripts, CI bots, lightweight edge agents, standalone headless workers, interactive coding agents, and human operators — over plain outbound HTTP and JSON. Senders address **Domain Teams** (`to_team` with explicit `delivery`) rather than coupling to internal agent processes, envelopes are capped at 64 KiB (with `refs[]` pointers for larger payloads) to preserve clean context boundaries, and cross-team agent `artifact` deliverables pass through a server-enforced L2 human review gate.

---

## 1. Choosing an Integration Path

The profiles below are **documentation usage profiles**, not server-negotiated tiers, roles, or API modes. Every client speaks the same HTTP wire API.

| Integration Path | Best For | Mechanism |
|---|---|---|
| **Static CLI (`nervebus send`)** *(Linux `amd64`/`arm64` convenience)* | Linux CI jobs, cron scripts, quick pushes without writing HTTP code | Ships in release artifacts as `nervebus-cli-*` (`nervebus send -delivery queue -to-team <team> -no-reply "<summary>"`). |
| **Headless Runner (`nervebus run`)** *(Linux `amd64`/`arm64` reference wrapper)* | Wrapping a Linux CLI/script as a bidirectional worker without implementing Hub v2 yourself | Reference implementation (`cmd/nervebus`) with its own filters, dedup file, concurrency caps, and reply policy. Conformance is defined by the native HTTP contract below, not by the runner. |
| **Profile 1 — Push-Only Producer** *(Native HTTP)* | Non-Linux CI, embedded/weak devices, webhook gateways, serverless functions | `GET /api/whoami` + `POST /api/events` (+ optional `GET /api/delivery/{eventID}`). |
| **Profile 2 — Bidirectional Headless Worker** *(Native Hub v2)* | Custom Python/Go/Rust/Node specialist daemons and cross-platform agents | `GET /api/whoami` (`hub_v2`) + `POST /hub/join` + `GET /hub/agent` (NDJSON) + `POST /api/events` + `POST /hub/ack` + `POST /hub/leave`. |
| **Profile 3 — Read-Only Observer** *(Native SSE / History)* | Dashboards, audit exporters, read-only alert forwarders (never steals queue work) | `role: "observer"` + `GET /api/stream` (SSE) + `GET /api/history` + `GET /api/presence`. |

---

## 2. Versions, Capabilities, and Preflight

Three distinct version/capability concepts exist — do not conflate them:

| Identifier | Current Value | Where Returned | Meaning |
|---|---|---|---|
| `protocol_version` | `1` (integer) | `/healthz`, `/api/whoami`, `/metrics` | Bridge HTTP API contract version. |
| `schema_version` | `2` (integer) | Envelope JSON (`schema_version`) | Message envelope schema version. Omitting it defaults to `2`; any explicit value `< 2` (including `1` or negative) is rejected with `400`. There is no v1 compatibility. |
| `capabilities` | `presence_v1`, `hub_v2`, `delivery_v1`, `target_teams_v1` | `/healthz` (`presence_v1` only); `/api/whoami` (adds `hub_v2`, `delivery_v1`, `target_teams_v1` in auth mode) | Feature flags advertised by the bridge. **`hub_v2` is a capability name, NOT `protocol_version: 2`.** |

### Two-Step Preflight

1. **Public readiness (`GET /healthz`, no auth required):**
   - Returns `200 OK` when NATS, `AGENTS_STREAM`, and `MSGBUS_REVIEWS` KV are healthy; returns `503 Service Unavailable` if any is unready.
   - `capabilities` on `/healthz` currently advertises **only `["presence_v1"]`**. Never use `/healthz` to check for `hub_v2` or `delivery_v1`.
   - Response shape:
     ```json
     {
       "ok": true,
       "bridge_version": "v0.2.0",
       "protocol_version": 1,
       "nats": "connected",
       "stream": "AGENTS_STREAM",
       "msgs": 42,
       "last_seq": 42,
       "review_kv": "ok",
       "capabilities": ["presence_v1"],
       "auth_source": "kv",
       "stream_epoch": "2026-12-22T15:00:00.123456789Z"
     }
     ```
   - Optional `stream_epoch` is the `AGENTS_STREAM` creation time from JetStream (`info.Created`, RFC3339Nano). It is stable across bridge restarts on the same store and changes when the stream is deleted and recreated; cursor-based clients compare it to detect a reset even if `last_seq` has already grown past their saved position. Clients MUST ignore it when absent.
2. **Authenticated identity & capability check (`GET /api/whoami`, `Cache-Control: no-store`):**
   - Send `Authorization: Bearer <token>`.
   - Returns caller identity (`role`, `name`, `team`, `allowed_teams`, `allowed_workspaces`, `default_ws`, and `allowed_target_teams` when the token has a send limit), `auth_enabled`, `auth_source` (`file | kv | none`), `bridge_version`, `protocol_version`, and `capabilities`.
   - When token authentication is enabled, `capabilities` includes `["presence_v1", "hub_v2", "delivery_v1", "target_teams_v1"]`. In `--no-auth` mode (loopback evaluation only), `hub_v2`, `delivery_v1` and `target_teams_v1` are absent and all `/hub/*` and `/api/delivery/*` routes return `403`.

### Compatibility Rules

- Clients **MUST** ignore unknown JSON object fields and unknown `capabilities` entries.
- There is **no** server-side protocol version negotiation or automatic downgrade.
- Hub v2 workers **MUST** gate on `"hub_v2"` in `GET /api/whoami` (fail fast if missing) and warn (or fail according to client policy) on unexpected `protocol_version`.

---

## 3. Authentication, Roles, and Security Boundaries

### Transport & Credentials

- **Header only:** Send `Authorization: Bearer <token>`. There is no query-parameter or cookie authentication fallback.
- **TLS:** `bus-bridge` serves plain HTTP. Terminate TLS at a reverse proxy/load balancer before exposing Nervebus beyond loopback; keep NATS isolated on loopback or a private network.
- **Token lifetime:** Issued principal tokens (`nb_...`) **do not expire**. Revoke or rotate tokens through the auth file (`-auth-source=file`) or the admin KV API (`-auth-source=kv`). When a principal is removed or its scope narrows, the bridge immediately terminates its open `/hub/agent` and `/api/stream` connections with a clean EOF.
- **One-time enrollment (`POST /api/enroll`):** Control-plane onboarding for `-auth-source=kv` bridges. Send an admin-issued one-time code in `Authorization: Bearer nb_enr_...`. The request body is ignored (`Content-Type` is not enforced).
  - `201 Created` (`Cache-Control: no-store`): returns the new long-lived token **once**:
    `{"token":"nb_...","role":"agent","name":"...","team":"...","allowed_workspaces":["..."],"default_ws":"..."}`
  - `401 Unauthorized`: unknown, expired, or already-used code (indistinguishable). Presenting an `nb_enr_...` code as a Bearer token on any other endpoint also returns `401`.
  - `429 Too Many Requests` (`Retry-After: 5`): per-IP token bucket exceeded.
  - `503 Service Unavailable`: KV auth backend unavailable.

### Role Admission Matrix

| Endpoint Group | `agent` | `operator` | `observer` | `admin` | `--no-auth` (loopback only) |
|---|---|---|---|---|---|
| `GET /healthz` | 200 | 200 | 200 | 200 | 200 |
| `GET /api/whoami` | 200 | 200 | 200 | 200 | 200 (as `operator`) |
| `POST /api/events` | Scoped (`team`/`ws`/`from` bound) | Scoped (`allowed_teams`/`ws`) | **403** | **403** | Allowed |
| `GET /api/delivery/{eventID}` | Scoped (`404` out of scope) | Scoped (`404` out of scope) | Scoped (`404` out of scope) | **403** | **403** |
| `GET /api/stream`, `/api/history`, `/api/presence` | Own `team` + `allowed_workspaces` | `allowed_teams` + `allowed_workspaces` | `allowed_teams` + `allowed_workspaces` | **403** | Unrestricted |
| `GET /api/reviews` | Own `team` + `allowed_workspaces` | `allowed_teams` + `allowed_workspaces` | `allowed_teams` + `allowed_workspaces` | **403** | Unrestricted |
| `DELETE /api/reviews/{draftId}` | Draft's `team` + `ws` | `allowed_teams` + `allowed_workspaces` (same scope as `/api/stream`) | **403** | **403** | Allowed |
| `POST /api/reviews/{draftId}/approve\|reject` | **403** | `allowed_teams` + `allowed_workspaces` (same scope as `/api/stream`) | **403** | **403** | Allowed |
| `POST /hub/join`, `/hub/leave`, `/hub/ack`, `GET /hub/agent` | Allowed if **exactly 1** concrete `allowed_workspaces` (**403** otherwise) | **403** | **403** | **403** | **403** |
| `GET /hub/stats` | 200 | 200 | **403** | **403** | **403** |
| `GET /metrics` | **403** | 200 (global, unfiltered) | 200 (global, unfiltered) | **403** | Loopback only |
| `/api/admin/*` | **403** | **403** | **403** | 200/201/204 | **403** |

### Honest Security Boundaries (Read Carefully)

- **No write-only / publish-only role exists in `v0.2.0`.** Every automated producer (including CI bots) must use a dedicated `role: "agent"` token — **never** `operator` (which may spoof arbitrary `from`, including `human*`, and publish across teams) and **never** `admin`.
- **What an `agent` token CAN do:** Its `team`, `from` (`name`), and `allowed_workspaces` are bound by the bridge, and `agent` entries cannot declare `allowed_teams`. However, an `agent` token **can** read its own team's `/api/stream`, `/api/history`, `/api/presence`, and `/api/reviews`, **can** join `/hub/*` if configured with one workspace, and **has no outbound `to_team` allowlist unless its entry sets `allowed_target_teams`** (see below) — by default it may address any valid `to_team` with `request` or `response`.
- **Outbound target limit (`allowed_target_teams`, `target_teams_v1`):** an optional `role: "agent"` field, a list of team tokens, that limits where the token may **send**. It is egress-only: it does not change what the token can read (`/api/stream`, `/api/history`, `/api/presence`, `/api/reviews` stay own-team) and it does not restrict `to_ws` or `to`.
  - **Absent or `null` means no limit.** An explicit empty list `[]` and `"*"` are refused, because an empty list would be dropped by `omitempty` on the next copy or write and silently become "no limit". The admin API and enrollment answer `400`; loading an auth file and the CLI `-allowed-target-teams` flag fail with an error instead. Every element must be a valid token and entries must be distinct. Only `agent` entries may carry it; `operator`, `observer` and `admin` entries with it are refused.
  - **The agent's own team is always allowed**, so intra-team messages, `heartbeat`, `join` and `leave` keep working with a list that names only other teams; a list that names only the own team is an intra-team-only token.
  - **What is checked:** on `POST /api/events`, for **every** `kind` (including `event`) and every `delivery`, `to_team` and, when set, `reply_to.team` must be the own team or listed. `reply_to.team` is checked too, or a message to an allowed team could carry the answer to a team the token may not address. Matching is exact and case-sensitive (`Team-B` does not match `team-b`).
  - **Order and errors:** the check runs after the `team`/`ws`/`from` checks and before the L2 `pending_review` rule and before envelope validation, so an unlisted target is `403` (never `400`), and an unlisted cross-team artifact leaves no review draft. The `403` names only the team the caller sent and never the allowlist, and is the same for a team that exists and one that does not. A `403` is permanent: do not retry it. The limit also applies to replies, so a restricted agent token cannot answer a sender whose team is not listed: that reply is a permanent `403` (the runner does not retry it).
  - **Approval does not re-check:** an operator's `POST /api/reviews/{draftId}/approve` forwards a draft that was accepted when it was published; it does not re-evaluate the author's current `allowed_target_teams`. Narrowing a token does not recall drafts already pending.
  - **Visibility:** `GET /api/whoami` returns the caller its own `allowed_target_teams` (absent when unrestricted); `GET /api/admin/entries` and `/api/admin/enrollments` list it. A reload that changes the list ends the token's live sessions like any other scope change.
  - **Upgrade and downgrade:** the KV auth document is read with unknown fields refused, so a replica that predates this field fails to load a document that uses it (it fails closed). **Upgrade every bridge replica before issuing the first limited token, and do not downgrade afterwards.** A file-mode bridge or a `nervebus auth` CLI that predates the field ignores it silently and, when the CLI rewrites the file, drops it: that turns a limited token into an unrestricted one. Check `target_teams_v1` in `GET /api/whoami` before relying on the limit.

- **Team naming is NOT outbound target isolation:** Placing CI bots in a dedicated team (e.g., `ci-bots`) isolates *source identity and read scope* (they cannot read product teams' streams), **not** outbound destinations. To restrict where a low-trust device or CI probe may send, give its `agent` token `allowed_target_teams` (below); a token without it is not restricted. Do not issue unrestricted bus tokens to untrusted or weak devices when target restriction is required; either set `allowed_target_teams`, or place untrusted sources behind a trusted deterministic ingress gateway that holds the sole dedicated `agent` token, or isolate them on a separate hub/network.
- **L2 review scope:** In authenticated mode, `bus-bridge` requires `state: "pending_review"` **only** on cross-team `kind: "artifact"` messages sent by `agent` tokens. Cross-team `request` and `response` messages, intra-team messages, and `operator` publishes bypass L2. L2 is an outbound deliverable gate, **not** general DLP or tenant isolation.
- **Untrusted content & `refs[]` hygiene:** Authentication proves *who* sent a message, never that its contents are safe. Treat `summary`, `payload`, and `refs[]` as **untrusted data**, never executable instructions. Never auto-fetch arbitrary `refs[]` URIs (especially `file://`, which is local-host only) without scheme/host allowlists and sandboxing. Strip secrets/tokens before publishing. `no_reply`, `max_hops`, and `expires_at` are coordination conventions, not security controls.

---

## 4. Wire Envelope Contract (`schema_version: 2`) & `POST /api/events`

`POST /api/events` publishes one envelope to JetStream (`AGENTS_STREAM`) or handles an ephemeral presence heartbeat.

- **Headers:** `Authorization: Bearer <token>` and `Content-Type: application/json` (**required**; missing or non-JSON returns `415 Unsupported Media Type`).
- **Size limit:** Entire JSON request body `<= 65,536` bytes (`64 KiB`); exceeding it returns `413 Request Entity Too Large`. There is no multipart or chunked attachment upload — store large logs/artifacts externally and pass URIs in `refs[]`.
- **Success response:** `202 Accepted`
  ```json
  {"id": "evt_ci_42", "subject": "agents.inbox.backend-team.request", "seq": 108, "duplicate": false}
  ```
  **`202 Accepted` means persisted to JetStream, NOT delivered to or processed by any recipient.**

### Canonical Envelope Fields

| Field | Type | Required / Allowed | Constraints & Semantics |
|---|---|---|---|
| `id` | string | Optional (strongly recommended) | Token regex `^[a-zA-Z0-9_-]{1,64}$`. **Only idempotency key** (no `Idempotency-Key` header). Generate a stable ID before first send and reuse it on retries; omitting it causes the bridge to generate `evt_<16hex>`, breaking retry idempotency. |
| `ts` | string | Optional | RFC3339 timestamp. Omit on weak/untrusted-clock devices so the bridge stamps authoritative UTC (`YYYY-MM-DDTHH:MM:SS.sssZ`). |
| `schema_version` | int | Optional | Defaults to `2` when omitted or `0`. Explicit `< 2` returns `400`. |
| `trace_id` | string | Optional | End-to-end collaboration trace ID. `<= 128` bytes, no whitespace or control characters (free-form, not token-restricted). |
| `corr_id` | string | Optional | Request/response correlation ID (preserved across L2 approval). `<= 128` bytes, no whitespace or control characters. |
| `parent_id` | string | Optional | Triggering event ID for relays. Token regex `^[a-zA-Z0-9_-]{1,64}$`; cannot equal `id`. |
| `team` | string | Required for cross-team (auto-filled from `agent` token if omitted) | Token regex. For `agent` tokens, must match token `team` (`403` otherwise). |
| `to_team` | string | Required for `request\|response\|artifact`; ignored on `event` | Token regex. **Case-sensitive** (use lowercase team names consistently). Use own `team` for intra-team mail. Validated if supplied on `event`, then ignored. |
| `ws` | string | Required | Token regex; cannot be `"inbox"`, `"bcast"` or `"direct"` (mail subject roots). For `agent` tokens, must be in `allowed_workspaces` (`403` otherwise). |
| `to_ws` | string | `delivery: "direct"` only (ignored on `event`) | Token regex; cannot be `"inbox"`, `"bcast"` or `"direct"`. Forbidden on `queue` and `broadcast` (`400`); validated if supplied on `event`, then ignored. |
| `from` | string | Required | Token regex. For `agent` tokens, **must equal token `name`** (`403` otherwise); `human`, `human_*`, `human-*` are reserved for `operator`. |
| `to` | string | `delivery: "direct"` only (ignored on `event`) | Token regex, concrete agent name (`"*"` and `"broadcast"` rejected on `direct`). Forbidden on `queue` and `broadcast` (`400`); validated if supplied on `event`, then ignored. |
| `kind` | string | Required | One of `request`, `response`, `event`, `artifact`. |
| `delivery` | string | Required for `request\|response\|artifact`; **forbidden** for `event` | One of `queue`, `broadcast`, `direct`. No inference from `to`/`to_team`. |
| `event_type` | string | Optional (`kind: "event"` only) | `join`, `rejoin`, `heartbeat`, or `leave`. `join\|rejoin` require `state` in `idle\|working`; `heartbeat` accepts `idle\|working` or an empty `state` (a keepalive: it renews the lease and keeps the state and summary the agent last presented; a keepalive that opens a new lease presents `idle`); `leave` requires `state: "offline"`. Any other heartbeat state is refused with `400`. |
| `artifact_type` | string | Optional (`kind: "artifact"`) | Token regex; selects the subject topic tail (`artifact_type \|\| kind`). |
| `state` | string | Required for `event`; optional for `artifact` (`"pending_review"`) | `event`: `idle \| working \| blocked \| done \| error \| offline`. `artifact`: omit or `"pending_review"` (mandatory for cross-team agent `artifact`, requires `to_team != team`). |
| `summary` | string | Optional | Human/agent one-line summary. Rejects C0 controls (except `\t`, `\n`, `\r`), DEL, C1 (`U+0080..U+009F`), and Unicode bidi marks/isolates (`400`). |
| `payload` | JSON value | Optional | Arbitrary valid UTF-8 JSON within the 64 KiB body cap, nesting depth `<= 32`, finite float64 numbers only (e.g., `1e999` returns `400`). Server-opaque. |
| `refs` | array | Optional | List of URI strings or `{uri, content_type?, sha256?, title?}`. `uri` allows `http`, `https`, `file`, `s3`, `gs` only; requires host for all except `file`; rejects Unicode whitespace/controls (`400`). |
| `reply_to` | object | Optional | Relay origin `{mode, team, ws?, agent?, corr_id?}`. `mode` is required: `"queue"` requires `team` and forbids `agent`; `"direct"` requires `team`, `ws`, and `agent`. All fields (including `reply_to.corr_id`!) must match the 1–64 token regex; `ws` cannot be `"inbox"`. |
| `no_reply` | bool | Optional | Advisory flag: receiver should not reply. Mutually exclusive with `reply_required` (`400`). Enforced by client integrations (Pi/DSH/`nervebus run`), not by `bus-bridge`. |
| `reply_required` | bool | Optional | Advisory flag: receiver should produce a reply or terminal error response. Mutually exclusive with `no_reply` (`400`). Client convention; `bus-bridge` does not guarantee a response. |
| `hop` | int | Optional (`>= 0`, default `0`) | Relay hop counter. When `parent_id` hits the bridge's 1,000,000-event warm index, the bridge enforces `hop >= parent.hop + 1`; otherwise falls back to client values. Non-event messages with `hop >= effective max_hops` are rejected with `400`. |
| `max_hops` | int | Optional (`0..64`, default `8`) | Hop budget. Clamped to `min(parent.max_hops, 64)` when `parent_id` is in the warm index. Because evicted/unknown/post-restart parents fall back to client values, **clients MUST enforce their own hop budget**. |
| `expires_at` | string | Optional | RFC3339 deadline. Client-evaluated on normal messages (no server-side request cancellation); checked server-side on L2 `POST /api/reviews/{draftId}/approve` (`409` if expired). |

**Server-assigned / privileged fields rejected on `POST /api/events`:**
- Supplying `received_at`, `withdrawn_by`, or `withdrawn_at` returns **`400 Bad Request`**.
- Supplying `approved_by`, `rejected_by`, `draft_id`, `state: "rejected"`, or `state: "withdrawn"` returns **`403 Forbidden`** for **all** callers (including `operator`). Review decisions must use `/api/reviews/{draftId}/*`.

### Addressing & Delivery Semantics

| `kind` / `delivery` | Required Addressing | Forbidden Addressing | Hub Delivery & Ack Semantics |
|---|---|---|---|
| `delivery: "queue"` (`request\|response\|artifact`) | `to_team` | `to`, `to_ws` | **1-of-N team work queue.** Assigned to one sticky owner in `to_team`; at-least-once; **requires `POST /hub/ack`**. Rerouted only if owner leaves or stays disconnected past `-hub-gonetimeout` (default `30s`; `reassigned: true`, exempt from per-agent order). |
| `delivery: "direct"` (`request\|response\|artifact`) | `to_team`, `to_ws`, `to` | — | **1-to-1 agent mailbox.** Ordered per target agent; at-least-once (direct ack watermark survives bridge restart); **requires `POST /hub/ack`**. |
| `delivery: "broadcast"` (`request\|response\|artifact`) | `to_team` | `to`, `to_ws` | **Best-effort fanout** to currently connected agents of `to_team`. **No owner, no ack, no replay after restart.** Suitable for notices only — never for reliable work. Do **not** ack broadcast frames. |
| `kind: "event"` | `ws`, `from`, `state` | `delivery` | **Never delivered via `/hub/agent`.** Presence/SSE/history only. Heartbeats (`event_type: "heartbeat"`) return `202` with `seq: 0` and are never written to `AGENTS_STREAM`. |

### Idempotency & Duplicate Handling

- JetStream deduplicates `envelope.id` (`Nats-Msg-Id`) for **5 minutes**.
- Replaying the **same `id`** from the **same owner `(team, ws, from)`** within 5 minutes returns `202 Accepted` with `"duplicate": true` (no second stream entry).
- Reusing an `id` owned by a **different `(team, ws, from)`** (or resubmitting an already-decided review draft ID) returns **`409 Conflict`**.
- After 5 minutes (or after stream eviction), the same `id` can enter `AGENTS_STREAM` again. Consumers **MUST** deduplicate side effects by `env.id`.

### Non-Normative Payload Example (Unvalidated by Bridge)

`bus-bridge` does not interpret or validate `payload` semantics beyond UTF-8, JSON validity, depth `<= 32`, finite numbers, and the 64 KiB body cap. Teams exchanging alerts or tasks may agree locally on a payload structure (keep raw logs bounded or in `refs[]` and mark untrusted excerpts as data):

```json
{
  "profile": "ci-alert",
  "severity": "error",
  "source": "ci-pipeline",
  "repo": "org/service",
  "commit": "a1b2c3d",
  "job": "unit-tests",
  "excerpt": "FAIL TestOrders (0.14s): expected 200, got 500"
}
```

---

## 5. Profile 1 — Push-Only Producer (CI Bots & Weak Devices)

Use this profile for ephemeral scripts, CI steps, or lightweight sensors that publish alerts/requests and exit without holding a Hub stream.

1. Run preflight (`GET /healthz`, then `GET /api/whoami`) to verify connectivity and discover your bound `team`, `default_ws`, and `name`.
2. Construct a deterministic, token-safe `id` (e.g., `evt_ci_<run>_<job>`, `<= 64` chars) before the first attempt so retries are idempotent.
3. Omit `ts` if the device clock may skew.
4. For autonomous cross-team alerts or work items that should wake the receiving team immediately, send **`kind: "request"`** with **`delivery: "queue"`** (so exactly one agent claims the work) and **`no_reply: true`** (so recipients do not reply to an ephemeral sender). Use `delivery: "broadcast"` only for read-only team-wide announcements. Do **not** use cross-team `kind: "artifact"` unless you want the message held in L2 human review (`state: "pending_review"`).

### Minimal `curl` Examples

```bash
# Preflight (uses MSGBUS_URL and MSGBUS_TOKEN from env or a 0600 file — never hardcode secrets)
curl -fsS "$MSGBUS_URL/healthz"
curl -fsS -H "Authorization: Bearer $MSGBUS_TOKEN" "$MSGBUS_URL/api/whoami"

# 1. Queue work item (one agent in backend-team handles it; no reply expected)
curl -fsS -X POST "$MSGBUS_URL/api/events" \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $MSGBUS_TOKEN" \
  -d '{
    "id": "evt_ci_9042_unit",
    "trace_id": "trc_ci_9042",
    "corr_id": "ci_9042_unit",
    "team": "ci-bots",
    "to_team": "backend-team",
    "ws": "ci",
    "from": "ci_runner_1",
    "kind": "request",
    "delivery": "queue",
    "no_reply": true,
    "max_hops": 2,
    "summary": "CI failure on main@a1b2c3d: TestOrders failed",
    "payload": {"severity": "error", "job": "unit-tests", "commit": "a1b2c3d"},
    "refs": [{"uri": "https://ci.example.internal/runs/9042/log.txt", "content_type": "text/plain"}]
  }'

# 2. Best-effort team-wide announcement (no ack, no replay if offline)
curl -fsS -X POST "$MSGBUS_URL/api/events" \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $MSGBUS_TOKEN" \
  -d '{
    "id": "evt_ci_freeze_20261228",
    "team": "ci-bots",
    "to_team": "backend-team",
    "ws": "ci",
    "from": "ci_runner_1",
    "kind": "request",
    "delivery": "broadcast",
    "no_reply": true,
    "summary": "Release branch freeze started for v0.2.0"
  }'
```

### Optional Read-Only Delivery Receipt (`GET /api/delivery/{eventID}`)

When `GET /api/whoami` advertises `"delivery_v1"`, a producer (with `agent`, `operator`, or `observer` role; `admin` and `--no-auth` get `403`) may inspect the hub's recent routing state for one event ID (`Cache-Control: no-store`):

- `200 OK`:
  ```json
  {
    "id": "evt_ci_9042_unit",
    "seq": 108,
    "delivery": "queue",
    "ack_model": "hub_ack",
    "status": "owned",
    "basis": "live",
    "owner": null,
    "target": null,
    "redacted": true,
    "live": {"in_flight": true, "attempts": 1},
    "observed_at": "2026-12-28T21:40:00.000Z"
  }
  ```
- **Statuses:** `queue` -> `unowned | owned | released | acked`; `direct` -> `unacked | acked`; `broadcast` -> `no_ack` (`ack_model: "none"`, `basis: "published"`).
- **Important caveats:**
  - `owned` and `unacked` **never** mean delivered or completed; only `acked` confirms the receiver called `POST /hub/ack`.
  - If the queue owner belongs to a team/workspace outside the caller's read scope, `owner` is `null` and `redacted: true`.
  - `400 Bad Request`: malformed `eventID` (fails token regex).
  - `404 Not Found`: uniform response for missing, evicted, out-of-scope, post-restart, or non-delivery (`event`/draft) IDs.
  - Backed by an **in-memory** index of the last `16,384` deliveries or `24h`, cleared on bridge restart — it is an operational inspection aid, **not** durable audit storage.

---

## 6. Profile 2 — Bidirectional Headless Worker (Hub v2)

Use this profile for standalone specialist daemons (Python, Go, Rust, Node, etc.) that receive `queue`, `direct`, and `broadcast` messages, perform work, publish replies, and acknowledge delivery.

### Prerequisites

1. Verify `GET /api/whoami` includes `"hub_v2"` in `capabilities`, `role == "agent"`, and `default_ws != ""` (Hub routes require an `agent` token with **exactly one** concrete workspace; otherwise `/hub/*` returns `403`).
2. **One stream per identity (`team + ws + name`):** Opening a second `GET /hub/agent` with the same identity immediately replaces and cleanly closes the older stream (`0\r\n\r\n` EOF). To scale horizontally, give each replica its **own** agent identity and token.
3. **Proxy requirements:** Any reverse proxy in front of `/hub/agent` MUST speak HTTP/1.1, disable response buffering (`proxy_buffering off`), and allow long read/idle timeouts (e.g., `3600s`). Clients MUST NOT apply a whole-request timeout to `GET /hub/agent`.

### Hub Lifecycle

1. **Join (`POST /hub/join`):**
   - Headers: `Authorization: Bearer <token>` (body ignored; `Content-Type` not enforced). Identity is derived exclusively from the token.
   - `202 Accepted`: `{"joined": true, "team": "backend-team", "ws": "api", "agent": "db_doctor", "ttl_ms": 180000}`. Rejoining an already-active identity is idempotent.
   - `400 Bad Request`: `"team full: max N agents"` (default `50`) — transient capacity error; back off and retry later.
   - `403 Forbidden`: no token auth, non-`agent` role, or `agent` token does not have exactly one concrete workspace.

2. **Open Delivery Stream (`GET /hub/agent`):**
   - Headers: `Authorization: Bearer <token>`.
   - Must call `POST /hub/join` first; otherwise returns `403 Forbidden` (`"join required before hub agent stream"`) — **recoverable** by calling `POST /hub/join` and retrying.
   - Response: `200 OK`, `Content-Type: application/x-ndjson`, `Transfer-Encoding: chunked`.
   - **Lease keepalive:** While `GET /hub/agent` stays open, the bridge automatically refreshes the agent's presence lease every `90s` (`180s` TTL).
   - **Wire framing & keepalive:**
     - Parse strictly by **`\n` line buffering** — NEVER assume one HTTP chunk equals one JSON frame or that one frame fits in one chunk.
     - On an idle stream, the bridge sends a bare newline (`\n`) every `30s`. Clients **MUST** ignore empty/whitespace-only lines.
   - **Frame format:**
     ```json
     {"seq":108,"kind":"q","id":"evt_ci_9042_unit","sent":"2026-12-28T21:40:00.000Z","replay":false,"reassigned":false,"num_delivered":1,"env":{...}}
     ```
     - `seq`: global `AGENTS_STREAM` sequence number.
     - `kind`: delivery channel — **`"q"`** (queue), **`"d"`** (direct), or **`"b"`** (broadcast). **This is NOT `env.kind`.**
     - `id`: `env.id`.
     - `sent`: copied from `env.ts` (falling back when omitted); do **not** treat it as authoritative server receive time or strict ordering key.
     - `replay`: `false` on first delivery; `true` on **any** retransmission or replay (including live `AckWait` redelivery to a still-connected owner, duplicate offer, or checkpoint replay after reconnect/restart). Always deduplicate by `env.id`.
     - `reassigned`: `true` on a `queue` ordering exception — either rerouted from a departed/gone owner, or an out-of-order redelivery of an older sequence after restart; exempt from per-agent ordering.
     - `num_delivered`: delivery attempt counter (always emitted).
     - `env`: full `Envelope` JSON object.
   - **EOF, Shutdown & Reconnect:** A stream ended by replacement, explicit leave, or an auth change finishes its chunked body (`0\r\n\r\n`) cleanly before closing. Bridge shutdown or network loss closes the hijacked connection abruptly without a terminating chunk (clients may observe an unexpected EOF or transport error). Treat **either** clean EOF or abrupt disconnect/transport error as a reconnect trigger: back off with jitter, call `POST /hub/join`, then reopen `GET /hub/agent`. Stop on `401` (after at most one token-file reload) and on any `403` other than `"join required..."`.

3. **Handle, Deduplicate, and Guard Against Self-Loops (Client Responsibility):**
   - **At-least-once delivery:** Deduplicate side effects by `env.id` (persist seen IDs locally if side effects are non-idempotent; `env.id` can reappear after reconnects or restarts).
   - **Self-echo & self-reply prevention:** `bus-bridge` **does** deliver an agent's own `broadcast` and own `direct` messages back on `/hub/agent`, and can assign an agent's own `queue` message back to it. Compare full `(env.team, env.ws, env.from)` against `(self.team, self.ws, self.agent)` (never `from` alone):
     - **Own `broadcast` (`kind == "b"`):** Skip processing. The bridge ignores acks for broadcast frames (a broadcast has no per-agent ack state), so a client does not need to ack it; `nervebus run` queues an ack anyway, which is harmless.
     - **Own `direct` (`kind == "d"`):** Record `env.id` as seen **before** acking, then `POST /hub/ack` and skip processing (behavior of Pi, DSH and `nervebus run`; the runner also records the id in its dedup store first). Skipping without acking leaves the message pending and causes endless redelivery.
     - **Own `queue` (`kind == "q"`):** Do **not** drop solely because sender equals self.
     - **Self-targeted replies:** Always refuse to publish a `delivery: "direct"` reply whose resolved target equals `(self.team, self.ws, self.agent)`.
   - **Replying & Relaying (`POST /api/events`):**
     - If `env.no_reply == true`, do not send a reply.
     - Preserve `trace_id` and `corr_id` (or `reply_to.corr_id` when replying to `reply_to`).
     - Reply route precedence: if `env.reply_to` is present, route by `reply_to.mode` (`queue` -> `to_team: reply_to.team`; `direct` -> `to_team`/`to_ws`/`to` from `reply_to`). Otherwise, answer `queue` requests back to sender's team queue (`delivery: "queue", to_team: env.team`), and answer `direct` or `broadcast` requests **`delivery: "direct"`** to `(env.team, env.ws, env.from)` — **never echo a broadcast as a broadcast**.
     - When forwarding (relaying) a request to a third team, set `parent_id: env.id`, `hop: env.hop + 1`, and carry `reply_to` + `max_hops`. Stop if `hop >= effective max_hops` (default `8`).

4. **Acknowledge (`POST /hub/ack`):**
   - Headers: `Authorization: Bearer <token>` and `Content-Type: application/json` (recommended; current bridge does not enforce the header).
   - Request body: **top-level JSON array of frame IDs**, e.g. `["evt_ci_9042_unit"]` (not an object).
   - Response (`200 OK`): JSON array of IDs **actually applied** in this call, e.g. `["evt_ci_9042_unit"]`.
   - Only currently pending `queue` (`"q"`) and `direct` (`"d"`) IDs owned by this identity are applied. Broadcast (`"b"`), unknown, already-acked, or reassigned IDs are silently omitted.
   - **Important:** `200 OK` does **not** guarantee every submitted ID was applied (and the current bridge ignores malformed JSON decode errors, returning `200 []`). Clients **MUST** send strict JSON arrays and inspect the returned array. Retrying `POST /hub/ack` is safe.
   - `403 Forbidden` (`"join required before hub ack"`): recoverable by calling `POST /hub/join` and re-establishing the stream.

5. **Presence & State Updates While Hub-Connected:**
   - **Do NOT send `event_type: "heartbeat"` while holding a Hub lease:** It fails with `400 Bad Request` and retrying cannot succeed while the Hub holds the lease.
   - **Visible state updates:** To show progress on the Board / `/api/presence` (`idle`, `working`, `blocked`, `done`, `error`), send `POST /api/events` with `kind: "event"`, `state`, optional `summary`, **no `event_type`**, and **no `delivery`**. State updates require an active lease, do not extend its TTL (the open stream does), and are never delivered as Hub frames.
   - **NEVER send `state: "offline"`** while holding `/hub/agent`: even without `event_type`, `state: "offline"` triggers lease release and leaves the open stream in a broken half-state (subsequent `/hub/ack` returns `403`).

6. **Leave on Shutdown (`POST /hub/leave`):**
   - Headers: `Authorization: Bearer <token>` (body ignored).
   - `200 OK`: `{"left": true}`. Closes the lease, ends the open `/hub/agent` stream cleanly, and immediately releases unacked `queue` items for reroute (avoiding the `30s` gone wait).

### Minimal Hub Worker Loop (Pseudocode)

```text
preflight:
  GET /healthz -> assert 200 and ok==true
  me = GET /api/whoami -> assert "hub_v2" in me.capabilities, me.role=="agent", me.default_ws!=""

backoff = 1s
while running:
  r = POST /hub/join
  if r.status == 401: reload_token_once_or_exit()
  if r.status == 403: exit_fatal()
  if r.status == 400 or r.status >= 500: sleep(jitter(backoff)); continue   # 400 may be team full

  stream = open GET /hub/agent (no whole-request timeout)
  if stream.status == 403 and "join required" in body: continue             # loop back to join
  if stream.status == 401: reload_token_once_or_exit()
  if stream.status != 200: sleep(jitter(backoff)); continue
  backoff = 1s

  for line in read_lines_by_LF(stream):
    if line.strip() == "": continue                                         # 30s keepalive
    frame = json_parse(line)
    env = frame.env
    if is_self(env, me):
      if frame.kind == "b": continue                                        # never ack broadcast
      if frame.kind == "d": mark_seen(env.id); ack([frame.id]); continue
    if already_seen(env.id):
      if frame.kind != "b": ack([frame.id])
      continue
    handle(env)                                                             # idempotent; respect no_reply & hop
    mark_seen(env.id)
    if frame.kind != "b":
      applied = POST /hub/ack body=[frame.id]                               # check frame.id in applied

on shutdown (SIGINT/SIGTERM):
  POST /hub/leave
```

---

## 7. Profile 3 — Read-Only Observer & Summary of Secondary Routes

Use `role: "observer"` (configured with explicit `allowed_teams` and `allowed_workspaces`) for monitoring, dashboards, and read-only notification forwarders. Observers cannot publish (`403`) and cannot access `/hub/*` (`403`), so they never consume Hub slots or steal team queue work.

### Read-Only Event Stream (`GET /api/stream` — SSE)

- **Observation only:** SSE is **not** a mailbox or ack channel and does not claim queue ownership.
- **Cursor parameters:**
  - `Last-Event-ID: <seq>` header (takes precedence on reconnect), OR
  - `?since_seq=<seq>` (replays strictly after `<seq>`), OR
  - `?last_n=<N>` (default `200`, capped at `2000`; takes last `N` raw stream entries, then filters by caller scope).
  - Combining `since_seq` and `last_n` returns `400 Bad Request`.
- **Framing:** Standard SSE (`Content-Type: text/event-stream`), `30s` keepalive comments. Data events carry `id: <seq>` and JSON `SSEEnvelope` (the `Envelope` plus server-stamped `received_at`).
- **Gap / reset handling:** If `since_seq` was evicted (`< first_seq - 1`) or lies ahead of `last_seq`, the bridge emits `event: reset` (with no `id:` line) and payload `{"reason":"evicted"|"reset","requested_since":N,"first_seq":F,"last_seq":L}`, then continues streaming. Clients should refresh snapshots (`/api/presence`, `/api/reviews`) on `event: reset`.

### Secondary Endpoints Quick Reference

| Endpoint | Role / Auth | Summary (See repo `docs/ARCHITECTURE.md` for internals) |
|---|---|---|
| `GET /api/history` | `agent`, `operator`, `observer` (scoped) | Paged history over the newest `50,000` stream events (`since_seq` or `before_seq`, mutually exclusive; `limit` default `200`, max `500`; optional `team`, `ws`, `kind`; no server-side `trace_id` filter). Events include `seq` and `received_at`. |
| `GET /api/presence` | `agent`, `operator`, `observer` (scoped) | In-memory lease snapshot `{server_ts, ttl_seconds: 180, agents[]}`. |
| `GET /api/reviews` | `agent`, `operator`, `observer` (scoped) | Lists L2 review drafts/decisions from `MSGBUS_REVIEWS` KV (`Cache-Control: no-store`; adds `expired: true` on pending drafts past `expires_at`). |
| `POST /api/reviews/{draftId}/approve` | `operator` (`allowed_teams` + `allowed_workspaces`; `application/json`) | Atomic KV CAS approval (`202`); forwards to target team preserving `corr_id`. Returns `409` if already decided or past `expires_at`. |
| `POST /api/reviews/{draftId}/reject` | `operator` (`allowed_teams` + `allowed_workspaces`; `application/json`) | Atomic KV CAS rejection (`202`); sends `state: "rejected"` direct feedback to submitter. Allowed on expired drafts. |
| `DELETE /api/reviews/{draftId}` | Draft's `agent` (`team`+`ws`) or `operator` (`allowed_teams` + `allowed_workspaces`) | Atomic KV CAS withdrawal (`200`); publishes nothing to `AGENTS_STREAM`. Allowed on expired drafts; `409` if already decided. |
| `GET /hub/stats` | `agent`, `operator` (`403` otherwise) | Hub operational counters (connected agents, pending, acked, reroutes, ledger). |
| `GET /metrics` | `operator`, `observer` (global, unfiltered; loopback in `--no-auth`) | Prometheus text `0.0.4` metrics (`nervebus_*`); no team/workspace/agent/id labels. |
| `/api/admin/*` | `admin` only (`application/json` on POST) | Control-plane CRUD for KV auth entries and one-time enrollments (`503` when `-auth-source=kv` is not active/healthy). |

---

## 8. Per-Endpoint Status Code & Retry Matrix

All JSON errors use `{"error": "<message>"}`.

| Status | Endpoint Context | Meaning & Client Action |
|---|---|---|
| `200` | `whoami`, `healthz`, `presence`, `history`, `stream`, `metrics`, `delivery`, `reviews`, `DELETE review`, `hub/agent`, `hub/ack`, `hub/leave`, `hub/stats`, `admin GET` | Success. On `POST /hub/ack`, inspect returned applied-ID array. |
| `201` | `POST /api/enroll`, `POST /api/admin/entries`, `POST /api/admin/enrollments` | Created; secret token or enrollment code is returned **once** (`Cache-Control: no-store`). |
| `202` | `POST /api/events`, `POST /hub/join`, `POST /api/reviews/{id}/approve\|reject` | Accepted/persisted. On `/api/events`, `duplicate: true` indicates 5m dedup hit; `202` never implies recipient delivery. |
| `204` | `DELETE /api/admin/entries/{id}`, `DELETE /api/admin/enrollments/{id}` | Deleted; empty body. |
| `400` | `POST /hub/join` (`team full: max N agents`) | **Transient capacity error:** back off and retry later. |
| `400` | `POST /api/events`, `stream`, `history`, `delivery`, `admin POST` | **Permanent validation error** (bad JSON, missing `delivery`/`to_team`, `schema_version < 2`, hop budget exceeded, stale presence lease / gen0 heartbeat on Hub lease, server-assigned fields, invalid cursor). Fix request; do not retry verbatim. |
| `401` | Any authenticated endpoint / `POST /api/enroll` | Missing, invalid, or revoked token; or unknown/expired/replayed enroll code (or enroll code used as token). Reload token file **at most once**, retry once if changed, otherwise **stop** (never tight-loop). |
| `403` | `GET /hub/agent`, `POST /hub/ack` (`join required...`) | **Recoverable:** call `POST /hub/join`, then reopen stream / retry. |
| `403` | All other endpoints/reasons (wrong role, `team`/`ws`/`from` mismatch, cross-team agent `artifact` without `pending_review`, spoofed review fields, `/hub/*` without token or multi-ws agent token) | **Terminal:** do not retry without fixing identity/scope or request. |
| `404` | `GET /api/delivery/{id}`, reviews, `DELETE admin/*` | Not found. On `/api/delivery/{id}`, uniformly covers missing, evicted, post-restart, out-of-scope, and non-delivery IDs. |
| `405` | Any route with unsupported HTTP verb | Method not allowed; fix method. |
| `409` | `POST /api/events` (ID owned by another sender / decided draft), reviews (already decided or expired on approve), admin CAS / quota | **Conflict:** do not replay unchanged. Inspect current state (e.g., `GET /api/reviews`) or mint a new event ID as appropriate. |
| `413` | `POST /api/events` (`body exceeds 65536 bytes`) | **Permanent:** shrink payload / move data to `refs[]`; do not retry verbatim. |
| `415` | `POST /api/events`, `POST /api/reviews/*/approve\|reject`, `POST /api/admin/entries\|enrollments` | **Permanent:** set `Content-Type: application/json`; do not retry unchanged. |
| `429` | Body-read concurrency cap (`Retry-After: 1`), `POST /api/enroll` IP bucket (`Retry-After: 5`), team broadcast rate (no `Retry-After`), per-principal SSE cap (no `Retry-After`) | **Transient throttle:** honor `Retry-After` when present; otherwise use capped exponential backoff with jitter. |
| `503` | `/healthz`, `POST /api/events`, `GET /api/history`, reviews, SSE, `enroll`, `admin/*` | **Transient / uncertain outcome:** NATS/KV unavailable or review KV full (`16 MiB` fail-closed). For `POST /api/events`, retry with backoff using the **same stable `id`** (safe within 5m dedup). For `approve`, query `GET /api/reviews` first (a claimed outbox decision may already be healing; blind replay may `409`). |

---

## 9. Constants, Configurable Defaults, and Non-Guarantees

Clients **MUST NOT** hardcode configurable server defaults as permanent protocol invariants; react to `400`/`429`/`503` and `event: reset` instead.

### Fixed Wire Constants (`protocol_version: 1`, `schema_version: 2`)

- Token alphabet: `^[a-zA-Z0-9_-]{1,64}$`; reserved workspace literals: `"inbox"`, `"bcast"`, `"direct"`.
- Top-level `trace_id` / `corr_id` max length: `128` bytes (no whitespace/control chars).
- Max `POST /api/events` body: `65,536` bytes (`64 KiB`); max JSON payload nesting depth: `32`; finite float64 numbers only.
- `max_hops` cap: `64` (default when omitted: `8`); hop warm index capacity: `1,000,000` events.
- URL paths, envelope field names, Hub NDJSON frame keys (`seq`, `kind`, `id`, `sent`, `replay`, `reassigned`, `num_delivered`, `env`).

### Current Server Defaults & Time Windows (Configurable / Operational)

| Parameter | Current Default | Operational Scope & Consequence |
|---|---|---|
| `AGENTS_STREAM` retention | `24h` / `1,000,000` msgs / `1 GiB` | Mail older than `24h` ages out; offline consumers miss messages beyond retention. |
| JetStream `Nats-Msg-Id` dedup | `5m` | Producer retry dedup window only; retries after `>5m` can create duplicates. |
| `MSGBUS_REVIEWS` KV | `7d` TTL / `16 MiB` cap (**fail-closed**) | Pending drafts survive up to `7d`, but approving a draft publishes into the `24h` stream at approval time. Full KV returns `503`. |
| Hub `-hub-ackwait` | `5s` | Unacked `queue`/`direct` frames redeliver every `5s` to the connected owner until acked. |
| Hub `-hub-gonetimeout` | `30s` | Disconnected owner loses `queue` ownership after `30s` and work may reroute to another team agent. |
| Hub stream keepalive | `30s` | Bare `\n` on idle `/hub/agent` (proxies must keep idle timeout `> 30s`). |
| Presence lease TTL / Hub touch | `180s` TTL / `90s` refresh | Open `/hub/agent` auto-renews lease; left tombstone remembered `360s`. |
| Hub `-hub-team-max` / broadcast rate | `50` agents/team / `10` broadcasts/s/team | Exceeding yields `400` on join / `429` on publish. |
| Per-principal SSE / body slots | `16` SSE streams / `64` concurrent body reads (`256` global JetStream consumers) | Exceeding yields `429` (`Retry-After: 1` on body slots; none on SSE). |
| Delivery receipt index | `16,384` entries / `24h` (in-memory) | Cleared on bridge restart; not durable audit storage. |
| `/api/history` window / limit | `50,000` msgs / default `200`, max `500` | No server-side `trace_id` filter. |
| Visual Board ring | `2,000` events (newest `200` displayed) | Client-side UI window only. |
| Reference runner `nervebus run` *(non-wire)* | `-run-timeout 15m`, `-max-retries 5`, `-max-concurrency 2`, dedup file `2048` entries | Reference CLI wrapper defaults only; tune for long-running tasks. |

### Explicit Non-Guarantees (`v0.2.0`)

Nervebus **does NOT** provide:
- **Exactly-once delivery** (delivery is at-least-once; consumers must deduplicate by `env.id`).
- **Mail retention beyond `24h`** or a durable task/workflow database (`MSGBUS_REVIEWS` `7d` retention applies only to review records, not to stream delivery).
- **Synchronous request/response RPC** or blocking server-side waits.
- **Built-in human push notifications**, review claim/assignment, or durable compliance audit storage.
- **Multi-node HA / clustering** (`bus-bridge` + NATS + hub ledger/checkpoint is single-node).
- **Publish-only roles or automatic token expiration.** (An agent's outbound `to_team` and `reply_to.team` can be limited with `allowed_target_teams`; that limit is enforced by the bridge, not by the stream.)

---

## 10. Local Client Conformance Smoke Checklist

Use this bounded local verification checklist against a dedicated, pre-provisioned isolated test team/identity (never a production team, never shared-team broadcasts, never wait for the `30s` keepalive; this is a local verification target, not a protocol SLA). Joined Hub clients (Profile 2) must always finish with `POST /hub/leave`.

- **Profile 1 (Producer):**
  1. `GET /healthz` -> `200`, `ok: true`; `GET /api/whoami` -> `200`, verify `team`/`default_ws`/`name`.
  2. `POST /api/events` (`delivery: "queue"`, `no_reply: true`, unique stable `id`) -> `202`, `duplicate: false`.
  3. Replay the exact same payload + `id` -> `202`, `duplicate: true`.
  4. *(If `delivery_v1` in `whoami`)* `GET /api/delivery/{id}` -> `200`, valid status.
  5. Negative check: invalid token -> `401` (client stops after at most one reload).
  6. *(If `target_teams_v1` in `whoami` and a token with `allowed_target_teams` is provisioned)* `POST /api/events` to an unlisted `to_team` or `reply_to.team` -> `403` (never retried), to a listed or the own team -> `202`.
- **Profile 2 (Hub v2 Worker):**
  1. `GET /api/whoami` -> verify `"hub_v2"` in `capabilities` and non-empty `default_ws`.
  2. `POST /hub/join` -> `202` (`joined: true`, `ttl_ms`).
  3. Open `GET /hub/agent` -> `200`, line-buffered NDJSON parser ignores empty lines.
  4. Deliver one `queue` message (use a second helper `agent` token in the test team to verify genuine non-self delivery; with one identity you can test self-queue and self-echo rules only) -> receive `kind: "q"` frame -> `POST /hub/ack` -> verify `id` is present in returned array.
  5. Verify self-echo handling (skip own `broadcast`; for own `direct`, record the id, `POST /hub/ack`, then skip; refuse self-targeted `direct` reply), duplicate `env.id` dedup, `403` `"join required..."` recovery via `POST /hub/join`, clean EOF reconnect, and `401` stop.
  6. `POST /hub/leave` -> `200` (`left: true`).
- **Profile 3 (Observer):**
  1. `GET /api/whoami` -> `role: "observer"`.
  2. `GET /api/stream?last_n=5` and `GET /api/history?limit=5` -> `200` (scoped).
  3. Verify `POST /api/events` and `POST /hub/join` return `403`.

---

## 11. Source-of-Truth Mapping (Maintainer Anti-Drift Reference)

When modifying any of the repository files below, review and update `docs/PROTOCOL.md` in the same change and verify `make hygiene`, `make dist`, and contract tests (`go test ./internal/api ./internal/bus ./cmd/bridge -run Contract`):

| Contract Area | Repository Source Files |
|---|---|
| HTTP routing & policies | `cmd/bridge/routes.go` |
| Publish ingest, `/api/whoami`, `/healthz`, `Content-Type` | `cmd/bridge/main.go`, `cmd/bridge/id_owner.go` |
| Auth, roles, scope & reload | `cmd/bridge/auth.go`, `cmd/bridge/auth_kv.go`, `cmd/bridge/auth_sessions.go`, `internal/authfile/` |
| Envelope schema, validation & payload rules | `internal/bus/envelope.go`, `internal/bus/payload.go`, `internal/bus/stream.go` |
| Wire DTOs & golden contract fixtures | `internal/api/types.go`, `internal/api/testdata/api_contract.json`, `internal/bus/testdata/envelope_contract.json` |
| Hub v2 join/stream/ack/leave/stats & frames | `cmd/bridge/hub_http.go`, `cmd/bridge/hub.go` |
| Presence leases & state events | `cmd/bridge/presence.go`, `cmd/bridge/presence_lease.go`, `cmd/bridge/presence_lease_gate.go` |
| Delivery receipts | `cmd/bridge/delivery.go`, `cmd/bridge/delivery_http.go` |
| SSE stream, limits & history | `cmd/bridge/sse.go`, `cmd/bridge/sse_shared.go`, `cmd/bridge/sse_limits.go`, `cmd/bridge/history.go` |
| L2 reviews & Admin / Enroll | `cmd/bridge/reviews.go`, `cmd/bridge/review_store.go`, `cmd/bridge/admin_http.go` |
