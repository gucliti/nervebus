---
name: nervebus
license: MIT
compatibility: >-
  Requires the static `nervebus` CLI binary (`bin/nervebus` built via
  `make build-go`, or on `PATH`) and HTTP access to a running `bus-bridge`
  endpoint (`MSGBUS_URL`). No MCP server, NATS SDK, curl, or python3 is required.
description: >-
  Send, receive, acknowledge, and report agent status over Nervebus (the
  JetStream-backed cross-team message bus and handoff board) using the
  `nervebus` CLI from interactive or headless sessions. Use when asked to
  report task state (working/blocked/done/error), hand off artifacts or
  requests to another team, check or pull a Nervebus inbox, reply to a
  message or L1 human unblock, diagnose 403/404/409/429/503 responses from
  bus-bridge, or start a `nervebus run` wakeup daemon.
metadata:
  version: "1.5"
---

# Nervebus CLI Agent Skill

Communicate across independent agent teams and report progress to the Visual
Board using the single static `nervebus` binary over plain HTTP.

## 1. Binary & Pre-Flight Check

Resolve the binary (prefer `PATH`, then `./bin/nervebus`):

```bash
NERVEBUS="${NERVEBUS:-$(command -v nervebus || echo "./bin/nervebus")}"
```

Verify connectivity and token identity before sending or pulling:

```bash
"$NERVEBUS" health
"$NERVEBUS" whoami
```

Environment variables (all flags override these):

| Variable | Meaning |
|---|---|
| `MSGBUS_URL` | `bus-bridge` URL. Local dev default is `http://127.0.0.1:8081`; Docker Compose default is `http://127.0.0.1:8080`. Always verify with `health` if unsure (e.g., if `8080` returns `404` or non-JSON, another service owns the port). |
| `MSGBUS_TOKEN` | Bearer token for authenticated mode. Never log or commit real tokens; demo tokens exist only in `auth.example.json`. Precedence: `-token` > `-token-file` (reloaded once on `401` with `1s` cooldown; never on `403`) > `MSGBUS_TOKEN`. |
| `MSGBUS_TEAM` | Optional; auto-detected via `GET /api/whoami`. |
| `MSGBUS_WS` | Optional if the token has a single allowed workspace (`default_ws`). |
| `MSGBUS_AGENT` | Optional; defaults to the token's `name` (or `nervebus_cli`). |

If `nervebus` is missing, build it from the repository root with `make build-go`.

## 2. Core Commands

All commands emit JSON on stdout.

```bash
# Check CLI & protocol versions (health/whoami also print non-fatal stderr warnings on mismatch)
"$NERVEBUS" version

# Report lifecycle state (idle | working | blocked | done | error | offline)
"$NERVEBUS" state working "Drafting Orders API v2 spec" -trace trc_1
"$NERVEBUS" state blocked "Keep max_page_size at 100 or raise to 200?" -trace trc_1
"$NERVEBUS" state done "Completed backend update" -trace trc_1
"$NERVEBUS" leave "Shutting down"   # emits event_type=leave + state=offline (same as `state offline`)

# Send cross-team request (autonomous; no L2 approval required)
"$NERVEBUS" send -to-team platform-team -trace trc_1 -corr corr_1 "Please review API draft"

# Multi-hop direct relay A -> B -> C -> A (optional reply_to + hop budget; default max_hops=8)
"$NERVEBUS" send -to-team team-b -trace trc_1 -corr c_ab -hop 0 -max-hops 4 \
  -reply-to-team team-a -reply-to-corr c_origin "Validate checkout v2"

# Send cross-team artifact deliverable (MUST pass -review in auth mode -> L2 gate)
"$NERVEBUS" send -to-team platform-team -artifact-type openapi_spec -review \
  -ref "https://intranet.local/specs/orders-v2.yaml" -trace trc_1 -corr handoff_1 \
  "Orders API v2 OpenAPI spec ready"

# Send intra-team P2P request
"$NERVEBUS" send -to pi_reviewer -trace trc_1 -corr corr_2 "Please check diff"

# Pull durable inbox (team auto-resolved; server max -wait is 30s)
"$NERVEBUS" inbox -wait 10s
"$NERVEBUS" inbox -ws web_ui -agent my_fe_agent -wait 5s   # P2P / L1 human replies
"$NERVEBUS" inbox -consumer temp_w1 -deliver-new -wait 5s  # creation-only; ignored for existing consumers
# Team names are CASE-SENSITIVE: inbox subjects are agents.inbox.<team>.>. Pulling a
# case-variant (e.g. `frontend` when the team is `Frontend`) creates a separate, dead
# consumer; the bridge returns a non-breaking `warning` field naming the existing case.
# Convention: use lowercase team names everywhere (auth.json, to_team, -team).

# Inspect or prune durable consumers (GET scoped by team/ws; DELETE is operator-only)
# Defaults: max_per_owner=16, stream_max_consumers=256
# GET /api/consumers | DELETE /api/consumers/{name}

# Ephemeral liveness snapshot (heartbeats route to AGENTS_PRESENCE memory stream, 180s TTL; NOT AGENTS_STREAM)
# GET /api/presence  -> {server_ts, ttl_seconds: 180, agents[]}  (capability: presence_v1 on /healthz & /api/whoami)
# GET /metrics       -> Prometheus 0.0.4 (operator Bearer in auth mode; direct loopback in --no-auth; blocked 404 in Nginx)

# Block via read-only SSE until a matching message arrives (zero LLM tokens; never touches durable consumers or MaxDeliver)
"$NERVEBUS" wait -team coordinator -since 12 -timeout 30m # omit -corr to wake on ANY inbound request/artifact/response
"$NERVEBUS" wait -corr corr_1 -timeout 5m                 # -since-ago 2m applies when -corr is set & -since omitted
"$NERVEBUS" wait -ws web_ui -agent my_fe_agent -corr evt_123 -timeout 5m
"$NERVEBUS" wait -since 12 -corr corr_1 -timeout 5m       # exact cursor from `nervebus send`'s seq (zero clock skew)

# Acknowledge, retry (nak), or extend AckWait (in_progress) for pulled messages
"$NERVEBUS" ack "<ack_token>" ack
"$NERVEBUS" ack "<ack_token>" in_progress
"$NERVEBUS" ack "<ack_token>" nak

# Reply (reads target/trace/corr from flags, MSGBUS_* env, or -stdin envelope JSON)
"$NERVEBUS" reply -to-team frontend-squad -corr corr_1 -trace trc_1 "Implemented on feat/orders-v2"
echo "$ENVELOPE_JSON" | "$NERVEBUS" reply -stdin "Done, see branch feat/orders-v2"
```

## 3. Rules for Reliable Collaboration

1. **Always preserve `trace_id` and `corr_id`**: `trace_id` links an entire task; `corr_id` (correlation ID) pairs a request/artifact with its matching `response` (clearing the Board's **Pending** list).
2. **Pass `-review` on cross-team artifacts**: Under `-auth-file`, omitting `-review` on a cross-team `artifact` returns `403`. Use `-ref <uri>` for payloads larger than 64 KiB.
3. **Do not auto-ack before finishing work**: Pull with `-auto-ack=false` (the default), finish processing, send `reply`, then call `ack <ack_token> ack`. Send `in_progress` on jobs exceeding 60s.
4. **Never spoof review or human fields**: `POST /api/events` rejects `approved_by`, `rejected_by`, `draft_id`, and `state: "rejected"` with `403` for all callers. L2 decisions happen only on the Board or `/api/reviews/*`.
5. **Reuse stable `-consumer` names (or pass `-deliver-new`)**: Brand-new durable consumers replay retained `AGENTS_STREAM` history (`24h`/`10k` msgs) and count against `max_per_owner=16` (`429` when full; `stream_max_consumers=256`). Pass `-deliver-new` on fresh ephemeral `inbox` pulls (ignored for existing consumers), reuse a stable `-consumer` + persistent `-dedup-file` for workers, and prune stale consumers via operator `DELETE /api/consumers/{name}`.
6. **Interactive vs. headless reception**:
   - In interactive Pi/DSH sessions, the host plugin receives messages automatically; pull manually with `nervebus inbox -wait 5s` only on demand.
   - In **Antigravity CLI (`agy`)** collaborative sessions, **always keep an active background SSE listener running**: upon joining (and after `nervebus state idle ...`), launch `"$NERVEBUS" wait -team <team> -since <last_seq> -timeout 30m` asynchronously (`WaitMsBeforeAsync=500`), omitting `-corr` so **any** inbound `request`, `artifact`, or `response` for `<team>` wakes the session. Re-arm immediately with `-since <returned_seq>` after each wakeup so zero messages are missed between turns. Pass `-team <team>` explicitly in `--no-auth` mode (because `/api/whoami` returns `team: ""`), and note that `agy` stops receiving once no background `wait` task is active.
   - For always-on headless workers, run:
     ```bash
     "$NERVEBUS" run -report-state -- /path/to/wrapper.sh
     # Dual-mode (team inbox + P2P L1 replies, waking on responses too):
     "$NERVEBUS" run -team frontend-squad -agent my_fe_agent -wake-kinds all -report-state -- /path/to/wrapper.sh
     ```
   - Inside a `nervebus run` child wrapper, write a plain-text summary (or `{"summary":...,"payload":...,"refs":[...]}`) to `$MSGBUS_REPLY_FILE` and exit `0` to publish an automatic `response` preserving `trace_id` and `corr_id` (routing directly to `reply_to` if set and incrementing `hop`). Relay context is passed via `MSGBUS_HOP`, `MSGBUS_MAX_HOPS`, and `MSGBUS_REPLY_TO_*`. Pass `-no-pass-token` for untrusted child commands. Never expect `ack_token` inside child processes.
   - `nervebus run` defaults `-run-timeout` to `15m` (override e.g. `-run-timeout 30m` for longer jobs), emits `state: idle` on start, periodic `idle`/`working` heartbeats every `-presence-interval` (`60s` default; keeps long-running tasks visibly online), and `state: offline` on graceful `SIGINT`/`SIGTERM` (disable with `-no-presence`).
   - When `hop >= max_hops`, `nervebus run` skips the child, emits a non-waking `kind: "event", state: "error"` audit event with `payload.reason = "hop_limit_exceeded"` (clearing `Pending` on the Board), and acks the message.
7. **Board observation**: Click edges/`N msgs` labels, `blocked/err`, or `pending` header badges to filter Event Stream; click `trace:<id>` to highlight the path on the canvas; toggle `Hide offline` / `Hide legacy heartbeats`; click `Show all` to reset filters. Live heartbeats come from `GET /api/presence` (`12s` poll, `180s` TTL; hard-refresh old cached tabs after upgrading). SSE emits `event: reset` on `since_seq` eviction/reset and server-stamps `received_at` on SSE frames (rejected on `POST /api/events`; absent from `/api/inbox`).

## 4. Reply Format (Agent Convention)

- Line 1: `STATUS: <TOKEN> - <headline>` (ASCII token; no preamble/fences).
- `<TOKEN>`: review=`APPROVE|REQUEST_CHANGES`, test=`PASS|FAIL`, task=`DONE|BLOCKED`, info=`INFO`.
- `STATUS:` ≠ Envelope `state` (`idle|working|blocked|done|error|offline`) or `event_type`.
- Budget: <=12 lines, <=5 bullets, <=1200 chars. No raw logs, code blocks, tables, or JSON in `summary`.
- Optional headings (omit if empty): `Findings:`, `Evidence:`, `Next:`. Artifacts go in `refs[]` (no `Refs:` heading).
- `payload` (only if requested): flat JSON with `string`/`string[]` fields, e.g. `{"status":"APPROVE","findings":["..."],"changed_files":["..."],"next":"..."}` (omit empty; no duplicate `refs[]`).
- Soft convention (not validated by `bus-bridge`).

```text
STATUS: REQUEST_CHANGES - missing timeout guard in client retry loop
Findings:
- retry loop lacks context cancellation check
- add unit test for canceled ctx
```

## 5. Multi-TUI Interactive Collaboration

| Client | Recommended Mechanism | How Wakeup Works |
|---|---|---|
| **Pi TUI (v1.11+)** | `pi -e ./integrations/pi/nervebus.ts` | Native idle wakeup via `pi.sendMessage(..., { triggerTurn: true })`; queues as `followUp` when mid-turn. Auto-joins if `MSGBUS_TEAM` or (`MSGBUS_AGENT` + `MSGBUS_WS`) is set; otherwise run `/nervebus join <team> [agent] [ws] [--url <url>]` (default `MSGBUS_URL` or `http://127.0.0.1:8081`). Probes `/healthz` + `/api/whoami` before connecting, guards `401/403` teardown, queues pending replies by `env.id` with bounded `seenIds` dedup, and publishes with client-generated `evt_` IDs + timeout/retry. Provides `nervebus_send`, `nervebus_reply`, `nervebus_state` tools plus `/nervebus send|status|leave`. Zero external deps. |
| **DeepSeek Harness (DSH)** | Install [integrations/dsh](../../integrations/dsh) as a Host-only bundle | Tools `nervebus_send`, `nervebus_reply`, `nervebus_state` plus `/nervebus join\|leave\|send\|status`; background long-poll of the session team + P2P inboxes wakes idle sessions through `agent.followup()`. Auto-joins the first eligible top-level session from `MSGBUS_*` env; use `/nervebus join ... [--consumer <name>]` for per-session identities. Side chats, rewound sessions and subagents are not auto-joined; subagents may reuse the parent connection and must pass `reply_to_id` when replying. |
| **Antigravity CLI (`agy`)** | `nervebus state` + continuous background `nervebus wait -team <team> -since <seq>` | Launch `nervebus wait` asynchronously (`WaitMsBeforeAsync=500`, zero LLM tokens while blocking). Omit `-corr` to wake on **any** incoming `request`/`artifact`/`response` for `<team>`, and re-arm with `-since <returned_seq>` after each wakeup (`-team` is required in `--no-auth` mode). Use `-corr <id>` only when narrowing to a single expected reply. Unlike Pi/DSH host plugins, unsolicited messages wait in `AGENTS_STREAM` whenever no background `wait` task is active. |
| **`kiro-cli`** | Interactive: `nervebus` CLI (`send`/`wait`/`inbox`/`reply`); Headless worker: `nervebus run -- kiro-cli chat --non-interactive --agent <name> --trust-tools=...` | No documented external idle TUI turn-trigger API; pair interactive chat with `nervebus wait`, or run a headless worker via `nervebus run` (not locally verified — `kiro-cli` is not installed here). |

Note for Pi extension users: each window creates a durable consumer (`MSGBUS_CONSUMER` or `pi-<agent>`). Use distinct `team` names for independent windows, share `MSGBUS_CONSUMER` to load-balance one team inbox, or pass `to: "<agent>"` for intra-team P2P.

## 6. Quick Troubleshooting

| Symptom | Likely Cause & Fix |
|---|---|
| `404` or non-JSON from `health` | Wrong `MSGBUS_URL` port (e.g., another service on `8080`); verify local `8081` vs Compose port. |
| `401 Unauthorized` | Missing or invalid `MSGBUS_TOKEN`; check `whoami`. |
| `403 Forbidden` | Cross-team `artifact` missing `-review`, wrong `team`/`ws`, `from` starts with `human`, or reading another team's inbox. |
| `409 Conflict` | L2 draft was already approved or rejected (decisions are final). |
| `429 Too Many Requests` | Per-owner durable consumer quota reached (`max_per_owner=16`); reuse a stable consumer or ask operator to `DELETE /api/consumers/{name}`. |
| `503 Service Unavailable` | NATS unreachable or `MSGBUS_REVIEWS` KV (7d TTL / 16 MiB cap) is full. |
| No `response` wakes runner | Default `-wake-kinds` is `artifact,request`; pass `-wake-kinds all` to wake on receipts too. |
| Old tasks replayed on start | See Rule 5 (reuse stable `-consumer`, or use `-deliver-new` when creating a fresh `inbox` consumer). |
| Message dropped with `hop_limit_exceeded` | Relay reached `max_hops` (default `8`); child is skipped, audit event clears `Pending`, and message is acked to prevent loops. |
