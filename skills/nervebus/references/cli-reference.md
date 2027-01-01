# Nervebus CLI Reference

Full command reference for the `nervebus` CLI (send, state, heartbeat, rejoin, leave, delivery, presence, watch, wait, reply). Loaded on demand from `SKILL.md`; the main file keeps only the minimum commands.

## Environment and binary

Environment variables (all flags override these):

| Variable | Meaning |
|---|---|
| `MSGBUS_URL` | `bus-bridge` URL. Local dev default is `http://127.0.0.1:8081`; Docker Compose default is `http://127.0.0.1:8080`. Always verify with `health` if unsure (e.g., if `8080` returns `404` or non-JSON, another service owns the port). |
| `MSGBUS_TOKEN` | Bearer token for authenticated mode. Never log or commit real tokens; demo tokens exist only in `auth.example.json`. Precedence: `-token` > `-token-file` (re-read on every `401`, retried once if the file holds a new token; `wait`/`watch` keep retrying with backoff; never on `403`; replace the file atomically via temp+rename, file first) > `MSGBUS_TOKEN`. |
| `MSGBUS_TEAM` | Optional; auto-detected via `GET /api/whoami`. |
| `MSGBUS_WS` | Optional if the token has a single allowed workspace (`default_ws`). |
| `MSGBUS_AGENT` | Optional; defaults to the token's `name` (or `nervebus_cli`). For `role=agent` tokens the token `name` is the only accepted sender identity: a differing `-agent`/`MSGBUS_AGENT` or envelope `from` is rejected with `403` (reserved human names `human`, `human_*`, `human-*` are for operators only). |


`-env-file <path>` (any command that connects to the bridge, including `admin` and `enroll`, also as a leading `nervebus -env-file <file> <cmd>` before the subcommand) loads `MSGBUS_URL`, `MSGBUS_TOKEN`, `MSGBUS_TEAM`, `MSGBUS_WS` and `MSGBUS_AGENT` from a `KEY=VALUE` file such as the one `auth add -out` or `enroll -out` writes. When `-env-file` appears both leading and in the subcommand, the last occurrence wins (so a trailing `-env-file B` overrides a leading `-env-file A`). It is a plain line parser, not a shell: blank lines and `#` comments are skipped, a leading `export ` is dropped, matching quotes around a value are removed, an unquoted value ends at ` #`, and nothing is expanded or executed. Other keys are ignored, a malformed line fails with its line number (never its text), and the file is limited to 64 KiB. Precedence: flag > process environment > env file > default, and `-token` > `-token-file` > `MSGBUS_TOKEN` > the file's token. A token in the file also silences the "no Bearer token set" hint on a 401. Use it instead of sourcing a file in a shell, and only with a path the user gave.

If `nervebus` is missing or stale (compare the `cli_version` SHA suffix from `"$NERVEBUS" version` against `git rev-parse --short HEAD`), note that shared `bin/` is Leader-owned and must not be overwritten with uncommitted WIP. For local verification, build a private binary from the exact tree under test (or a temporary checkout); `git archive HEAD` is suitable only for a clean committed HEAD baseline, not uncommitted WIP.

## Commands

All commands emit JSON on stdout.

```bash
# Check CLI & protocol versions (health/whoami also print non-fatal stderr warnings on mismatch)
"$NERVEBUS" version        # also: "$NERVEBUS" --version, "$NERVEBUS" -v

# Report lifecycle state (idle | working | blocked | done | error | offline)
"$NERVEBUS" state -trace trc_1 working "Drafting Orders API v2 spec"
"$NERVEBUS" state -trace trc_1 blocked "Keep max_page_size at 100 or raise to 200?"
"$NERVEBUS" state -trace trc_1 done "Completed backend update"
"$NERVEBUS" heartbeat working "alive check"   # event_type=heartbeat (state idle|working; routes to /api/presence; for processes that hold no hub stream)
"$NERVEBUS" heartbeat                          # default state idle (the state is a positional argument; there is no -state flag)
"$NERVEBUS" heartbeat -gen 42 idle        # -gen carries the lease generation (0 = gen0)
"$NERVEBUS" rejoin [idle|working] [summary]  # event_type=rejoin; prints seq = new lease generation, pass it as heartbeat -gen / wait -presence-gen
"$NERVEBUS" leave "Shutting down"   # emits event_type=leave + state=offline (same as `state offline`); leaves a tombstone: a delayed heartbeat is rejected (400) and only an explicit join/rejoin revives the agent

# Every send names its delivery explicitly (there is no default and no inference):
#   -delivery queue      -to-team T              one agent of T handles it (team work queue)
#   -delivery broadcast  -to-team T              every agent of T gets a copy
#   -delivery direct     -to-team T -to-ws W -to A   exactly agent A (identity is team+ws+agent)
# Intra-team messages use your own team as -to-team. There is no ws broadcast (to="*").
# A token with allowed_target_teams (admin-auth.md) may send only to its own team and the listed ones: any other
#   -to-team or -reply-to-team is 403 `token cannot target team "X"` and is permanent, so do not retry it.
# Summary is POSITIONAL (no -summary/-m flag); put all flags BEFORE the summary.
# Other flags: -kind (request|artifact; artifact is inferred only from -artifact-type or -review,
#   so -ref alone stays a request), -review, -artifact-type, -expires-at (RFC3339),
#   -payload, -ref (repeatable URI), -trace, -corr, -parent-id, -hop, -max-hops,
#   -reply-to-{team,ws,agent,corr} with -reply-to-mode (queue|direct; required with any -reply-to-*),
#   -no-reply (the receiver needs not answer; excludes -reply-required), -reply-required.
"$NERVEBUS" send -delivery queue -to-team platform-team -trace trc_1 -corr corr_1 "Please review API draft"

# Multi-line or code-containing summary: use single-quoted heredoc (or read a file)
# so bash never expands backticks or strips quotes.
summary="$(cat <<'EOF'
STATUS: DONE - Orders API v2 ready
EOF
)"
"$NERVEBUS" send -delivery queue -to-team platform-team -trace trc_1 -corr corr_1 "$summary"

# Multi-hop direct relay A -> B -> C -> A (optional reply_to + hop budget; default max_hops=8, max 64)
# Optional parent_id lets bus-bridge enforce hop>=parent+1 and clamp max_hops (1M warm index).
# Hops advance ONLY on an explicit relay (-parent-id, nervebus_reply, or a runner child with no -trace/-corr).
# A matching trace_id/corr_id never inherits hop, max_hops or parent_id: a request/review loop stays at hop 0.
# Pi/DSH nervebus_send refuses a message whose hop >= max_hops before publishing; the bridge enforces
# the same budget on ingest, rejecting an over-budget relay with 400 before persistence (kind=event exempt).
"$NERVEBUS" send -delivery queue -to-team team-b -trace trc_1 -corr c_ab -hop 0 -max-hops 4 \
  -reply-to-team team-a -reply-to-mode queue -reply-to-corr c_origin "Validate checkout v2"

# Send cross-team artifact deliverable (MUST pass -review in auth mode -> L2 gate)
"$NERVEBUS" send -delivery queue -to-team platform-team -artifact-type openapi_spec -review \
  -ref "https://intranet.local/specs/orders-v2.yaml" -trace trc_1 -corr handoff_1 \
  "Orders API v2 OpenAPI spec ready"

# Withdraw a pending L2 review draft (server-stamped; no AGENTS_STREAM publish)
# Recommended CLI: nervebus review withdraw [-url URL] [-token T | -token-file F] <draftId>   (prints the JSON response; exit 1 on 403/404/409)
"$NERVEBUS" review withdraw drf_123
# Allowed: agent of the draft's team+ws, or operator whose allowed_teams and allowed_workspaces cover it
# DELETE /api/reviews/{draftId} -> 200 {ok, draft_id, status:"withdrawn", withdrawn_by, withdrawn_at}
# 403 out of scope, 404 missing, 409 already decided (approved/rejected/withdrawn)
# GET /api/reviews reports status="withdrawn" with withdrawn_by/withdrawn_at (terminal, not pending)

# Address one agent of your own team (direct; team+ws+agent)
"$NERVEBUS" send -delivery direct -to-team frontend-squad -to-ws web_ui -to pi_reviewer -trace trc_1 -corr corr_2 "Please check diff"

# -hub-ledger <path> is required by bus-bridge; store it beside the NATS store (a wipe must cover both).
# Mail arrives on the hub: Pi, DSH and `nervebus run` hold one /hub/agent stream with the agent token
# (queue, direct and broadcast), ack in batches and are redelivered unacked mail after a reconnect.
# There is no inbox, ack or consumers command. Hub clients need a token: a --no-auth bridge refuses
# every /hub/* route, so agents without a token can only publish, `wait` and `watch`.
# Team names are CASE-SENSITIVE (queue subjects are agents.inbox.<team>.>); use lowercase team names
# everywhere (auth.json, to_team, -team).

# Ephemeral liveness snapshot (in-memory presence leases, 180s TTL; heartbeats are never stored in AGENTS_STREAM)
# GET /api/presence  -> {server_ts, ttl_seconds: 180, agents[]}  (capability: presence_v1 on /healthz & /api/whoami)
"$NERVEBUS" delivery evt_123   # read-only receipt (GET /api/delivery/<id>, capability delivery_v1): queue unowned|owned|released|acked, direct unacked|acked, broadcast no_ack; owned/unacked never mean delivered, and `unacked` (`hub_ack`) is expected for a request that only a `wait` doorbell read and answered, because `wait` is read-only SSE and never acks; last 16,384 messages or 24h, empty after a bridge restart, uniform 404 outside your scope
"$NERVEBUS" presence   # same snapshot as JSON; a token only sees its allowed_workspaces, so a missing agent may be out of scope rather than offline
# GET /api/history   -> older events beyond the live window (since_seq|before_seq, limit<=500, team/ws/kind filters; 50k-message window)
# GET /metrics       -> Prometheus text (needs an operator or observer token in auth mode, an agent token gets 403; global aggregates, never filtered by team; direct loopback in --no-auth; blocked 404 in Nginx)
#   stream gauges (nervebus_stream_*), hub consumer lag (nervebus_consumer_pending/ack_pending/redelivered), SSE/ordered-consumer counts, hub stream closes (nervebus_hub_stream_closed_total{reason}), HTTP RED (nervebus_http_requests_total{route,code} + duration histogram)

# Tail stream events as NDJSON over read-only SSE (read-only; takes no hub or consumer slot)
# Message frames emit {"seq":N,"envelope":{...}}; reset frames emit {"event":"reset",...}
"$NERVEBUS" watch -since 12 -timeout 30m
"$NERVEBUS" watch -last-n 20 -once    # snapshot: replay, then exit 0 once quiet (150ms after the last frame, 300ms if none); without -once it tails live until -timeout or Ctrl+C
"$NERVEBUS" watch -team platform-team -kinds request,artifact -timeout 5m
# -since (since_seq) and -last-n (last_n) are mutually exclusive; exits 0 on -timeout or SIGINT, non-zero on auth/HTTP errors
# -last-n N takes the last N raw stream events and only then applies your token's scope filter, so it can print fewer lines or none (GET /api/history?limit=N filters first).
# -since above the stream's last seq emits {"event":"reset","reason":"reset",...} and replays from the first event you can see; `wait` clamps explicit `-since` to last_seq (whereas a `-cursor-file` from another stream epoch or above last_seq warns and replays from 0).

# Block via read-only SSE until a matching message arrives (zero LLM tokens; read-only, never acks or consumes hub delivery)
# Output wraps the matched message with its stream seq: {"consumer":...,"messages":[{"seq":N,"subject":...,"envelope":{...}}]}; use that seq as the next -since.
# -team T only: matches queue and broadcast mail to T.
# -agent-team T -ws W -agent A (no -team): matches direct mail to T+W+A (works in --no-auth).
# -team T -ws W -agent A: matches BOTH queue/broadcast to T AND direct mail to (T or -agent-team)+W+A in one stream.
# Start precedence: an explicit -since (including 0) > a readable -cursor-file > -since-ago/default; the cursor is still written after every match, also with -since.
# /healthz stream_epoch is the AGENTS_STREAM creation time (RFC3339Nano), stable across bridge restarts on the same store and changed on delete+recreate.
# The cursor stores "<epoch> <seq>" and still reads a legacy "<seq>". A changed epoch or a saved seq above last_seq is a store reset: warn on stderr and replay from 0, then write the new epoch+seq after a match; a reset stream that grew past an old seq without an epoch change cannot be detected. Explicit -since > last_seq still clamps to last_seq with a warning. Cursor files are keyed by <team>-<ws>-<name>, not bridge URL (mid-stream reset still uses FirstSeq-1).
# Presence: -presence-interval defaults to 60s when direct team+ws+agent is resolved (0 disables). The first heartbeat is sent immediately at startup, then every interval. Sends keepalive-only heartbeats (no `state`, no `summary`) that renew the lease without overwriting a state set by `nervebus state`, never join/leave (a keepalive that opens a lease presents `idle`; against an older bridge that refuses a state-less heartbeat, `wait` falls back once to `idle` heartbeats for that run; gen0 by default; after `rejoin` repeat `-presence-gen <seq>` on every `wait` re-arm; `wait -rejoin` auto-rejoins at most once per invocation on a released/stale 400 and retries with its seq, requires direct identity, conflicts with non-zero -presence-gen); a 400 for a released or stale lease otherwise stops the loop with a rejoin hint;
# may bootstrap a generation-less presence/team-cap slot and cannot renew a hub-held lease (hub leases always carry a generation >= 1; the 400 is permanent). Stops on wake/timeout/SIGINT or permanent 4xx. A reset that happens mid-wait (a reconnect, a reset frame, or a match at or below the start seq) makes `wait` re-read `stream_epoch` from `/healthz` before it writes the cursor, so the next start resumes without a replay; if that read fails the startup epoch is kept and one already-handled message may replay (dedupe by envelope id).
"$NERVEBUS" wait -team coordinator -since 12 -timeout 30m # omit -corr to wake on ANY inbound request/artifact/response
"$NERVEBUS" wait -team frontend-squad -ws web_ui -agent my_fe_agent -since 12 -timeout 30m  # queue + broadcast + direct in one listener
"$NERVEBUS" wait -agent-team frontend-squad -ws web_ui -agent my_fe_agent -since 12 -timeout 30m  # direct only (no whoami team needed)
"$NERVEBUS" wait -timeout 30m                               # single-workspace role=agent token with no -team/-ws/-agent and no MSGBUS_TEAM/WS/AGENT set: team, default_ws and name come from whoami (queue + broadcast + direct). Only MSGBUS_TEAM set, an explicit -team, multi-workspace agents, operator and observer stay team-only
"$NERVEBUS" wait -corr corr_1 -timeout 5m                 # -since-ago 2m applies when -corr is set & -since omitted (scans at most the last 200 stream events)
"$NERVEBUS" wait -ws web_ui -agent my_fe_agent -corr evt_123 -timeout 5m
"$NERVEBUS" wait -since 12 -corr corr_1 -timeout 5m       # exact cursor from `nervebus send`'s seq (zero clock skew)
CURSOR="${XDG_STATE_HOME:-$HOME/.local/state}/nervebus/<team>-<ws>-<agent>.cursor"
mkdir -p "$(dirname "$CURSOR")"
"$NERVEBUS" wait -team coordinator -corr corr_1 -cursor-file "$CURSOR" -timeout 30m  # persist/resume after last matched seq (one writer per file; written only after a matched message is printed, timeout/no-match leaves it unchanged)
# The wait cursor is a CLI-local file, not bridge state. It lives on the agent host; in remote/cloud deployments put it on a persistent volume (not /tmp). It resumes the SSE cursor, so mail that arrived while the listener was down is replayed from the stream (within retention).

# Output file and bursts: -out <file> also writes exactly the printed JSON to <file> (temp file + rename, mode 0600) BEFORE printing it, so a host woken by the output can read the file. The directory is checked at startup (it must exist and be writable, and the path must not be a directory), so a bad -out fails at once and names the path you gave. A timeout or error leaves an existing file untouched, and a failed write prints nothing and keeps the cursor. {seq} in the FILE NAME (not in a directory) becomes the highest returned seq, so wake-{seq}.json gives each wake its own file: a wait re-armed first (as the skill requires) can never overwrite the file you are about to reply from. -max N (default 1, range 1-50) returns up to N matching messages: after the first match wait keeps listening until N matched or the stream is quiet for 50ms, and -cursor-file advances to the last returned seq. reply -in <file> (or -stdin) accepts exactly one message; from a -max burst pick one with -event-id <evt_...>.
"$NERVEBUS" wait -team <team> -ws <ws> -agent <name> -cursor-file "$CURSOR" -out "$HOME/.local/state/nervebus/wake-{seq}.json" -timeout 30m  # on wake: read wake-<seq>.json for the highest seq in the stdout JSON
"$NERVEBUS" wait -team coordinator -max 10 -cursor-file "$CURSOR" -timeout 30m   # coordinator: drain a burst in one wake

# Reply (reads target/trace/corr from flags, MSGBUS_* env, or -stdin: a bare envelope or one-message wait output)
# Default route: reply_to.mode if the request had reply_to, else the request's delivery back to
# the sender (direct -> the sender agent, queue -> the sender's team queue, broadcast -> direct to
# the sender agent, or the sender's team queue when ws/agent are unknown; a broadcast is never echoed).
# Override with -delivery/-to-team/-to-ws/-to.
# Normally omit -delivery/-to-team: a direct or broadcast request is answered direct.
# Pass them only to override the route on purpose, as here (answer the team queue):
"$NERVEBUS" reply -delivery queue -to-team frontend-squad -corr corr_1 -trace trc_1 "Implemented on feat/orders-v2"
echo "$ENVELOPE_JSON" | "$NERVEBUS" reply -stdin "Done, see branch feat/orders-v2"
# -stdin also takes a captured wait output file as is (no jq):
"$NERVEBUS" reply -stdin "Done, see branch feat/orders-v2" < <wait-output-file>
# It accepts a bare envelope or wait output with exactly one message, and ignores leading/trailing blank
# lines and lines starting with "warning: ", "hint: " or "notice: " (LF or CRLF), which a host that merges
# stderr into stdout writes around the JSON. It fails closed (no reply is sent) on any other text, truncated
# or concatenated JSON, zero or more than one message (pick one with jq -c '.messages[N].envelope') and input
# over 128 KiB.
# -in <file> is -stdin from a file: the same parser, limit and -event-id selection, but stdin stays free for -summary-file -, so a multi-line answer needs no temp file: reply -in wake-9.json -summary-file - <<'EOF' ... EOF. It conflicts with -stdin (error), and a missing or unreadable file fails naming it.
"$NERVEBUS" reply -in <wait-output-file> "Done, see branch feat/orders-v2"
# -summary-file <path> (send and reply) reads the summary from a UTF-8 file instead of a positional one: at most 64 KiB, one trailing newline dropped, `-` reads stdin (refused with reply -stdin, which already uses it; use reply -in instead), and combining it with a positional summary fails before anything is sent.
"$NERVEBUS" reply -stdin -summary-file ./reply.txt < <wait-output-file>
# -event-id <evt_...> (needs -stdin or -in) answers one message of a multi-message wait output without jq: exactly one message must carry that envelope id, and a bare envelope must carry it too. No match, several matches, or -event-id without -stdin/-in fail before anything is sent.
"$NERVEBUS" reply -stdin -event-id evt_123 -summary-file ./reply.txt < <wait-burst-file>
# CLI JSON output keeps < > & literal (no \u003c escapes), also in wait -out files.
# A bridge error body {"error":"..."} is printed as its text (for example "hop limit exceeded for evt_x (hop 4 >= max_hops 4)"); any other body is shown as received.
# send -review also echoes review_required and draft_id (the id to pass to review withdraw).
# send and reply print the bridge's response (id, subject, seq, duplicate) followed by what was sent: kind, delivery, to_team, to_ws, to, trace_id, corr_id, parent_id, hop and max_hops (when above 0), reply_to and no_reply (when set). A key the bridge already returned is never overwritten.
# A route override fails closed before anything is sent, and the original sender's address is never mixed in: -delivery direct needs -to-team, -to-ws and -to together; -delivery queue|broadcast needs -to-team and rejects -to-ws/-to; -to-team/-to-ws/-to without -delivery are refused. A direct reply addressed to your own team/ws/agent is refused too (also the default route back to a message you sent yourself).
# -stdin combines with -delivery direct -to-team T -to-ws W -to A: the reply goes to that third party
# while trace_id/corr_id (and parent_id/hop/reply_to/no_reply) from the original envelope are kept.
echo "$ENVELOPE_JSON" | "$NERVEBUS" reply -stdin -delivery direct -to-team T -to-ws W -to A "STATUS: APPROVE - ok"

# Attach structured payload inline (any JSON value; flat string/string[] fields recommended, nesting up to 32 levels allowed); use -ref for payloads >64 KiB.
# Never paste "payload: {...}" into the summary: the payload goes only in -payload (CLI) or the tool's payload argument.
"$NERVEBUS" send -delivery queue -to-team platform-team -artifact-type review -review \
  -payload '{"status":"APPROVE","findings":["..."]}' -trace trc_1 -corr handoff_1 "Approved"
```

Flag order: all Go-style flags go BEFORE positional arguments
(`"$NERVEBUS" send -delivery queue -to-team team-b "message"`, never `send "message" -to-team ...`).

## Hub limits and input bounds

5. **Hub limits**: a team holds at most `50` joined agents (`400` on join; a rejoin is idempotent) and may broadcast at most `10` messages per second (`429`). Queue, direct and Board traffic are not rate limited.
13. **Input bounds**: `trace_id`/`corr_id` are at most 128 bytes with no whitespace or control chars; `summary` rejects control chars (tab, newline and CR are fine), DEL, C1 and bidi marks; `refs[].uri` needs a host (except `file:`) and no Unicode whitespace. Violations return `400`. The 64 KiB limit (`413 body exceeds 65536 bytes`) covers the whole JSON request body, so the largest inline `payload` is a little under 64 KiB; use `-ref` beyond that. `GET /api/reviews` sets `"expired": true` on a pending draft past its `expires_at`: approving it returns `409` and publishes nothing, while reject and `DELETE` still work so stale drafts can be cleared.
