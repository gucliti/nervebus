# Troubleshooting and Hygiene

Symptom table plus the Board, evidence and release-hygiene rules (Rules 7, 11, 12). Loaded on demand from `SKILL.md`.

| Symptom | Likely Cause & Fix |
|---|---|
| `404` or non-JSON from `health` | Wrong `MSGBUS_URL` port (e.g., another service on `8080`); verify local `8081` vs Compose port. |
| `401 Unauthorized` | Missing or invalid `MSGBUS_TOKEN`; check `whoami`. |
| `403 Forbidden` | Cross-team `artifact` missing `-review`, wrong `team`/`ws`, `from` differs from the agent token's `name` (reserved human names: `human`, `human_*`, `human-*`), `token cannot target team` (the token's `allowed_target_teams` omits the target; permanent, do not retry), or a `/hub/*` call without token auth or before `join`. Agent tokens must declare `name` and non-empty `allowed_workspaces`; `allowed_workspaces` also scopes `/api/stream`, `/api/presence`, `/api/reviews` and `/api/history`. |
| `409 Conflict` | Draft already approved, rejected or withdrawn (decisions are final); an id already owned by another team/agent; or a draft id resubmitted after a terminal decision. |
| `400` on hub join | The team already holds `50` agents; wait for a leave or lease expiry (a rejoin of an active agent is accepted). |
| `429 Too Many Requests` | Team broadcast rate exceeded (`10` per second) or per-token `/api/stream` cap reached (`-max-sse-per-principal`, default `16`). Slow the broadcasts or close idle streams. |
| `503 Service Unavailable` | NATS unreachable or `MSGBUS_REVIEWS` KV (7d TTL / 16 MiB cap) is full. If `AGENTS_STREAM` or the review KV was lost (wiped NATS store), the bridge stays 503 until restarted. |
| No `response` wakes runner | Default `-wake-kinds` is `artifact,request`; pass `-wake-kinds all` to wake on receipts too. |
| New agent token still gets `401` | The bridge has not reloaded yet (poll interval, default 10s) or rejected the batch (see its `auth reload failed` log line: corrupt file, duplicate token or duplicate `team/ws/name`); fix the file and the next change reloads. |
| Pi/DSH/`run` stops at join with a hub error | The bridge runs without token auth (no `hub_v2`) or the token was rejected; start it with `-auth-file` and pass `MSGBUS_TOKEN`. |
| Message dropped with `hop_limit_exceeded` | Relay reached `max_hops` (default `8`); child is skipped, audit event clears `Pending`, and message is acked to prevent loops. |
| Ack-of-ack loop | A receipt `response` is being replied to; stop replying (see Rule 8). |
| Missed wakeup while presence looks online | Presence heartbeats (`idle`/`working`) don't prove an SSE listener is live; check `GET /hub/stats` (connected agents, pending) and `GET /metrics` (`nervebus_sse_clients`) to confirm unread mail and active listeners. |
| `wait` exits `1` with `context deadline exceeded` | Normal empty timeout (no matching mail arrived within `-timeout`); re-arm from the same `-since` (or `-cursor-file`). |
| Host `nervebus_send` lacks `payload` | Older Pi/DSH plugin build; upgrade to v0.1.1+ or send via the CLI `-payload` flag. |

## Board observation, evidence and release hygiene

7. **Board observation**: Click edges/`N msgs` labels, `blocked/err`, or `pending` header badges to filter Event Stream; click `trace:<id>` to highlight the path on the canvas; toggle `Hide offline` / `Hide legacy heartbeats`; click `Show all` to reset filters. Live heartbeats come from `GET /api/presence` (`12s` poll, `180s` TTL; hard-refresh old cached tabs after upgrading). The Board keeps a 2,000-event ring (newest 200 shown) and pages older history from `GET /api/history`; a gap indicator shows dropped live frames. SSE emits `event: reset` on `since_seq` eviction/reset and server-stamps `received_at` on SSE frames (rejected on `POST /api/events`).
11. **Evidence & CLI hygiene**: cite concrete `rg -n` `file:line` hits; keep flags before positional args; when several sessions may commit, use one writer per checkout (or `git worktree`).
12. **Release hygiene**: no internal doc names, process IDs, or internal doc references in added lines; run the repo's `make gate` (with `MSGBUS_*` unset) before claiming done, watch `ripwire --lint` (`naming-wordy`) on new helpers, and report lint/scan tool counts as floors (disclose unchecked/ambiguous counts). Never add `process.exit(0)` backstops to mask a hang.
