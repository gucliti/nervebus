# Headless Runner (`nervebus run`)

Always-on headless workers: hub stream, child wrapper, reply file, timeouts and hop limits. Loaded on demand from `SKILL.md`.

- For always-on headless workers, run (pass `-dedup-file` outside git checkouts; default is `./runner-dedup.jsonl` in cwd):
  ```bash
  "$NERVEBUS" run -report-state -dedup-file /tmp/worker-dedup.jsonl -- /path/to/wrapper.sh
  # One hub stream carries the team queue, this agent's direct mail incl. L1 replies, and team broadcast
  # (own broadcast and own direct echoes are acked and skipped); identity comes from the token. Wake on responses too:
  "$NERVEBUS" run -wake-kinds all -report-state -dedup-file /tmp/worker-dedup.jsonl -- /path/to/wrapper.sh
  ```
- Inside a `nervebus run` child wrapper, write a plain-text summary (or `{"summary":...,"payload":...,"refs":[...]}`) to `$MSGBUS_REPLY_FILE` and exit `0` to publish an automatic `response` preserving `trace_id` and `corr_id` (routed by `reply_to.mode` if set, else the request's `delivery` back to the sender, with a broadcast request answered direct, and incrementing `hop`). Relay context is passed via `MSGBUS_HOP`, `MSGBUS_MAX_HOPS`, `MSGBUS_DELIVERY`, and `MSGBUS_REPLY_TO_*` (including `MSGBUS_REPLY_TO_MODE`). Pass `-no-pass-token` for untrusted child commands.
- `nervebus run` defaults `-run-timeout` to `15m` (override e.g. `-run-timeout 30m` for longer jobs), keeps its presence lease alive through the open `/hub/agent` stream (refreshed every `90s` by the bridge), and calls `POST /hub/leave` on graceful `SIGINT`/`SIGTERM`. Pass `-report-state` to emit `working` on child start and `done`/`error` on child end (for mid-task milestones, publish explicit `kind: "event"` state updates without `event_type`, and never `state: "offline"`).
- A permanent `403` on the automatic reply (for example an `-allowed-target-teams` limit that does not list the requester's team) is logged as `auto_reply_error`; the runner does not retry, acks the message and the child's exit code stays `0`, so the requester gets no answer. Include every team that sends the agent work in its `-allowed-target-teams`.
- When `hop >= max_hops`, `nervebus run` skips the child, emits a non-waking `kind: "event", state: "error"` audit event with `payload.reason = "hop_limit_exceeded"` (clearing `Pending` on the Board), and acks the message.
