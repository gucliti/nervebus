# Observer tools (read-only alerts and digest)

Two standalone Python 3.8+ scripts (standard library only) for a `role: "observer"` token.
They only call `GET /healthz` and `GET /api/stream`; they never publish, acknowledge,
approve, reject or withdraw anything. Use Pi, DSH, `nervebus run` or the Board for actions.

## Least-privilege `observer` boundary

- Give the observer its own token with `role: "observer"` and explicit `allowed_teams`
  and `allowed_workspaces` (`"*"` means every team/workspace). Observer tokens cannot
  publish (`403`) and cannot call `/hub/*` (`403`), so they never consume hub slots or
  team queue work.
- The token is read only from `MSGBUS_TOKEN_FILE` (preferred; a `0600` file, a
  group/world-readable file triggers a stderr warning) or `MSGBUS_TOKEN`: there is no
  token flag, and the token is never printed, passed to `--notify-cmd`, or logged.
  `https` verifies the certificate and host name; every `3xx` answer is refused rather
  than followed. Plain `http` to a non-loopback host sends the Bearer token in clear and
  prints a stderr warning (use `https`, or loopback behind a local tunnel).
- `nervebus_notify.py` is an alert forwarder, not a control plane: it has no approval
  callback and must not be wired to `nervebus review` or `/api/reviews/*`. Alerts carry
  the event id so a human or an authorized agent can act in the Board or CLI.
- `--notify-cmd` runs one executable with `shell=False`, the alert JSON on stdin and
  every `MSGBUS_*` variable removed from its environment (10s timeout). Delivery is
  at-least-once: the cursor advances only after the command exits `0`. A failing command
  is retried `3` times with backoff (0.5s, then 1s); if it still fails the listener exits
  `1` with a distinct stderr message and leaves the cursor before that alert, so a
  restart replays it instead of losing it. `--once` exits `0` after the first alert is
  delivered and its cursor is persisted. (`--mode stdout` flushes each JSON line before
  the cursor moves; a broken stdout pipe is the only remaining loss window.)
- Never forward payloads, `refs` URIs or secrets: alerts contain only metadata and a
  sanitized summary (control and bidi characters stripped, Markdown/mentions escaped,
  token-shaped strings redacted, at most 240 characters).

## nervebus_notify.py

Emits compact JSON lines for L1 (`kind=event` with `state` `blocked` or `error`) and
L2 (`state=pending_review`) only. Requests, responses, heartbeats and ordinary events
are ignored. Without a cursor file it starts from `/healthz` `last_seq`; with
`--cursor-file` it persists `<epoch> <seq>` atomically at mode `0600`, reads a legacy
`<seq>`, and replays from `0` with a warning when `stream_epoch` changes. An SSE
`event: reset` frame (for example a saved seq above `last_seq` or an evicted cursor)
resets the cursor to `first_seq - 1` (or `0`) and is reported on stderr.

```bash
export MSGBUS_URL=http://127.0.0.1:8081
export MSGBUS_TOKEN_FILE=$HOME/.config/nervebus/observer.token   # role=observer, 0600

mkdir -p ~/.local/state/nervebus
examples/observer-tools/nervebus_notify.py \
  --cursor-file ~/.local/state/nervebus/observer.cursor

# bounded check, or exit after the first alert
examples/observer-tools/nervebus_notify.py --timeout 10 --mode stdout
examples/observer-tools/nervebus_notify.py --once --notify-cmd /usr/local/bin/on-alert.sh
```

Each stdout alert is one JSON object with `alert` (`l1`/`l2`), `state`, `seq`, `id`,
`kind`, `event_type`, `team`, `ws`, `from`, `to_team`, `to_ws`, `to`, `trace_id`,
`corr_id`, `ts` and a sanitized `summary`. Reconnects use bounded exponential backoff
(0.5s doubling to 5s). Exit codes: `0` clean stop/timeout/`--once`, `1` runtime error
(including 401/403, a refused redirect or exhausting alert delivery retries), `2` usage
or configuration error.

## nervebus_digest.py

A pure stateless projection of `nervebus watch` NDJSON (stdin or file paths). It makes
no network calls and stores nothing. It reports open threads (requests/artifacts with `no_reply` excluded and no
later response, keyed by `corr_id` or `id` and closed by a response's `corr_id` or
`parent_id`: who still owes a reply), L2 pending drafts
versus approved/rejected/withdrawn decisions, blocked/error events, counts and the time
range. Blank lines and reset frames are ignored; malformed lines are counted as
`skipped`.

```bash
# Morning digest from the last 200 stream events
nervebus watch -last-n 200 | examples/observer-tools/nervebus_digest.py --format text
# Machine-readable, or over archived files
nervebus watch -last-n 200 | examples/observer-tools/nervebus_digest.py --format json
examples/observer-tools/nervebus_digest.py --format text ~/.local/state/nervebus/watch-2026-12-30.ndjson
```

A withdrawn L2 draft publishes no stream event, so a watch stream alone cannot tell it
apart from a pending draft; an explicit `withdrawn` event, if present, is counted.

## Archiving NDJSON with logrotate

Keep a daily `nervebus watch` log and rotate it without restarting the listener:

```bash
# ~/.local/state/nervebus/watch.log <- `nervebus watch >> watch.log 2>&1 &`
# ~/.config/logrotate/nervebus (or /etc/logrotate.d/nervebus)
/home/user/.local/state/nervebus/watch.log {
    daily
    rotate 14
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
}
```

`copytruncate` lets `nervebus watch` keep writing without a reopen signal. Pass the
rotated files to `nervebus_digest.py` (`watch.log.1.gz` must be decompressed first, e.g.
`zcat`), and run with `logrotate -s ~/.local/state/nervebus/logrotate.status ~/.config/logrotate/nervebus`.
