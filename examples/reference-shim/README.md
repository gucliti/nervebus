# Nervebus reference shim

`nervebus_shim.py` is a single-file Python 3.8+ client that uses only the standard library. It shows the
wire behavior of `docs/PROTOCOL.md` Profile 1 (producer) and Profile 2 (hub worker) in about 550 readable
lines. The Hub itself has no Python dependency.

**What it is not.** It is a reference, not an SDK and not a supported client. It does not implement
runner-level reply or relay behavior (reply routing, `parent_id`/`hop` budgets, `no_reply` handling).
The handler command decides what to do with each envelope. For production workers use `nervebus run`.

## Usage

```bash
export MSGBUS_URL=http://127.0.0.1:8081
export MSGBUS_TOKEN_FILE=$HOME/.config/nervebus/agent.token   # preferred; 0600 file, one token

python3 nervebus_shim.py send --id build_42 --to-team backend-team --summary "build 42 done" --no-reply
python3 nervebus_shim.py delivery build_42
python3 nervebus_shim.py worker --dedup-file ./seen.ids -- ./handle.sh
```

- `send` reuses the caller's stable `--id` on every retry. It retries transient failures (5xx, transport
  errors) with doubling backoff and never retries a 4xx (the one exception: a 401 retries once, and only when
  `MSGBUS_TOKEN_FILE` really rotated). It prints the bridge's JSON answer unchanged and
  reports `duplicate` true or false (202 on both).
- `delivery` checks `delivery_v1` in `/api/whoami`, then prints `GET /api/delivery/{id}`.
- `worker` checks `hub_v2`, an `agent` role and exactly one workspace, joins, reads `/hub/agent` by
  newline (empty lines are keepalives, frames may span chunks), runs the handler for each frame, and acks
  with a top-level JSON array while checking the returned array. It reconnects with jittered backoff after
  a clean EOF or a dropped connection and stops on `401` (after one retry only if the token file rotated)
  or any `403` other than "join required". SIGTERM
  and SIGINT wake the blocked read, call `POST /hub/leave` and exit.

Handler contract: the envelope JSON is written to the handler's stdin (one line). `MSGBUS_EVENT_ID`,
`MSGBUS_DELIVERY` (`queue|direct|broadcast`) and `MSGBUS_NO_REPLY=1` are set. Exit 0 means handled and the
frame is acked. Any other exit leaves it unacked, so the bridge redelivers it. `broadcast` frames are
never acked (the bridge keeps no ack state for them), whatever the handler returns.

Self-echo: frames whose full `(team, ws, from)` equals the shim's own identity are skipped when they are
`broadcast` (no ack) or `direct` (id recorded, then acked). Own `queue` frames are processed.

Exit codes: `0` clean stop, `1` runtime or terminal failure (401/403, redirect, rejected send), `2` usage
or configuration error (no token, bad URL, unknown flag).

## Security properties

- The token comes only from `MSGBUS_TOKEN_FILE` or `MSGBUS_TOKEN`. After a 401 the file is re-read, and
  the request is resent once only if the file now holds a different token (rotated). An unchanged,
  unreadable or empty file stops the shim without a second request, so a revoked token is never retried. There is no
  token flag. With neither set the shim exits 2 without touching the network. The token is never written to
  stdout, stderr or logs.
- `https` URLs always verify the certificate and host name. There is no insecure switch. Plain `http` is
  accepted, so use it for loopback or a trusted network only.
- Any 3xx answer is an error. The shim does not follow redirects, so `Authorization` is never forwarded.
- The handler runs from an argv list with `shell=False`, in its own process group. `MSGBUS_TOKEN` and
  `MSGBUS_TOKEN_FILE` are removed from its environment unless `--inherit-token` is passed. A timeout or a
  stop signal kills the handler's whole process group.

## Limits

- `send` does not retry `429` or honor `Retry-After`: any 4xx fails at once (except the single 401 retry after a real `MSGBUS_TOKEN_FILE` rotation). Retry such sends yourself with
  the same `--id`.
- Dedup is in memory by default, so a restart forgets what it handled. `--dedup-file` keeps handled ids in
  a 0600 file across restarts, but it is a plain id list and not a transaction with your side effects.
  Prefer idempotent handlers.
- One worker per identity (team, workspace, name): a second stream for the same identity replaces the
  first. Give each replica its own token.
- Protocol facts live in `docs/PROTOCOL.md`. If this file and the protocol disagree, the protocol wins.
