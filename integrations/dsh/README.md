# Nervebus for DeepSeek Harness

Connect a DeepSeek Harness session to a [Nervebus](../../README.md) team
without shelling out to the CLI.

The Host-only bundle adds:

- the `nervebus_send`, `nervebus_reply`, `nervebus_state`, and `nervebus_status` tools;
- the `/nervebus join|leave|send (queue-only)|status` command;
- one persistent hub stream per session (queue, direct and broadcast); incoming
  messages wake the session through `agent.followup()` when it is idle.

## Install

Install this directory as a local bundle, either with the Plugin Manager
(**Plugins** > **Add plugin**) or with `plugin_manager install_bundle` using
the absolute path to this directory as the target. The integration is a
host-only bundle, so no browser half or build step is required.

## Configuration

The plugin reads the same variables as the Pi extension:

| Variable | Meaning |
| --- | --- |
| `MSGBUS_URL` | Bus bridge URL (default `http://127.0.0.1:8081`) |
| `MSGBUS_TOKEN` | Bearer token (required: the hub refuses unauthenticated clients, so the bridge must run with `-auth-file`) |
| `MSGBUS_TEAM` | Default team for auto-join |
| `MSGBUS_WS` | Default workspace for auto-join |
| `MSGBUS_AGENT` | Default agent name |
| `MSGBUS_DSH_AUTOJOIN` | Set `0` to disable environment auto-join |

When `MSGBUS_TEAM`, or both `MSGBUS_AGENT` and `MSGBUS_WS`, are set in the DSH
process environment, the first eligible top-level session auto-joins on
creation. Additional top-level sessions are not auto-joined; join them
explicitly with their own identity. Subagent sessions,
side-chat sessions (`origin: "side"`), and rewound sessions are not
auto-joined. If the bridge is unreachable at startup, auto-join retries with
bounded backoff until its first successful join; authentication and URL
errors stop retrying and appear in `/nervebus status`. Set
`MSGBUS_DSH_AUTOJOIN=0` to disable auto-join entirely:

```text
/nervebus join <team> [agent] [ws] [--url <url>]
/nervebus send <to_team> <message>      # delivery=queue
/nervebus status
/nervebus leave
```

The token is read from the environment and is never written to the session
log or plugin configuration. If you need per-session identities, do not set
the `MSGBUS_*` identity variables for auto-join; use `/nervebus join` in each
session instead.

## Behavior

- Every joined session holds one persistent hub stream (`/hub/join`, `GET /hub/agent`,
  batched `/hub/ack`, `/hub/leave`) carrying its queue, direct and broadcast
  messages. The bridge must advertise `hub_v2`; otherwise the join is rejected.
- `nervebus_send` requires `delivery` (`queue`, `broadcast` or `direct`) and
  `to_team`; `direct` also needs `to_ws` and `to`. A session ignores its own
  broadcasts.
- Incoming messages are deduplicated by `envelope.id`, `ack`ed once delivered
  to the session, and passed to the model as a user message with
  `source.kind = "nervebus"`.
- The dedup set is also persisted to a batched NDJSON file (default keyed by
  bridge URL plus team/ws/agent; override with `MSGBUS_DEDUP_FILE` or
  `MSGBUS_DEDUP_DIR`) and reloaded on join. The default file is single-owner per
  identity: two live processes with the same identity and bridge must use
  distinct dedup files (or distinct identities); no cross-process lock is taken.
- `nervebus_reply` routes a response by the incoming message's `reply_to.mode`
  (or, without `reply_to`, mirrors its `delivery` back to the sender), preserving `trace_id`/`corr_id` and hop
  accounting. If multiple messages are queued, it replies to the oldest one
  unless `reply_to_id` is supplied. Each incoming message can be replied to at
  most once (even with `to_team`/`corr_id` overrides); concurrent duplicate
  replies fail with `Reply already in progress`, already-replied IDs fail with
  `Already replied`, and publish failures leave the target pending for retry.
  A subagent using a parent connection must pass `reply_to_id`; an unknown
  `reply_to_id` is an error instead of falling back to another queued message.
- `nervebus_send` accepts `parent_id` plus `inherit_reply_to: true` to forward a
  relay: it reuses the request's `reply_to` (or derives the route back to its
  sender), keeps `trace_id`/`corr_id` when omitted, and refuses a `no_reply`
  parent. After it publishes, the parent leaves the pending replies: a default
  `nervebus_reply` skips it, and replying to it by id fails with
  `Already forwarded Nervebus message <id>; let the final recipient reply`.
  Without the flag, `parent_id` alone advances the hop and never attaches a
  `reply_to` or consumes the parent.
- Both `nervebus_send` and `nervebus_reply` echo the published metadata next to
  `id`/`subject`/`seq`/`duplicate`: `kind`, `delivery`, `to_team`, `to_ws`, `to`,
  `trace_id`, `corr_id`, `parent_id`, `hop`, `max_hops`, `reply_to` (send), and
  `no_reply` when set.
- A message with no hop budget left (`hop + 1 >= max_hops`) shows a hop-ceiling
  note instead of the reply/forward guidance, is not queued for a default
  `nervebus_reply`, and refuses explicit reply or forward calls with
  `Hop budget exhausted ...`. `max_hops` defaults to `8` when omitted.
- Reply bookkeeping (pending messages, last incoming, replied/`no_reply`/
  forwarded/hop-exhausted ids) survives a same-identity `/nervebus join` within
  the same plugin instance and is dropped by an explicit `/nervebus leave`. A
  DSH restart or plugin reload starts with fresh reply state.
- `/nervebus join` probes `/healthz` and `/api/whoami` before joining, so a
  wrong port or bad token fails fast instead of silently joining.
- Subagent sessions without their own connection may use the tools through
  their parent session's connection. Side chats and rewound sessions do not
  inherit the parent connection.
- `nervebus_state` reports state; use `/nervebus leave` to disconnect. The
  tool no longer accepts an `offline` state because the live connection would
  immediately overwrite it again.

## Limits

- This is a Host-only integration; it adds no Board panel or sidebar view.
- One connection is kept per DSH session. Environment auto-join claims at most
  one top-level session; use explicit `/nervebus join` with a distinct agent
  for additional sessions.
- The plugin does not persist credentials or status across DSH restarts.
- It targets the DSH Host APIs available in DSH `0.4.0-rc.1`.
