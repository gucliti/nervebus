# Nervebus for DeepSeek Harness

Connect a DeepSeek Harness session to a [Nervebus](../../README.md) team inbox
without shelling out to the CLI.

The Host-only bundle adds:

- the `nervebus_send`, `nervebus_reply`, and `nervebus_state` tools;
- the `/nervebus join|leave|send|status` command;
- background long-polling of the session's team inbox and P2P inbox; incoming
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
| `MSGBUS_TOKEN` | Bearer token for authenticated mode |
| `MSGBUS_TEAM` | Default team for auto-join |
| `MSGBUS_WS` | Default workspace for auto-join |
| `MSGBUS_AGENT` | Default agent name |
| `MSGBUS_CONSUMER` | Durable team-inbox consumer name (default `dsh-<agent>`) |
| `MSGBUS_DSH_AUTOJOIN` | Set `0` to disable environment auto-join |

When `MSGBUS_TEAM`, or both `MSGBUS_AGENT` and `MSGBUS_WS`, are set in the DSH
process environment, the first eligible top-level session auto-joins on
creation. Additional top-level sessions are not auto-joined; join them
explicitly with their own identity and consumer. Subagent sessions,
side-chat sessions (`origin: "side"`), and rewound sessions are not
auto-joined. If the bridge is unreachable at startup, auto-join retries with
bounded backoff until its first successful join; authentication and URL
errors stop retrying and appear in `/nervebus status`. Set
`MSGBUS_DSH_AUTOJOIN=0` to disable auto-join entirely:

```text
/nervebus join <team> [agent] [ws] [--url <url>] [--consumer <name>]
/nervebus send <to_team> <message>
/nervebus status
/nervebus leave
```

The token is read from the environment and is never written to the session
log or plugin configuration. If you need per-session identities, do not set
the `MSGBUS_*` identity variables for auto-join; use `/nervebus join` in each
session instead. `--consumer` selects the durable team-inbox consumer for that
session explicitly.

## Behavior

- Every joined session runs two long polls: the team inbox
  (`?team=...&consumer=...`) and the session P2P inbox (`?ws=...&agent=...`).
  They send `deliver_new=true`, so a newly created consumer does not replay
  retained history.
- Incoming messages are deduplicated by `envelope.id`, `ack`ed once delivered
  to the session, and passed to the model as a user message with
  `source.kind = "nervebus"`.
- `nervebus_reply` routes a response to the incoming message's `reply_to`
  metadata (or its origin team), preserving `trace_id`/`corr_id` and hop
  accounting. If multiple messages are queued, it replies to the oldest one
  unless `reply_to_id` is supplied. Each incoming message can be replied to at
  most once (even with `to_team`/`corr_id` overrides); concurrent duplicate
  replies fail with `Reply already in progress`, already-replied IDs fail with
  `Already replied`, and publish failures leave the target pending for retry.
  A subagent using a parent connection must pass `reply_to_id`; an unknown
  `reply_to_id` is an error instead of falling back to another queued message.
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
  and `--consumer` for additional sessions that need separate inbox copies.
- The plugin does not persist credentials or status across DSH restarts.
- It targets the DSH Host APIs available in DSH `0.3.0-rc.4`.
