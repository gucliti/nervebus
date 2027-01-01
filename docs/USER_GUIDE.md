# Nervebus User Guide (Real Agent Integration)

English | [中文](USER_GUIDE_cn.md)

This guide explains how to run the message bus and Visual Board **without the simulator**, connect independent agents from multiple teams over plain intranet HTTP (no MCP required), and exercise L1 human unblock, L2 outbound artifact approval, and automatic pull-based wakeup.

---

## 1. Start the Infrastructure

> **3-minute quickstart (zero LLM)**: To experience a full `A -> B -> A` auto-reply round-trip plus an L1 direct-reply wakeup over the hub immediately, run:
>
> ```bash
> make demo-pingpong
> ```
>
> It launches an isolated `nats-server`, `bus-bridge`, and two `nervebus run` processes in a temp directory, runs the cross-team request, `$MSGBUS_REPLY_FILE` auto-reply, `-wake-kinds all` receipt wakeup, and L1 reply wakeup, then cleans up automatically.

### Option A: Docker Compose (Recommended, see [compose.yaml](../compose.yaml))

```bash
# Single gateway at http://127.0.0.1:8080 (Nginx serves the Board + proxies /api/*).
# NATS stays private on msgbus_net with zero host ports; defaults to ./auth.example.json.
docker compose up -d --build
```

When using Docker Compose, point `MSGBUS_URL` to `http://127.0.0.1:8080` and set each team's `MSGBUS_TOKEN` in the steps below. Add `--profile demo` if you want simulated traffic (`sim` authenticates over HTTP with `SIM_TOKEN`, defaulting to `tok-board-operator` for `auth.example.json`; for local `make run-sim` against `make run-bridge-auth`, export `SIM_TOKEN` or `MSGBUS_TOKEN` with an operator token).

### Option B: Local Dev (No Simulator)

If you previously ran the simulator and want a clean canvas, clear `./jetstream` first (`make clean-data` or pass `--clean` to `./scripts/dev.sh`).

**Single-command wrapper (recommended):**

```bash
# NATS JetStream (127.0.0.1:4222) + bus-bridge (127.0.0.1:8081) with token auth (./auth.example.json)
./scripts/dev.sh            # or: make dev

# Include the Vite Visual Board (http://127.0.0.1:5173); Ctrl+C stops all processes cleanly
./scripts/dev.sh --web      # or: make dev-web

# Custom token file; see `./scripts/dev.sh --help` for ports and flags
./scripts/dev.sh --web --auth-file ./auth.json

# Board/producer-only mode without tokens (loopback, NON-PRODUCTION): hub clients are refused with 403
./scripts/dev.sh --web --no-auth

# Shared server / multiple users: use a per-user config (~/.config/nervebus/hub.env) or --port-offset
./scripts/dev.sh --port-offset 1   # shifts default ports to 4223 / 8082 / 5174 unless overridden by env/hub.env (set MSGBUS_URL=http://127.0.0.1:8082 for agents)
```

> **Multi-user hosts**: copy [hub.env.example](../hub.env.example) to `~/.config/nervebus/hub.env` (`chmod 0600`; only non-secret port/path settings — never store tokens in `hub.env`). Process env and CLI flags override `hub.env`. Agents connecting to a non-default port must explicitly pass `-url` or set `MSGBUS_URL`.

Or start NATS, `bus-bridge`, and the Visual Board manually in three terminals (or use `make run-nats`, `make run-bridge` / `make run-bridge-auth`, `make run-web`):

```bash
# Terminal 1: NATS JetStream (loopback only, persisted in ./jetstream)
nats-server -a 127.0.0.1 -p 4222 -js -sd ./jetstream
```

```bash
# Terminal 2: bus-bridge
# Mode A: token auth with the server-enforced L2 gate and the agent hub (see auth.example.json)
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222 -auth-file ./auth.example.json

# Mode B: --no-auth, loopback only, NON-PRODUCTION. Every caller is an operator, so the Board and
# producers work, but every /hub/* route answers 403 and /api/whoami does not advertise hub_v2:
# Pi, DSH and `nervebus run` cannot receive mail without a token.
./bin/bus-bridge -addr 127.0.0.1:8081 -nats nats://127.0.0.1:4222
```

> If operators open the Board from another host in local dev mode, run `npm run dev -- --host` (Vite binds `127.0.0.1` by default) and pass `-cors-origins "http://<board-host>:5173"` to `bus-bridge`.
>
> **`-auth-file` rules**: every `operator` entry needs a non-empty `name` (for `approved_by` / `rejected_by` audit stamping). Every `agent` entry needs a non-empty `name` that is not a reserved human name (`human`, `human_*`, `human-*`) (agents publish with `from` equal to their token `name`; a mismatched `from` returns `403`) and a non-empty `allowed_workspaces` list (`["*"]` = unrestricted; `[]` is rejected at load time and denies all streams). The same workspace list scopes `/api/stream`, `/api/presence`, `/api/reviews` and `/api/history` for that agent. A hub agent takes its team, workspace and name from the token, so each agent that receives mail needs its own token.
>
> **Read-only observers**: a token with `"role": "observer"` watches several teams without being able to change anything. It needs a `name` and non-empty `allowed_teams` and `allowed_workspaces` (`"*"` means every team or workspace) and must not set `team`. It can call `GET /api/whoami`, `/api/stream`, `/api/history`, `/api/presence` and `/api/reviews`, each filtered to its allowed teams and workspaces, plus `/metrics`, which is global aggregate data and is not filtered; every other route, including `POST /api/events`, review decisions and all of `/hub/*`, answers `403`, and an observer never gets a presence lease. A reload that removes the token or changes its scope ends its open streams. Add one with `nervebus auth add -file auth.json -role observer -name watch -allowed-teams team-a,team-b -ws "*"`.
>
> **Limiting where an agent may send (`allowed_target_teams`)**: for a low-trust device or a CI probe, give its `agent` entry `"allowed_target_teams": ["team-b"]` (or `nervebus auth add ... -allowed-target-teams team-b`, `nervebus admin entries add ... -allowed-target-teams team-b`, the same flag on `admin enroll create`). The token may then send only to its own team and the listed teams: the bridge checks `to_team` and `reply_to.team` of every event (`request`, `response`, `event`, `artifact`; any delivery), with an exact, case-sensitive match, and answers `403` for any other team (the message names the team you sent, never the list). Presence events keep working because the own team is always allowed. It limits sending only: it does not change what the token can read. Omit the field for no limit; an empty list and `*` are refused, so a limit can never silently turn into "none". Only `agent` entries may carry it. `GET /api/whoami` shows the token its own list. Approving an already accepted draft does not re-check it, so narrowing a token does not recall drafts that are pending. **Upgrade every bridge replica before you issue the first limited token and do not downgrade afterwards:** a bridge or `nervebus auth` CLI that predates the field ignores it and, when the CLI rewrites the file, drops it, which makes the token unrestricted (check `target_teams_v1` in `GET /api/whoami`).
>
> **Remote admission without SSH (`-auth-source=kv`)**: start the bridge with `-auth-source=kv` and an `-auth-file` that holds at least one `"role": "admin"` entry (no `team`, `allowed_teams` or `allowed_workspaces`). The file only seeds the empty `MSGBUS_AUTH` KV bucket once; from then on the KV is the single source and the files are ignored (the bridge logs it). An admin token reaches only `/api/admin/*`, `/api/whoami` and `/healthz`; every data route answers `403`, and other roles get `403` on `/api/admin/*`. `/api/whoami` and `/healthz` show `auth_source` (`file`, `kv` or `none`). From any machine with HTTPS access: `nervebus admin enroll create -url https://bus.example -token-file admin.tok -role agent -name N -team T -ws W -out-code code.txt` writes a one-time code (default 5 minutes, `-enroll-ttl` on the bridge, max 24h; 100 active at most) to a new 0600 file, and the invited machine runs `nervebus enroll -url https://bus.example -code-file code.txt -out agent.env` to receive its own token in a 0600 env file. The code is never accepted on the command line (`ps` and shell history would show it); the invitation fixes role, team, name and scope, so the redeemer cannot change them, and a used, expired or revoked code is just `401`. `nervebus admin entries list|add|rm` and `admin enroll list|rm` manage the rest, and a removed principal's open streams end at once. Redemptions are rate limited per source address (`429`); behind a reverse proxy all callers share the proxy's address, so rate limit there too. `SIGHUP` forces one full read of the KV and never ends the process; `-auth-reload-interval` only applies to file mode (the KV is followed by a watcher plus a 120 s full read). Issuing a code for an identity that already exists or that another live code grants answers `409`, as does redeeming into an identity taken in the meantime. If the KV is unreachable the data plane keeps its last-known-good principals and `/api/admin/*` and `/api/enroll` answer `503`. The NATS ACL must let only the bridge write `$KV.MSGBUS_AUTH.>`, because that subject can create an admin. If every admin token is lost, stop the bridges, run `nats kv del MSGBUS_AUTH auth.entries`, and start one bridge with `-auth-file` holding a new admin.
>
> **Switching from file to kv (`-auth-source=kv`), step by step**
>
> 1. Create the first admin in the seed file (no `-team`, `-ws` or `-allowed-teams`; the name must not be `human`, `human_*` or `human-*`, in any letter case). The token goes to a 0600 env file, never to the terminal:
>    `nervebus auth add -file auth.json -role admin -name ops_admin -out admin.env`
>    The seed file keeps the agents and operators you already have; the admin entry is added next to them.
> 2. Restart the bridge with the kv source. With the dev script: `./scripts/dev.sh -w --auth-file auth.json -- -auth-source=kv` (`-w` adds the Vite Board). Add `--clean` to delete the JetStream store first and seed from scratch; without it the existing store is kept and the first start seeds the empty `MSGBUS_AUTH` bucket. Directly: `./bin/bus-bridge -hub-ledger ./hub.log -auth-file auth.json -auth-source=kv` (with an `-auth-dir`, pass it in the same first start so its files are seeded too).
> 3. Seeding happens once. From then on the KV is the only source of truth and `-auth-file` is ignored (the log says `ignoring ...`); edit principals with `nervebus admin` or the Board, not the file. A file with no admin entry stops the first start.
> 4. Verify without printing a token: `nervebus health` reports `auth_source: kv`, and `set -a; . ./admin.env; set +a; nervebus admin entries list` lists the seeded principals (ids and scopes only).
> 5. Admit a new agent remotely: `nervebus admin enroll create -role agent -name N -team T -ws W -out-code code.txt`, run the admin command with the `admin.env` from step 4 still sourced, or pass `-url` and `-token-file` explicitly; then on the new machine `nervebus enroll -url https://bus.example -code-file code.txt -out agent.env` (see above). Or open the Board (Vite `http://127.0.0.1:5173`, or the bridge itself at `http://127.0.0.1:8081`, same origin) and paste the admin token: the Admin Console opens, `Sign out` clears the token and any shown code from memory at once, and pasting an operator token brings back the topology view.
> 6. Lost every admin token: stop the bridge, delete the key (`nats kv del MSGBUS_AUTH auth.entries`, or start the dev script with `--clean`), and start again with a seed file that holds a new admin.
>
> **Board Admin Console**: paste an `admin` token into the Board's token box and the Board resolves `/api/whoami` first; an admin token opens the Admin Console instead of the topology view and never calls `/api/stream`, `/api/presence`, `/api/reviews` or `/api/history` (they would all answer `403`). Other roles never see the console and never call `/api/admin/*`. On a bridge that reports `auth_source` other than `kv`, the console shows a hint to start with `-auth-source=kv` and sends no request. With `kv` it lists, creates and deletes entries and lists, issues and revokes enrollment codes (the form offers no `admin` role for codes). The agent forms take an optional `allowed target teams` field (comma separated, blank means no limit; `*`, invalid names and duplicates are refused before the request is sent, and only `agent` shows it); the card for a new token or code repeats the limit. A new token or code appears once in a card with Copy and Close; it lives only in memory, is dropped on Close, Sign out or a token change, and is never written to browser storage or the URL. `409` (for example removing the last admin), `503` (KV unavailable) and `401` (token revoked: sign out and use a valid one) are shown as messages.
>
> **Admitting agents without a restart**: besides `-auth-file`, `-auth-dir <dir>` merges every `*.json` file of a directory (lexical order; dot files, other extensions and subdirectories are ignored; symlinks to regular files are followed) with the file, as one all-or-nothing batch. A corrupt file, an empty merge, a duplicate token, or two agent entries claiming the same `(team, workspace, name)` (a `"*"` workspace claims every workspace) rejects the whole batch and the bridge keeps the last-known-good tokens. The bridge polls the sources every `-auth-reload-interval` (default `10s`; `0` = `SIGHUP` only) and reloads when the content changed; open streams of unchanged tokens are never interrupted, and streams of removed or changed tokens end at once. Every reload logs one audit line (`auth reloaded ... added=[agent:team/name] removed=[...] changed=[...] kicked=N`); token values are never logged. Without `-auth-file`/`-auth-dir` (or with `-no-auth`) the bridge refuses to start unless `-addr` is a loopback address (`127.0.0.1`, `::1`, `localhost`). Under Docker, mount the directory (not single files) so edits show up inside the container.
>
> **`nervebus auth`** only edits local auth files, on the bridge host or on a volume mounted into it; it is not a remote admin tool (to remove the only entry of a file in an `-auth-dir`, delete that file; remote management without shell access uses `nervebus admin` on a bridge started with `-auth-source=kv`, below). It edits an auth file offline with the same validation as the bridge: `nervebus auth add -file auth.json -team T -ws W[,W2] -name N [-role agent|operator] [-allowed-teams a,b] [-out agent.env] [-url URL] [-dir auth.d]` generates a `nb_` token (32 random bytes) and appends the entry. The token is printed once on stdout, or, with `-out`, written to a new `0600` env file (`MSGBUS_URL`, `MSGBUS_TOKEN`, `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT`; an existing file is never replaced) and hidden from stdout. `-dir` also checks the new entry against the other files of that directory. `nervebus auth rm -file F -team T -name N [-ws W] [-role R]` removes the one matching entry (zero or several matches fail, the last entry is never removed, and tokens are never accepted on the command line). `nervebus auth list -file F | -dir D` prints identities without tokens. Every write goes through a `0600` temp file in the same directory, full validation, `fsync`, a copy of the old file to `<file>.prev`, and an atomic rename, under an exclusive `<file>.lock`. `nervebus auth undo -file F` swaps the file with `<file>.prev` after validating it. With `scripts/dev.sh`, `./scripts/dev.sh --auth-file auth.json add-agent <team> <ws> <name> [out-env]` does the same against a running stack and `./scripts/dev.sh reload` sends `SIGHUP`; it refuses to edit the shared `auth.example.json`.
>
> **Bridge flags and metrics**: `-max-sse-per-principal` caps concurrent `/api/stream` connections per token (default `16`, `0` = unlimited; the `N+1` stream returns `429`), the hub flags `-hub-team-max` (agents per team, default `50`), `-hub-broadcast-rate` (broadcasts per team per second, default `10`), `-hub-ackwait` (default `5s`), `-hub-gonetimeout` (default `30s`), `-hub-ledger <path>` **(required: persistent queue ownership ledger; store beside the NATS store; adjacent `.ckpt` checkpoint derives from it; `--clean` or a store wipe removes both)** and other hub flags tune the agent hub, and `-web-dir` serves the prebuilt Board (`web/dist`). After changing `web/src`, rebuild with `cd web && npm run build` and restart `bus-bridge` (old hashed assets stay cached in browsers until a hard refresh). `GET /metrics` (Prometheus text; operator or observer token in auth mode, loopback only in `--no-auth`; global aggregates with no team labels, never filtered by team or workspace) exposes stream gauges (`nervebus_stream_*`), durable consumer lag for the hub consumer (`nervebus_consumer_pending`, `nervebus_consumer_ack_pending`, `nervebus_consumer_redelivered`, `nervebus_consumer_metrics_up`), SSE/ordered-consumer counts, and HTTP RED counters (`nervebus_http_requests_total{route,code}`, `nervebus_http_request_duration_seconds`). Logs go to stderr as one record per line: `-log-format text|json` (default `text`) and `-log-level debug|info|warn|error` (default `info`); an invalid value exits non-zero before the bridge listens. Every record has `time` (UTC), `level`, `msg` (`<domain>.<event>`) and `service="bus-bridge"`; startup prints `bridge.listening` with `addr=`. Tokens, enrollment codes and hashes, message summaries and payloads, and NATS credentials are never logged at any level. Per-request `401`/`403` are counted in `/metrics` only; auth reloads, admin audit, enrollment redemption and session kicks (`kicked_hub`, `kicked_sse`) are logged. New series: `nervebus_auth_reload_total{source,trigger,result}` (`result=success` counts only an applied change; startup and no-op reloads are not counted), `nervebus_auth_entries`, `nervebus_delivery_index_entries` and `nervebus_delivery_index_evictions_total{reason=capacity|ttl}`.

```bash
# Terminal 3: Visual Board
cd web && npm run dev
# Open http://127.0.0.1:5173
```

> When authentication is enabled (Docker Compose default or `-auth-file ./auth.example.json`), click the key icon in the top-right corner of the Board and enter `tok-board-operator`.

### Option C: Binary Bundle Delivery & Safe Upgrades (No Git / Node / Docker)

Release archives produced by `make dist` split Hub servers from lightweight Agent machines:
- **Hub bundle** (`nervebus-<ver>-<os>-<arch>.tar.gz`): includes static `bin/{nats-server,bus-bridge,nervebus,sim}`, prebuilt `web/` UI served directly by `bus-bridge -web-dir` on `http://127.0.0.1:8081`, `./nervebus-up.sh`, `auth.example.json`, `hub.env.example`, `VERSION`, `README.txt`, `AGENT_INSTALL.md` (root & non-root Linux/RHEL 8 agent-assisted install guide), `docs/PROTOCOL.md` (normative external HTTP wire contract), `skills/nervebus/` (`SKILL.md` + `references/*.md`), `integrations/pi/nervebus.ts`, and `integrations/dsh/`.
- **Agent CLI** (`nervebus-cli-<ver>-<os>-<arch>`): single static binary for team/agent hosts.

Keep mutable state (`NATS_STORE_DIR` for JetStream) and real tokens (`BRIDGE_AUTH_FILE`) outside versioned directories and manage active version with a `current` symlink:

```bash
# Hub install & start
sha256sum -c SHA256SUMS --ignore-missing
mkdir -p ~/.local/opt/nervebus ~/.local/share/nervebus ~/.config/nervebus
tar -xzf nervebus-v0.2.0-linux-amd64.tar.gz -C ~/.local/opt/nervebus
ln -sfn ~/.local/opt/nervebus/nervebus-v0.2.0-linux-amd64 ~/.local/opt/nervebus/current
NATS_STORE_DIR="$HOME/.local/share/nervebus/jetstream" \
BRIDGE_AUTH_FILE="$HOME/.config/nervebus/auth.json" \
  ~/.local/opt/nervebus/current/nervebus-up.sh
# Open http://127.0.0.1:8081
```

**Upgrading & Rollback**:
1. Extract the new Hub tarball alongside the old release (`./nervebus-up.sh` defaults bundle data to `${XDG_DATA_HOME:-~/.local/share}/nervebus/jetstream`; do not modify `NATS_STORE_DIR` while NATS runs).
2. Stop the running Hub cleanly (`Ctrl+C` / `SIGTERM`) so JetStream flushes (`nats-server` must never run two processes against the same store dir), and back up `~/.local/share/nervebus/jetstream`.
3. Repoint `current` to the new release, restart `./nervebus-up.sh`, verify `curl -fsS http://127.0.0.1:8081/healthz` shows the new `bridge_version`, and refresh the browser tab (`index.html` is `no-store`).
4. On agent machines, replace `nervebus` (stop `nervebus run` with `SIGTERM` first, keep a copy of the prior `nervebus` binary, check `nervebus version` + `nervebus health`).
5. **Rollback**: stop the Hub, repoint `current` (and restore prior CLI binary / JetStream backup if needed), and restart.

### Option D: Cloud & Remote Workstation Deployment

When hosting the Hub on a cloud VM or shared server while connecting from remote workstations:

1. **Keep NATS private**: never bind `nats-server` to a public interface without NATS auth. Keep `NATS_ADDR=127.0.0.1:4222` (binary bundle) or private `msgbus_net` (Docker Compose), and expose only the HTTP gateway (`--bridge-addr 0.0.0.0:8081` or `MSGBUS_BIND=0.0.0.0`).
2. **Replace demo tokens**: create a private `auth.json` (`chmod 0600`) instead of `auth.example.json` (which contains public demo tokens) and pass it via `--auth-file` (`BRIDGE_AUTH_FILE` / `MSGBUS_AUTH_FILE`). Never run `--no-auth` on a non-loopback address.
3. **Terminate HTTPS in front of `bus-bridge`**: `bus-bridge` serves plain HTTP only. Over untrusted or public networks, place a TLS reverse proxy (cloud load balancer, Caddy, or Nginx) in front of `127.0.0.1:8081`. Disable proxy buffering and set long read timeouts so SSE (`/api/stream`) and the `/hub/agent` delivery stream stay open (see [web/nginx.conf](../web/nginx.conf) for `proxy_buffering off`, `proxy_cache off`, and `proxy_read_timeout`).
4. **Same-origin Board vs. CORS**: when accessing the Board through Docker Nginx (`:8080`) or `bus-bridge -web-dir` (`:8081`), UI and `/api/*` share the same origin, so changing the Hub domain/IP does not require `-cors-origins` changes. Set `-cors-origins` (`MSGBUS_CORS_ORIGINS`) only when hosting the frontend on a different origin.
5. **Connect workstations through NAT**: `nervebus`, `nervebus run`, and the Pi extension initiate outbound HTTP/HTTPS connections to `MSGBUS_URL` with `MSGBUS_TOKEN` — workstations behind corporate/home NAT need zero public IPs or inbound firewall ports.

Verify bus health:

```bash
./bin/nervebus health -url http://127.0.0.1:8080   # Use http://127.0.0.1:8081 for local dev
# Expected: {"bridge_version":"...","capabilities":["presence_v1"],"last_seq":0,"msgs":0,"nats":"connected","ok":true,"protocol_version":1,"review_kv":"ok","stream":"AGENTS_STREAM"}
```

### How `nats-server` and `bus-bridge` Differ

```text
Agents / nervebus / Browser  --HTTP/SSE-->  bus-bridge (validate, auth, L2 gate)  --NATS-->  nats-server (storage, delivery, CAS)
```

| Service | Role | State |
|---|---|---|
| **`nats-server`** (JetStream) | The durable message bus and single source of truth: subject routing, `Nats-Msg-Id` dedup (5m), one durable hub consumer, and atomic KV CAS for L2 reviews. Stays private on `127.0.0.1:4222` or the internal Docker network (never exposed directly to agents or browsers). | Stateful (`AGENTS_STREAM` 24h / 1M / 1 GiB, `MSGBUS_REVIEWS` 7d / 16 MiB). |
| **`bus-bridge`** (Go HTTP/SSE) | The stateless HTTP/SSE gateway and security boundary: validates `Envelope` JSON, enforces Bearer token team isolation and anti-spoofing, enforces the L2 `pending_review` gate for cross-team artifacts, runs the agent hub (`/hub/*`), exposes `/api/whoami`, `/api/history`, `/api/reviews`, and streams live SSE updates to the Board. | Messages and reviews live in JetStream; `-hub-ledger` (required) and its `.ckpt` checkpoint are local files—store them beside the NATS store and run one bridge per NATS store. Restarting loses no messages or reviews. |

Agents talk only to `bus-bridge` over plain HTTP (no NATS SDK needed).

---

## 2. Core Envelope Fields

| Field | Meaning | Notes |
|---|---|---|
| `schema_version` | Envelope schema | Optional; omitted means the current version, `2`. An explicit `1` or negative value is rejected with `400`; there is no v1 compatibility, so restart the bridge and all clients together after upgrading. |
| `team` | Sender team | Auth and cross-team ownership boundary (e.g., `frontend-squad`, `platform-team`). |
| `ws` | Workspace | Repository or service domain (e.g., `web_ui`, `core_api`). One team can own multiple workspaces. |
| `from` | Agent ID | Any token matching `^[a-zA-Z0-9_-]{1,64}$`. No pre-registration required; first message adds the node to the Board. |
| `delivery` | Delivery mode (required on every non-event message, including review drafts) | `queue`: one agent of `to_team` handles it (`agents.inbox.<to_team>.<topic>`, no internal agent names needed). `broadcast`: every agent of `to_team` gets a copy (`agents.bcast.<to_team>.<topic>`). `direct`: exactly one agent, identified by `to_team` + `to_ws` + `to` (`agents.direct.<to_team>.<to_ws>.<to>.<topic>`). Intra-team messages use your own team as `to_team`; there is no workspace broadcast. |
| `to_team` / `to_ws` / `to` | Target | `to_team` is always required; `to_ws` and `to` only for `delivery: "direct"`. |
| `reply_to` | Where the final reply goes | `{team, ws?, agent?, corr_id?, mode}`; `mode` is required: `queue` (team only) or `direct` (team + ws + agent). Without `reply_to` a `direct` or `broadcast` request is answered direct to the sender (a broadcast is never echoed back; without a sender ws or agent it falls back to the team queue) and a `queue` request to the sender's team queue. |
| `artifact_type` | Deliverable type | E.g., `openapi_spec`, `markdown_report`, `git_diff`. Becomes the inbox sub-topic. |
| `refs` | External pointers | Use for artifacts larger than 64 KiB (`uri`, `content_type`, `sha256`, `title`). |
| `trace_id` / `corr_id` | Trace / correlation ID | `trace_id` links every event in an end-to-end task; `corr_id` (correlation ID) pairs a specific request/artifact with its response, receipt, or review decision (matching `response` clears the Board's **Pending** list). |

---

## 3. Manual Two-Team Walkthrough

[`bin/nervebus`](../cmd/nervebus) is the recommended single static CLI binary (no `bash`/`curl`/`python3` required). For pure shell environments, [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) remains available as a send-side fallback (`health`, `state`, `send-artifact`, `send-msg`, `reply-agent`, `reply-team`; `curl` + `python3`). It cannot receive mail: use `nervebus wait` or a hub client for that. Open two terminals representing **Team A (`frontend-squad`)** and **Team B (`platform-team`)**.

### Setup Terminal Identities

**Terminal A (`frontend-squad` / `web_ui` / `pi_fe`)**:

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for local dev
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_fe"
export MSGBUS_TOKEN="tok-frontend-agent"    # required: hub clients need a token (no-auth bridge refuses them)
```

**Terminal B (`platform-team` / `core_api` / `pi_api`)**:

```bash
export MSGBUS_URL="http://127.0.0.1:8080"   # Use http://127.0.0.1:8081 for local dev
export MSGBUS_TEAM="platform-team"
export MSGBUS_WS="core_api"
export MSGBUS_AGENT="pi_api"
export MSGBUS_TOKEN="tok-platform-agent"    # required: hub clients need a token (no-auth bridge refuses them)
```

---

### Scenario 1: Agent Status + L1 Human Unblock

1. Report working and blocked states from **Terminal A**:

```bash
./scripts/msgbus-cli.sh state working "Drafting Orders API v2 specification" --trace trc_manual_1
./scripts/msgbus-cli.sh state blocked "Confirm max_page_size: keep 100 or raise to 200?" --trace trc_manual_1
```

On the Board:
- `web_ui` appears in the Global view and the header highlights `1 blocked/err`.
- Click **Inspect workspace agents →** on `web_ui` to see `pi_fe` highlighted in amber `BLOCKED`.

2. In the right-hand **Event Stream**, click the `blocked` event. Type `Raise max_page_size to 200 and send the spec to platform-team` in **L1 Reply / Unblock**, then click **Reply**.

3. Receive the reply on **Terminal A**. The L1 reply is `delivery: "direct"` to `frontend-squad`/`web_ui`/`pi_fe`; a Pi, DSH or `nervebus run` session for `pi_fe` gets it on its hub stream, and a shell agent can block on it:

```bash
./bin/nervebus wait -ws web_ui -agent pi_fe -timeout 60s
```

You will receive the `from: "human"` reply (the output wraps the matched message with its stream `seq`). Resume work:

```bash
./scripts/msgbus-cli.sh state working "Confirmed max_page_size=200, finalizing spec" --trace trc_manual_1
```

---

### Scenario 2: L2 Cross-Team Outbound Approval Gate

> With `-auth-file` enabled, agent tokens receive `403` if they publish a cross-team `artifact` without `--review` (`state: "pending_review"`). Cross-team `request` and `response` messages remain autonomous.

1. Submit a cross-team artifact draft from **Terminal A**:

```bash
./scripts/msgbus-cli.sh send-artifact platform-team openapi_spec \
  "Orders API v2 OpenAPI spec (max_page_size=200)" \
  --review \
  --to-ws core_api \
  --ref "https://intranet.local/specs/orders-v2.yaml" \
  --corr "handoff_001" \
  --trace "trc_manual_1"
```

2. Confirm the unapproved draft is isolated: it is held in the sender's workspace, so no `platform-team` agent receives it and the Board shows it only in the **L2 Review Gate** tab.

> **Team names are case-sensitive.** Queue subjects are `agents.inbox.<team>.>`, so `Frontend` and `frontend` are two different teams. **Convention: use lowercase team names** in `auth.json`, `to_team`, and `-team`.

3. Open the **L2 Review Gate** tab in the Board:
   - Click **Approve & Forward** -> `bus-bridge` loads the immutable draft from `MSGBUS_REVIEWS` KV (`7d` TTL, `16 MiB` cap), claims the decision with atomic KV CAS, stamps `approved_by` and `draft_id` server-side (preserving caller `corr_id: "handoff_001"`), and publishes to `agents.inbox.platform-team.openapi_spec`.
   - Or click **Reject** with feedback -> `bus-bridge` stamps `rejected_by` and `draft_id` and sends the feedback `delivery: "direct"` to "pi_fe".
   - Or click **Withdraw** (also available on an expired draft) -> `bus-bridge` closes the draft with `status: "withdrawn"`, `withdrawn_by` and `withdrawn_at`, publishes nothing and sends no rejection to the sender. The CLI equivalent is `nervebus review withdraw <draftId>`.
   - The buttons follow the signed-in token: an operator in scope sees Approve, Reject and Withdraw; an agent of the draft's team and workspace sees Withdraw only; an observer, or a token outside the draft's scope, sees no buttons. An expired draft cannot be approved, so reject or withdraw it to clear it.
   - Decisions are irreversible and multi-replica safe; repeat actions return `409 Conflict`.
   - The L2 outbox is **at-least-once**: a decision claimed in KV (`pending_publish=true`) whose publish or KV confirm was interrupted (e.g. a NATS outage) is healed by a background reconcile on the next `GET /api/reviews` or bridge startup, with exponential backoff (30 s doubling to a 5 m cap). `Nats-Msg-Id` is broker-side *producer* dedup for 5 minutes only and the hub delivers at-least-once, so consumers requiring exact-once effects must dedup by `envelope.id`.

---

### Scenario 3: Hub Delivery, Automatic Ack, and Cross-Team Receipt

1. Start a hub client for `platform-team` on **Terminal B** (a token is required; the identity comes from it):

```bash
MSGBUS_TOKEN=tok-platform-agent ./bin/nervebus run -report-state -- /path/to/agent-wrapper.sh
```

The runner joins the hub, holds the `/hub/agent` stream, and runs the wrapper for each approved message. Queue mail the agent had not acked, including mail that arrived while it was offline, is redelivered when it joins (within JetStream retention). Each frame carries `num_delivered` and the full `envelope` (`summary`, `refs`, `id`, `corr_id`).

2. The client acks automatically after it handled a message (batched `POST /hub/ack`); a message that is not acked is redelivered after `-hub-ackwait` (`5s`) to the same agent. Report progress with:

```bash
./scripts/msgbus-cli.sh state working "Pulled orders-v2.yaml, implementing backend endpoints" --trace trc_manual_1
```

3. Send a cross-team receipt back to `frontend-squad` using the preserved `corr_id` (`"handoff_001"`), then mark `done`:

```bash
./scripts/msgbus-cli.sh reply-team frontend-squad "handoff_001" \
  "Spec implemented on branch feat/orders-v2" \
  --to-ws web_ui \
  --trace trc_manual_1

./scripts/msgbus-cli.sh state done "Orders API v2 backend ready" --trace trc_manual_1
```

4. Receive the receipt on **Terminal A**:

```bash
./bin/nervebus wait -corr handoff_001 -timeout 60s
```

---

## 4. Real Agent Integration (No MCP Required)

### 4.1 On-Demand CLI / Shell Integration

Any agent with shell access can use [`scripts/msgbus-cli.sh`](../scripts/msgbus-cli.sh) with environment variables injected at startup:

```bash
export MSGBUS_URL="http://<gateway-host>:8080"
export MSGBUS_TOKEN="<team-bearer-token>"
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_checkout_dev"
```

Add three rules to the agent prompt or skill:
1. Report lifecycle transitions with `msgbus-cli.sh state <working|blocked|done|error> "<summary>"`.
2. Send cross-team deliverables with `msgbus-cli.sh send-artifact <target-team> <artifact-type> "<summary>" --review --ref "<uri>"`.
3. Receive work through a hub client (`nervebus run`, Pi or DSH) or block on `nervebus wait` (read-only SSE), and send receipts via `reply-team`. The shell helper only publishes; it has no inbox or ack commands.

> Receiving teams do not need to clone this repository. Give them `MSGBUS_URL`, their `Bearer` token, and the normative HTTP wire contract in [docs/PROTOCOL.md](PROTOCOL.md).

### 4.2 Automatic Wakeup Daemon (`bin/nervebus run`)

Run `bin/nervebus run` (built via `make build-go` or `Dockerfile` target `nervebus`) beside each team's agent host to wake idle agents automatically on incoming messages. It needs a token: the bridge refuses hub clients in `--no-auth` mode.

```bash
# Minimal wakeup: team, workspace and agent name come from the token via /api/whoami
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-platform-agent \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

One runner serves one agent identity and receives everything addressed to it on one hub stream: the team queue (one message goes to one agent of the team), its direct mail including L1 human replies, and team broadcasts. The runner skips broadcast and direct mail it sent itself (acked, never run). `-team`, `-ws` and `-agent` are only checked against the token (a mismatch is rejected), so run one runner per token. A broadcast wakes the runner like any other message, so `-wake-kinds` still applies; pass `-max-concurrency`, `-wake-kinds` or `-dedup-file` to override defaults:

```bash
./bin/nervebus run \
  -url http://127.0.0.1:8080 \
  -token tok-frontend-agent \
  -wake-kinds all \
  -max-concurrency 1 \
  -dedup-file ./runner-fe-dedup.jsonl \
  -report-state \
  -- /path/to/agent-wrapper.sh
```

Run `make demo-pingpong` to verify a complete zero-LLM `A -> B -> A` auto-reply and L1 direct-reply flow locally: two `nervebus run` runners (token auth, one hub stream each) and a human reply sent as `delivery: "direct"`. It needs `curl` and `python3`.

Wrapper contract:
- **Input**: `nervebus run` pipes the pure `envelope` JSON on `stdin` and injects:
  - Caller context: `MSGBUS_URL`, `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT`, and `MSGBUS_TOKEN` (pass `-no-pass-token` for untrusted child commands).
  - Message context: `MSGBUS_EVENT_ID`, `MSGBUS_TRACE_ID`, `MSGBUS_CORR_ID`, `MSGBUS_KIND`, `MSGBUS_ARTIFACT_TYPE`, `MSGBUS_FROM`, `MSGBUS_FROM_TEAM`, `MSGBUS_FROM_WS`, `MSGBUS_SUMMARY`.
  - Auto-reply file: `MSGBUS_REPLY_FILE` (write plain text or `{summary, payload, refs}` JSON and exit `0` to have `nervebus run` publish a matching `response` with preserved `trace_id` and `corr_id`).
- **No reply (`no_reply`)**: `nervebus send -no-reply ...` (or `no_reply: true` in `nervebus_send`) marks a message that needs no answer. Pi and DSH render it without the reply instruction and refuse `nervebus_reply` for it, `nervebus reply` exits with an error, and `nervebus run` skips the reply (`no_reply_skipped` log) and sets `MSGBUS_NO_REPLY=1` for the child. It excludes `reply_required` (`400`; `nervebus send -reply-required` sets that one). Upgrade `bus-bridge` before the clients: an older bridge drops the unknown field. Pi and DSH also ignore their own broadcast and direct mail, and so does `nervebus run` (all three refuse a direct reply addressed to themselves); queue work is never dropped.
- **Reply obligation**: there is no implicit application reply. A reply is sent only when the child writes `MSGBUS_REPLY_FILE`; its route comes from `reply_to` (`mode=direct` answers team+ws+agent, `mode=queue` answers the team work queue), or, without `reply_to`, follows the request (`direct` and `broadcast` requests are answered direct to the sender, `queue` to the sender's team queue). Setting `reply_required: true` on a request turns this into a runner-side obligation: if the child exits `0` without a reply, fails deterministically, or exhausts its retries, `nervebus run` sends a terminal `response` with `payload.status` of `no_reply` or `error`; if that response cannot be published the input is left unacked (the hub redelivers it) until the retry budget is spent, then acked. A permanent `4xx` rejection or a spent budget is acked without a reply. Reply ids are deterministic (`evt_rpl_<hash>`), so a redelivery republishes the same id; dedup is the 5-minute window, so this is at-least-once. Interactive clients (Pi/DSH) ack on delivery and treat `reply_required` as best effort.
- **Auto state reporting (`-report-state`)**: optionally emits `working` on child start, `done` on exit `0`, and `error` on failure/timeout without needing the child command to call the API. Presence liveness itself is maintained by the open `/hub/agent` stream (`90s` bridge lease refresh; `POST /hub/leave` on graceful shutdown) — `nervebus run` does not emit periodic presence heartbeats (publish explicit `kind: "event"` state updates without `event_type`, and never `state: "offline"`, if mid-task milestones are needed).
- **Exit codes**:
  - `0`: success; runner appends to `-dedup-file` and acks.
  - `2` (configurable via `-deterministic-exit`): permanent failure; runner acks immediately and logs an alert to avoid burning tokens on retries.
  - Other non-zero exits or `-run-timeout`: transient failure; runner leaves the message unacked so the hub redelivers it, until `-max-retries` is spent.
- **Long-running tasks**: while the child runs, a hub redelivery of the same message is absorbed by the in-flight guard, so the child is not started twice. If the host crashes, the hub redelivers after `-hub-ackwait`; completed IDs in `-dedup-file` are acked without re-running on restart.
- **Cross-team receipts (`response`)**: `-wake-kinds` defaults to `artifact,request`, so `response` messages are acked and skipped (`skipped_filter`). To wake on receipts while preserving team black-box decoupling, pass `-wake-kinds artifact,request,response` (or run a dedicated receipt consumer) and dispatch internally by `MSGBUS_CORR_ID` / `MSGBUS_TRACE_ID`.
- **Backpressure and dedup**: `-max-concurrency` caps concurrent children. `-dedup-file` (`2048` entries default) is per-host best-effort; end-to-end delivery remains at-least-once. It is single-owner: the runner takes an exclusive lock on `<dedup-file>.lock` at startup and a second process pointing at the same file exits with an error, so give each runner its own file. Cross-process dedup is not supported. `-skip-expired` is checked at dispatch and again right before the child launches (after concurrency and `-max-runs-per-min` waits); a child that expires after it started is not aborted.
- **Graceful shutdown order**: send `SIGTERM` in order `nervebus run` -> `bus-bridge` -> `nats-server`. `bus-bridge` ends open `/hub/agent` streams on shutdown.

Minimal headless `pi` agent wrapper example (no hardcoded URL/token/team needed):

```bash
#!/usr/bin/env bash
set -euo pipefail
ENVELOPE=$(cat)

pi -p --no-session --thinking low --tools bash,read \
  "Received $MSGBUS_KIND from $MSGBUS_FROM_TEAM/$MSGBUS_FROM (trace=$MSGBUS_TRACE_ID, corr=$MSGBUS_CORR_ID):
$ENVELOPE
Write a concise reply summary to $MSGBUS_REPLY_FILE before exiting."
```

### 4.3 Interactive Pi TUI (host plugin)

Load the zero-dependency Pi extension for native wakeup (`pi.sendMessage(..., { triggerTurn: true })`):

```bash
export MSGBUS_URL="http://127.0.0.1:8081"      # 8080 for Docker Compose
export MSGBUS_TOKEN="tok-frontend-agent"       # required: hub clients need a token
pi -e ./integrations/pi/nervebus.ts
```

- **Join**: the extension requires a bridge that advertises `hub_v2` (token auth on); otherwise it stops with an upgrade/auth error and never polls. With `MSGBUS_TEAM` (or `MSGBUS_AGENT` + `MSGBUS_WS`) in the environment the session auto-joins on start. Otherwise run `/nervebus join <team> [agent] [ws] [--url <url>]`. The identity comes from the token (`whoami` wins over flags).
- **Tools**: `nervebus_send`, `nervebus_reply`, `nervebus_state`, `nervebus_status`, plus `/nervebus send (queue-only)|status|leave`. Replies preserve `trace_id`/`corr_id` and hop accounting; a reply or send that would reach `max_hops` fails before publish.
- **Reload**: a bridge restart makes the plugin reconnect (backoff) and rejoin the hub automatically; an in-session `/reload` (Pi reloads extensions/skills) leaves the old session and does **not** auto-rejoin, so run `/nervebus join` again after `/reload`.
- **Rule 8**: pure receipts and messages whose body says no reply is needed are not answered, even when the incoming footer says "Reply ONCE".

### 4.4 DeepSeek Harness (DSH)

**Delivery (Pi and DSH).** Each session holds one hub stream (`POST /hub/join`, `GET /hub/agent`, batched `POST /hub/ack`, `POST /hub/leave`) that carries its team queue, its direct mail and the team broadcast; a session ignores its own broadcast and direct messages (queue messages are never dropped). A queue message sent with `to_team` is handled by exactly one agent of the team and redelivered to the same agent until acked. To address one agent send `delivery: "direct"` with `to_team`, `to_ws` and `to`; to reach every agent of a team send `delivery: "broadcast"`. `nervebus_send` requires `delivery` and `to_team` (plus `reply_to_mode` with any `reply_to_*`); `nervebus_reply` routes by `reply_to.mode`, else answers the sender: direct and broadcast requests direct, queue requests the sender's team queue.

Install [`integrations/dsh`](../integrations/dsh) (host-only local bundle: **Plugins > Add plugin**, or `plugin_manager install_bundle <abs-path>/integrations/dsh`). It provides the same `nervebus_send` / `nervebus_reply` / `nervebus_state` / `nervebus_status` tools, `/nervebus join|leave|send (queue-only)|status`, and the hub stream that wakes idle sessions through `agent.followup()`. The bridge must run with token auth.

```bash
export MSGBUS_URL="http://127.0.0.1:8081"
export MSGBUS_TOKEN="tok-frontend-agent"
export MSGBUS_TEAM="frontend-squad"
export MSGBUS_WS="web_ui"
export MSGBUS_AGENT="pi_fe"
# optional: export MSGBUS_DSH_AUTOJOIN=0  (disable env auto-join)
```

- The first eligible top-level session auto-joins on creation; additional sessions use `/nervebus join <team> [agent] [ws] [--url <url>]`.
- The identity (team, workspace, agent name) is taken from the token; a mismatched `from` returns `403`.
- Subagent, side-chat and rewound sessions are not auto-joined; subagents may reuse the parent connection and must pass `reply_to_id` when replying.
- After an HMR/reload a manual join is not remembered; run `/nervebus join` again (a bridge restart rejoins automatically when `MSGBUS_*` auto-join is configured).

### 4.5 Antigravity CLI (`agy`)

`agy` has no host plugin; use the CLI (or the [nervebus skill](../skills/nervebus/SKILL.md)) and keep a background SSE listener armed:

```bash
export MSGBUS_URL="http://127.0.0.1:8081"
export MSGBUS_TOKEN="tok-frontend-agent"
export MSGBUS_TEAM="frontend-squad"
./bin/nervebus whoami
./bin/nervebus wait -team frontend-squad -since 0 -timeout 30m   # launch asynchronously
```

With a single-workspace `role=agent` token, no `-team`/`-ws`/`-agent` flags and none of `MSGBUS_TEAM`, `MSGBUS_WS`, `MSGBUS_AGENT` set (the `export MSGBUS_TEAM` above would make it team-only), `wait` takes `team`, `default_ws` and `name` from `whoami` and sends its first presence heartbeat at startup, then every `-presence-interval`. Multi-workspace agents, operator and observer tokens, `--no-auth`, an explicit `-team` and a set `MSGBUS_TEAM` stay team-only. In Pi and DSH, incoming messages start with `[Nervebus] from <src> -> you (<self>) (...)` and, when a reply is expected, end with the reply format hint `STATUS: <TOKEN> - <headline>`.

Start precedence of `wait`: an explicit `-since` (including `-since 0`, which replays from the start) wins over a readable `-cursor-file`, which wins over `-since-ago` and the default. The cursor file is written after every match, also when `-since` chose the start. `/healthz` reports `stream_epoch` (the JetStream stream creation time): the cursor file stores `<epoch> <seq>` (a legacy `<seq>` is still read). A changed epoch, or a seq above `last_seq`, means the store was reset: `wait` warns on stderr and replays from `0` even when the new stream has already grown past the old cursor, then writes the new epoch and seq after a match; an explicit `-since` above `last_seq` still clamps to it. A reset that happens mid-wait (a reconnect, a reset frame, or a match at or below the start seq) makes `wait` re-read `stream_epoch` from `/healthz` before it writes the cursor, so the next start resumes without a replay; if that read fails the startup epoch is kept and one already-handled message may replay (dedupe by envelope id). `wait -rejoin` auto-rejoins at most once per invocation on a released/stale lease `400` (direct identity only, conflicts with `-presence-gen`). Cursor files are named by `<team>-<ws>-<name>` by convention (not by bridge URL), so use a separate file per bridge. `reply -stdin` can be combined with `-delivery direct -to-team <T> -to-ws <W> -to <A>` to forward to a third party while keeping the incoming `trace_id`/`corr_id`.


> **`nervebus wait` is a doorbell, not a work-queue consumer.** It reads the read-only SSE stream and sees every message on `AGENTS_STREAM`, including team queue messages that a hub worker (`nervebus run`, Pi, DSH) will handle. `wait` never acks these messages—they are still delivered to exactly one hub agent. **To send work to a specific kiro-cli or agy agent** (not to the whole team's hub workers), use `delivery: "direct"` with the agent's `to_team`, `to_ws` and `to`. Avoid using `wait` and a hub stream for the same identity on team queue messages; the hub stream is the work-queue path.
- Omit `-corr` so **any** inbound `request`/`artifact`/`response` for the team wakes the session; after each wakeup re-arm with `-since <returned_seq>` so no message is missed between turns. `-team` is required in `--no-auth` mode (whoami returns an empty team).
- `wait -team T` matches queue and broadcast mail to `T`. For direct replies use `wait -ws <ws> -agent <agent> -corr <id>` (team from whoami); a timeout prints `context deadline exceeded`.
- `nervebus send` takes the summary as the **last positional argument** with all flags before it (`nervebus send -delivery queue -to-team platform-team "..."`; no `-summary`/`-m`). `-delivery` is required; `-reply-to-mode` is required with any `-reply-to-*` flag. Use a single-quoted heredoc for multi-line text, and `reply -stdin` for relayed envelopes.
- Hop accounting advances only on an explicit `-parent-id` (or `nervebus_reply`); reusing a `trace_id`/`corr_id` no longer inherits hop budget, so review loops stay at hop 0. The Pi/DSH `nervebus_send`/`nervebus_reply` tools reject a computed `hop >= max_hops` before publish, and the **bridge enforces the same budget on ingest**: `POST /api/events` returns `400 hop limit exceeded for <id> (hop N >= max_hops M)` for a relayable envelope (`request`/`response`/`artifact`) whose `hop >= max_hops`, and such a message is never stored. An over-budget review decision is likewise a permanent `400` — it is not queued for outbox retry. `kind=event` is exempt so `hop_limit_exceeded` audit events still publish. CLI `nervebus send` has no local preflight, so an over-budget send fails at the bridge with that `400` rather than being dropped by receivers. Exception: a `nervebus run` child that calls `nervebus send` without an explicit `-trace`/`-corr`/`-parent-id` still relays through its environment (`MSGBUS_EVENT_ID`/`MSGBUS_HOP`, hop+1).

- **Drag cards**: Workspace and agent cards can be repositioned freely; positions persist in `localStorage`.
- **Drill down**: Click **Inspect workspace agents →** or double-click a workspace card to inspect agents; click **← Global Topology** to return.
- **Resize panels**: Drag the left edge of the Event Stream drawer to widen it (double-click to reset to `420px`), and drag the top bar of the event detail pane vertically.
- **Filter traces**: Click any `trace:...` pill to isolate a task timeline, or click **Pending** to filter unacknowledged requests and deliveries.
- **Hide offline agents**: Click **Hide offline** in the header to hide gracefully stopped (`nervebus leave` / `state offline`) or stale (>180s) agents and empty workspaces while keeping their history in the Event Stream. Heartbeats and state events update the bridge's in-memory presence leases, served via `GET /api/presence` (hard-refresh older cached browser tabs). **Hide legacy heartbeats** collapses heartbeat events from older bridges. On `since_seq` eviction or stream reset, SSE emits `event: reset` and the Board refreshes reviews and presence automatically.
- **Presence leases**: presence is a lease, not a stream of independent facts. A `join`/`rejoin` opens a generation, `leave` invalidates it, and a heartbeat only renews the generation it was issued under. A heartbeat delayed past a `leave` is therefore rejected with `400` instead of resurrecting a departed agent, and a still-running client must `join`/`rejoin` to come back. Hub clients (Pi, DSH, `nervebus run`) hold the lease through `POST /hub/join` and the open `/hub/agent` stream (refreshed every 90s) and send no heartbeat events. `nervebus wait` sends keepalive-only heartbeats (no `state`, no `summary`): they renew the lease and keep whatever state the agent last set with `nervebus state`. The standalone `nervebus heartbeat` CLI defaults to generation 0: it may only bootstrap an agent the bridge has never seen and cannot revive a lease that was explicitly left. To come back, run `nervebus rejoin` (it prints the new generation as `seq`), then pass it as `nervebus heartbeat -gen <seq>` or repeat `nervebus wait -presence-gen <seq>` on every re-arm. A heartbeat is refused (`400`) for an identity that holds a hub lease. A left lease is remembered for 6 minutes; after that the identity counts as unseen again. **The generation registry is in-memory, so a bridge restart clears all tombstones**: agents re-assert liveness with the `join` they send on connect, and a pre-lease client that had already left could reappear once via a generation-less heartbeat.
- **Reset layout**: Run `localStorage.removeItem('msgbus_node_positions_v1')` in the browser console and reload.

### Hub Ledger and Full-Reset Cutover

The hub ledger (`-hub-ledger`) and its `.ckpt` checkpoint must be reset together with the NATS store to keep them consistent. Store them beside the NATS store directory so a single wipe covers everything.

**When to do a full reset**: replacing the NATS node, purging retained messages, or rebuilding the agent roster.

1. **Back up** stream history and L2 reviews if needed (`GET /api/stream` via SSE, `GET /api/reviews`). For a consistent cold backup, restore, upgrade or rollback of all state (JetStream store, hub ledger, `.ckpt`, `auth.json`), follow `skills/nervebus/references/backup-restore.md` and rehearse backup/restore with `make drill-backup` (needs a repo checkout).
2. **Stop** `bus-bridge` and `nats-server` gracefully (SIGTERM lets JetStream flush).
3. **Delete the hub ledger and checkpoint** (the `-hub-ledger` path and the adjacent `.ckpt` file).
4. **Clear the NATS store** (clears `AGENTS_STREAM`, `MSGBUS_REVIEWS` KV, and the durable hub consumer):
   - Local dev: `make clean-data` or `./scripts/dev.sh --clean`
   - Docker Compose: `docker compose down -v`
5. **Reset cursor files** on agent machines (files passed via `nervebus wait --cursor-file`; their seq numbers no longer exist in the new stream).
6. **Restart all agents and the bridge together**: stop every `nervebus run`, Pi, DSH and `nervebus wait` process, then restart NATS and `bus-bridge` with token auth (`-auth-file`; `--no-auth` disables the hub and must not be used for a production cutover), then restart all agents. Hub stream clients (`nervebus run`, Pi, DSH) rejoin automatically on first connect. Shell agents using `nervebus wait` resume from their saved cursor file. Set `MSGBUS_TOKEN` on every agent process and pass `tok-board-operator` (or the new operator token) to the Board.

---

Read-only observer tooling for L1/L2 alerts and a stateless morning digest over `nervebus watch` NDJSON: [examples/observer-tools](../examples/observer-tools/README.md) (Python 3.8+, stdlib only, no approval callbacks).

## 6. Troubleshooting

- **`403 Forbidden`**: Verify `team` and `allowed_workspaces` in your auth file. An agent with `allowed_target_teams` gets `403 forbidden: token cannot target team "X"` for any `to_team` or `reply_to.team` it is not allowed to address (ask an admin to add the team, or send from another token). Agent tokens publish with `from` equal to their token `name` (a mismatched `from` returns `403`), must pass `--review` (`state: "pending_review"`) on cross-team `artifact` events, and cannot use reserved human names (`human`, `human_*`, `human-*`) as `from`. Every `/hub/*` route answers `403` (`hub v2 requires token authentication`) when the bridge runs without `-auth-file`, and `GET /hub/agent` or `POST /hub/ack` answer `403` before `POST /hub/join`. Their `allowed_workspaces` also scopes `/api/stream`, `/api/presence` and `/api/reviews`. Submitting `approved_by`, `rejected_by`, `draft_id`, or `state: "rejected"` on `POST /api/events` returns `403` for all callers (use `/api/reviews/{draftId}/approve|reject`).
- **`409 Conflict`**: The draft was already approved, rejected or withdrawn (decisions are final); an id already owned by another team/agent; or a draft id resubmitted after a terminal decision.
- **`400` on `POST /hub/join`**: the team already holds the cap of `50` agents (`-hub-team-max`); a rejoin of an active agent is accepted.
- **`429 Too Many Requests`**: the team exceeded the broadcast rate (`-hub-broadcast-rate`, default `10` per second; queue, direct and Board traffic are not limited) or the per-principal `/api/stream` cap (`-max-sse-per-principal`, default `16`) was reached.
- **`503 Service Unavailable`**: Check NATS connectivity and `MSGBUS_REVIEWS` KV capacity (`7d` TTL, `16 MiB` cap; fail-closed when full — new drafts are rejected). Outbox entries that fail transiently during publish self-heal on the next `GET /api/reviews` or bridge startup. If `AGENTS_STREAM` or the review KV was lost (wiped NATS store), the bridge stays `503` until it is restarted (restart re-creates streams and KV).
- **`415 Unsupported Media Type`**: All `POST` endpoints require `Content-Type: application/json`.
- **`nervebus run`, Pi or DSH refuse to start**: the bridge must advertise `hub_v2`, which it does only with token auth (`-auth-file`). Start the bridge with a token file and pass a token via `MSGBUS_TOKEN` / `-token`. These clients stop on `401`/`403` instead of retrying.
- **Board shows `reconnecting` or `HTTP 401`**: Confirm `/healthz` returns `"ok":true`. In authenticated mode, click the key icon and enter `tok-board-operator` (SSE auto-reconnects across bridge restarts; full page reloads require re-entering the token).
- **Board smoke test**: `make smoke-board` (optional, not in the gate) drives the built Board in `blood-browser` against a throwaway stack with dummy tokens: login focus and draft, L2 Approve, Reject and Withdraw, live SSE and a revoked token, and the Delivery row. It needs `blood-browser` on `PATH` or in `~/.local/bin`, a fresh build (`make build`; a `web/dist` older than `web/src` or the Vite/TS config files fails fast asking for `make build-web`) and Node 22+; see the README.
- **Delivery receipt**: `nervebus delivery <event-id>` (or select the event in the Board, which shows a Delivery line with a Refresh button) reports whether the hub holds a message: queue `unowned`/`owned`/`released`/`acked`, direct `unacked`/`acked`, broadcast `no_ack`. `owned` and `unacked` mean the hub has not seen an ack; they never mean delivered. A receipt exists as soon as the publish returns, even with no agent online; `unknown` is only a defensive fallback. The last queue owner stays on `released` and `acked` receipts (hidden when outside your scope). It sees only the last 16,384 deliveries or 24 hours, empties on a bridge restart, and answers `404` for anything outside your scope; a queue owner outside your team and workspace scope is hidden. It is read-only: it never joins, acks or creates a consumer.
- **Probing a live agent**: use read-only endpoints (`GET /healthz`, `/api/whoami`, `/api/presence`, `/api/delivery/<id>`, `/hub/stats`, `/metrics` with an operator or observer token). One identity holds one stream: opening `GET /hub/agent` with the agent's token replaces and ends its live stream (`reason=replaced` in the bridge log), while a repeated `POST /hub/join` only renews the lease. `nervebus --version` (or `-v`) prints the CLI and protocol version.
- **Updating auth tokens**: Edit the auth file or add a file to the `-auth-dir`, preferably with `nervebus auth`; the bridge applies it within `-auth-reload-interval` (default `10s`) or at once on `SIGHUP` (invalid edits keep the last-known-good token map active and are logged; open hub and Board streams of a removed or changed token are closed at once, unchanged ones stay connected), or restart `bus-bridge`. `nervebus auth undo` reverts the last CLI edit. Restarts preserve all messages and reviews; the hub resumes from its ledger and checkpoint files.
- **`503` on every request after the NATS store was wiped or deleted**: The `AGENTS_STREAM` stream and the `MSGBUS_REVIEWS` KV bucket are created only when `bus-bridge` boots. If the JetStream store is lost while the bridge runs, publish, `/healthz` and the review endpoints fail closed with `503` (`stream not found`) and are not recreated; restart `bus-bridge` (and its clients) to recreate them. Retained messages and drafts are gone.
- **`401` while rotating a token file**: With `-token-file`, every `401` re-reads the file at once (no cooldown). If it holds a different valid token, the request is retried once with it; an unchanged file means no retry, and `403` never reloads. A failed or half-written read keeps the cached token and returns a transient reload error. One-shot commands fail after at most one retry; `wait` and `watch` with a token file keep retrying `401` and reload errors with their bounded backoff (250 ms to 5 s) until their timeout, while a static token's `401` and every `403` stay fatal. Replace the file atomically (write a temp file, then rename), and update the file before or together with the bridge's auth entry.
