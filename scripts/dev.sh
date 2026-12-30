#!/usr/bin/env bash
# Nervebus Hub launcher (local source dev & binary release bundles):
#   - Supports ~/.config/nervebus/hub.env (or --config <path>) and --port-offset N
#   - Precedence: CLI flags > process env > hub.env > defaults (4222/8081/5173)
#   - Cleans up child processes on Ctrl+C / SIGTERM or unexpected child exit
#   - Token auth is the default (./auth.example.json); --no-auth is an explicit,
#     loopback-only, non-production Board/producer mode with no hub (Pi/DSH/runner) access
#   - Admit agents into a running stack without a restart: "reload" and "add-agent" subcommands
#     (the bridge also polls its auth sources every 10s and reloads on SIGHUP)
set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

ENV_NATS_ADDR="${NATS_ADDR:-}"
ENV_BRIDGE_ADDR="${BRIDGE_ADDR:-}"
ENV_WEB_PORT="${WEB_PORT:-}"
ENV_STORE_DIR="${NATS_STORE_DIR:-}"
ENV_AUTH_FILE="${BRIDGE_AUTH_FILE:-}"
ENV_WEB_DIR="${BRIDGE_WEB_DIR:-}"

CFG_NATS_ADDR=""
CFG_BRIDGE_ADDR=""
CFG_WEB_PORT=""
CFG_STORE_DIR=""
CFG_AUTH_FILE=""
CFG_WEB_DIR=""

CLI_NATS_ADDR=""
CLI_BRIDGE_ADDR=""
CLI_WEB_PORT=""
CLI_STORE_DIR=""
CLI_AUTH_FILE=""
CLI_WEB_DIR=""

NO_AUTH=0
AUTH_ARGS=()
CONFIG_PATH=""
EXPLICIT_CONFIG=0
PORT_OFFSET=""
WITH_WEB=0
FORCE_BUILD=0
CLEAN_DATA=0
VERBOSE=1
QUIET_NATS=0
BRIDGE_EXTRA_ARGS=()
SUBCMD=""
SUBARGS=()

NATS_PID=""
TAIL_PID=""
BRIDGE_PID=""
WEB_PID=""
NATS_LOG=""
BRIDGE_PIDFILE=""
WAIT_RC=0
CLEANED=0

usage() {
  cat <<'EOF'
Usage: ./scripts/dev.sh [options] [-- <extra bus-bridge flags>]
       ./scripts/dev.sh [options] reload
       ./scripts/dev.sh [options] add-agent <team> <ws> <name> [out-env-file]

Start local NATS JetStream + bus-bridge (and optionally the Vite dev Board)
with per-user config support (~/.config/nervebus/hub.env) and clean shutdown.

Options:
  -c, --config <path>       Load KEY=VALUE hub config (default: ~/.config/nervebus/hub.env if present)
      --port-offset <N>     Shift default ports by N (4222+N, 8081+N, 5173+N)
  -w, --web                 Also start the Vite dev Board (source checkout only)
  -a, --auth                Token auth with ./auth.example.json (the default when no auth file is configured)
      --auth-file <path>    Token auth with a custom auth JSON file
      --no-auth             Local Board/producer mode without tokens. Non-production, loopback bridge
                            address only, and hub clients (Pi, DSH, runner) are refused with 403.
                            Conflicts with any auth file (--auth-file, BRIDGE_AUTH_FILE, hub.env).
  -b, --build               Rebuild bin/bus-bridge before starting (source checkout only)
      --clean               Delete JetStream store directory before starting
      --nats-addr <h:p>     NATS listen address (default: 127.0.0.1:4222)
      --bridge-addr <h:p>   bus-bridge HTTP listen address (default: 127.0.0.1:8081)
      --web-port <port>     Vite dev port when --web is set (default: 5173)
      --store-dir <dir>     JetStream store dir (default: ./jetstream in repo, ~/.local/share/nervebus/jetstream in bundle)
      --web-dir <dir>       Serve built web UI assets from <dir> (auto-detects ./web/dist or bundle ./web)
  -q, --quiet-nats          Hide nats-server logs (still dumped on startup failure)
  -v, --verbose             Stream nats-server logs to stdout (default)
  -h, --help                Show this help

Switch to the KV auth source (see docs/USER_GUIDE.md "Switching from file to kv"):
  nervebus auth add -file auth.json -role admin -name ops_admin -out admin.env
  ./scripts/dev.sh --auth-file auth.json -- -auth-source=kv     (add --clean to reseed from scratch)

Subcommands (act on a running stack; pass the same --auth-file / --store-dir / --config):
  reload                    Send SIGHUP to the running bus-bridge so it re-reads its auth sources now
  add-agent <team> <ws> <name> [out-env-file]  (file auth mode only; with -auth-source=kv use "nervebus admin")
                            Append a new agent token to the auth file (never the shared auth.example.json)
                            with 'nervebus auth add'. The token goes to out-env-file (0600) when given,
                            else is printed once. The bridge admits it within ~2s with no restart and
                            without disturbing other agents' streams.

Extra bridge flags go after "--", e.g. "-- -auth-dir ./auth.d" to also merge every *.json in that
directory (all-or-nothing). Under Docker, mount the directory, not single files, so edits show up.

Config precedence: CLI flags > process env > hub.env > defaults.
EOF
}

trim_ws() {
  local s="$1"
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "$s"
}

is_uint() {
  case "$1" in
    ''|*[!0-9]*) return 1 ;;
    *) return 0 ;;
  esac
}

validate_file_perm() {
  local cfg="$1" label="$2" perm uid
  [ -f "$cfg" ] || { echo "ERROR: $label not found: $cfg" >&2; exit 2; }
  if command -v stat >/dev/null 2>&1; then
    uid="$(stat -c '%u' "$cfg")"
    perm="$(stat -c '%a' "$cfg")"
  else
    echo "ERROR: 'stat' not found; cannot verify $label permissions for $cfg" >&2
    exit 2
  fi
  [ "$uid" = "$(id -u)" ] || { echo "ERROR: $label must be owned by current user: $cfg" >&2; exit 2; }
  if [ "$(( 8#$perm & 8#022 ))" -ne 0 ]; then
    echo "ERROR: $label must not be group/world-writable (run: chmod go-w $cfg)" >&2
    exit 2
  fi
}

validate_config_perm() { validate_file_perm "$1" "config file"; }

assign_config_key() {
  local key="$1" val="$2" cfg="$3" lineno="$4"
  case "$key" in
    *TOKEN*|*SECRET*|*PASSWORD*|*PASSWD*|*PRIVATE_KEY*|*API_KEY*)
      echo "ERROR: $cfg:$lineno: secrets ($key) belong in auth.json, not hub.env" >&2
      exit 2
      ;;
    NATS_ADDR) CFG_NATS_ADDR="$val" ;;
    BRIDGE_ADDR) CFG_BRIDGE_ADDR="$val" ;;
    WEB_PORT) CFG_WEB_PORT="$val" ;;
    NATS_STORE_DIR) CFG_STORE_DIR="$val" ;;
    BRIDGE_AUTH_FILE) CFG_AUTH_FILE="$val" ;;
    BRIDGE_WEB_DIR) CFG_WEB_DIR="$val" ;;
    *)
      echo "ERROR: $cfg:$lineno: unsupported key '$key' in hub.env" >&2
      exit 2
      ;;
  esac
}

load_hub_config() {
  local cfg="$1" lineno=0 line key val
  local label="$cfg" # reported in messages; the loop below reads "$cfg"
  validate_config_perm "$cfg"
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    line="${line%$'\r'}"
    line="$(trim_ws "$line")"
    [ -z "$line" ] && continue
    case "$line" in \#*) continue ;; esac
    case "$line" in
      *=*) ;;
      *) echo "ERROR: $label:$lineno: expected KEY=VALUE" >&2; exit 2 ;;
    esac
    key="$(trim_ws "${line%%=*}")"
    val="$(trim_ws "${line#*=}")"
    case "$val" in
      \"*\") val="${val#\"}"; val="${val%\"}" ;;
      \'*\') val="${val#\'}"; val="${val%\'}" ;;
    esac
    case "$val" in
      *'$'*|*\\*|*'`'*|*';'*|*'|'*|*'&'*|*'>'*|*'<'*|*[[:cntrl:]]*)
        echo "ERROR: $label:$lineno: disallowed shell metacharacter or control char in value for $key" >&2
        exit 2
        ;;
    esac
    assign_config_key "$key" "$val" "$label" "$lineno"
  done <"$cfg"
}

split_host_port() {
  local addr="$1" label="$2" host port
  case "$addr" in
    *:*) ;;
    *) echo "ERROR: $label '$addr' must be <host:port>" >&2; exit 2 ;;
  esac
  host="$(printf '%s' "${addr%:*}" | tr -d '[]')"
  port="${addr##*:}"
  [ -n "$host" ] || host="127.0.0.1"
  if ! is_uint "$port" || [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
    echo "ERROR: invalid port in $label '$addr'" >&2
    exit 2
  fi
  printf '%s\n%s\n' "$host" "$port"
}

probe_host() {
  case "$1" in
    0.0.0.0|"::"|"") echo "127.0.0.1" ;;
    *) echo "$1" ;;
  esac
}

port_in_use() {
  (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null
}

suggest_free_offset() {
  local nh="$1" bh="$2" k np bp wp
  for k in $(seq 1 50); do
    np=$((4222 + k))
    bp=$((8081 + k))
    wp=$((5173 + k))
    if ! port_in_use "$nh" "$np" && ! port_in_use "$bh" "$bp" && ! port_in_use 127.0.0.1 "$wp"; then
      echo "$k"
      return 0
    fi
  done
  return 1
}

find_nats_bin() {
  if [ -n "${NATS_SERVER_BIN:-}" ]; then
    echo "$NATS_SERVER_BIN"
  elif [ -x "$ROOT/bin/nats-server" ]; then
    echo "$ROOT/bin/nats-server"
  else
    command -v nats-server || true
  fi
}

health_ok() {
  local url="$1"
  if command -v curl >/dev/null 2>&1; then
    curl -fsS --max-time 1 "${url}/healthz" >/dev/null 2>&1
    return $?
  fi
  if [ -x "$ROOT/bin/nervebus" ]; then
    "$ROOT/bin/nervebus" health -url "$url" >/dev/null 2>&1
    return $?
  fi
  return 1
}

# shellcheck disable=SC2329 # reached through the EXIT/INT/TERM/HUP traps
stop_pid() {
  local pid="$1"
  [ -n "$pid" ] || return 0
  kill -0 "$pid" 2>/dev/null || return 0
  if command -v pkill >/dev/null 2>&1; then
    pkill -TERM -P "$pid" 2>/dev/null || true
  fi
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 30); do
    kill -0 "$pid" 2>/dev/null || { wait "$pid" 2>/dev/null || true; return 0; }
    sleep 0.1
  done
  if command -v pkill >/dev/null 2>&1; then
    pkill -KILL -P "$pid" 2>/dev/null || true
  fi
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

# shellcheck disable=SC2329 # reached through the EXIT/INT/TERM/HUP traps
stop_stack() {
  [ "$CLEANED" -eq 0 ] || return 1
  CLEANED=1
  trap - EXIT INT TERM
  [ -z "$BRIDGE_PIDFILE" ] || rm -f "$BRIDGE_PIDFILE"
  stop_pid "$WEB_PID"
  stop_pid "$BRIDGE_PID"
  stop_pid "$TAIL_PID"
  stop_pid "$NATS_PID"
  [ -z "$NATS_LOG" ] || rm -f "$NATS_LOG"
}

# shellcheck disable=SC2329 # reached through the EXIT/INT/TERM/HUP traps
cleanup() {
  local rc=$?
  stop_stack || return 0
  exit "$rc"
}

# A stray SIGHUP (terminal hang-up, "kill -HUP" aimed at the wrong pid) must not take the
# stack down: it is forwarded to the bridge, which answers it by re-reading its auth sources.
# shellcheck disable=SC2329 # reached through the EXIT/INT/TERM/HUP traps
on_hup() {
  if [ -n "$BRIDGE_PID" ] && kill -0 "$BRIDGE_PID" 2>/dev/null; then
    kill -HUP "$BRIDGE_PID" 2>/dev/null || true
    echo "==> SIGHUP forwarded to bus-bridge (auth reload)"
  fi
}

# shellcheck disable=SC2329 # reached through the EXIT/INT/TERM/HUP traps
on_signal() {
  echo
  echo "==> Stopping Nervebus stack..."
  stop_stack || true
  exit 0
}

parse_cli() {
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -c|--config)
        [ "$#" -ge 2 ] || { echo "ERROR: --config requires a path" >&2; exit 2; }
        CONFIG_PATH="$2"; EXPLICIT_CONFIG=1; shift 2 ;;
      --port-offset)
        [ "$#" -ge 2 ] || { echo "ERROR: --port-offset requires an integer" >&2; exit 2; }
        PORT_OFFSET="$2"; shift 2 ;;
      -w|--web) WITH_WEB=1; shift ;;
      -a|--auth) CLI_AUTH_FILE="$ROOT/auth.example.json"; shift ;;
      --no-auth) NO_AUTH=1; shift ;;
      --auth-file)
        [ "$#" -ge 2 ] || { echo "ERROR: --auth-file requires a path" >&2; exit 2; }
        CLI_AUTH_FILE="$2"; shift 2 ;;
      -b|--build) FORCE_BUILD=1; shift ;;
      --clean) CLEAN_DATA=1; shift ;;
      --nats-addr)
        [ "$#" -ge 2 ] || { echo "ERROR: --nats-addr requires <host:port>" >&2; exit 2; }
        CLI_NATS_ADDR="$2"; shift 2 ;;
      --bridge-addr)
        [ "$#" -ge 2 ] || { echo "ERROR: --bridge-addr requires <host:port>" >&2; exit 2; }
        CLI_BRIDGE_ADDR="$2"; shift 2 ;;
      --web-port)
        [ "$#" -ge 2 ] || { echo "ERROR: --web-port requires a port" >&2; exit 2; }
        CLI_WEB_PORT="$2"; shift 2 ;;
      --store-dir)
        [ "$#" -ge 2 ] || { echo "ERROR: --store-dir requires <dir>" >&2; exit 2; }
        CLI_STORE_DIR="$2"; shift 2 ;;
      --web-dir)
        [ "$#" -ge 2 ] || { echo "ERROR: --web-dir requires <dir>" >&2; exit 2; }
        CLI_WEB_DIR="$2"; shift 2 ;;
      -q|--quiet-nats) QUIET_NATS=1; VERBOSE=0; shift ;;
      -v|--verbose) VERBOSE=1; QUIET_NATS=0; shift ;;
      -h|--help) usage; exit 0 ;;
      --) shift; BRIDGE_EXTRA_ARGS=("$@"); break ;;
      reload|add-agent) SUBCMD="$1"; shift; SUBARGS=("$@"); break ;;
      *) echo "ERROR: unknown option: $1 (run with --help)" >&2; exit 2 ;;
    esac
  done
}

resolve_settings() {
  local def_cfg="${XDG_CONFIG_HOME:-$HOME/.config}/nervebus/hub.env"
  if [ "$EXPLICIT_CONFIG" -eq 1 ]; then
    load_hub_config "$CONFIG_PATH"
  elif [ -f "$def_cfg" ]; then
    CONFIG_PATH="$def_cfg"
    load_hub_config "$CONFIG_PATH"
  else
    CONFIG_PATH=""
  fi

  local base_nats="${CLI_NATS_ADDR:-${ENV_NATS_ADDR:-${CFG_NATS_ADDR:-}}}"
  local base_bridge="${CLI_BRIDGE_ADDR:-${ENV_BRIDGE_ADDR:-${CFG_BRIDGE_ADDR:-}}}"
  WEB_PORT="${CLI_WEB_PORT:-${ENV_WEB_PORT:-${CFG_WEB_PORT:-}}}"

  local off=0
  if [ -n "$PORT_OFFSET" ]; then
    is_uint "$PORT_OFFSET" || { echo "ERROR: --port-offset must be a non-negative integer" >&2; exit 2; }
    off="$((10#$PORT_OFFSET))"
  fi
  [ -n "$base_nats" ] || base_nats="127.0.0.1:$((4222 + off))"
  [ -n "$base_bridge" ] || base_bridge="127.0.0.1:$((8081 + off))"
  [ -n "$WEB_PORT" ] || WEB_PORT="$((5173 + off))"

  if ! is_uint "$WEB_PORT" || [ "$WEB_PORT" -lt 1 ] || [ "$WEB_PORT" -gt 65535 ]; then
    echo "ERROR: invalid --web-port '$WEB_PORT'" >&2
    exit 2
  fi

  NATS_ADDR="$base_nats"
  BRIDGE_ADDR="$base_bridge"
  local default_store="$ROOT/jetstream"
  [ -f "$ROOT/go.mod" ] || default_store="${XDG_DATA_HOME:-$HOME/.local/share}/nervebus/jetstream"
  STORE_DIR="${CLI_STORE_DIR:-${ENV_STORE_DIR:-${CFG_STORE_DIR:-$default_store}}}"
  AUTH_FILE="${CLI_AUTH_FILE:-${ENV_AUTH_FILE:-${CFG_AUTH_FILE:-}}}"
  if [ "$NO_AUTH" -eq 1 ]; then
    [ -z "$AUTH_FILE" ] || { echo "ERROR: --no-auth conflicts with the configured auth file ($AUTH_FILE); use one or the other" >&2; exit 2; }
    AUTH_ARGS=(-no-auth)
  else
    [ -n "$AUTH_FILE" ] || AUTH_FILE="$ROOT/auth.example.json"
    AUTH_ARGS=(-auth-file "$AUTH_FILE")
  fi
  WEB_DIR="${CLI_WEB_DIR:-${ENV_WEB_DIR:-${CFG_WEB_DIR:-}}}"
}

# --no-auth has no tokens to protect the bridge, so it may only listen on loopback.
check_no_auth_bind() {
  [ "$NO_AUTH" -eq 1 ] || return 0
  case "$BRIDGE_HOST" in
    127.*|localhost|::1) ;;
    *) echo "ERROR: --no-auth is loopback-only; --bridge-addr host '${BRIDGE_HOST}' is not a loopback address" >&2; exit 2 ;;
  esac
}

print_no_auth_warning() {
  [ "$NO_AUTH" -eq 1 ] || return 0
  echo "  WARN:   --no-auth is NON-PRODUCTION: Board/producer only; /hub/* (Pi, DSH, runner) answers 403"
}

check_distinct_ports() {
  if [ "$NATS_PORT" -eq "$BRIDGE_PORT" ]; then
    echo "ERROR: NATS and bus-bridge cannot share port $NATS_PORT" >&2
    exit 2
  fi
  if [ "$WITH_WEB" -eq 1 ] && { [ "$WEB_PORT" -eq "$NATS_PORT" ] || [ "$WEB_PORT" -eq "$BRIDGE_PORT" ]; }; then
    echo "ERROR: --web-port ($WEB_PORT) must differ from NATS ($NATS_PORT) and bridge ($BRIDGE_PORT)" >&2
    exit 2
  fi
}

format_host_port() {
  local host="$1" port="$2"
  case "$host" in
    *:*) printf '[%s]:%s' "$host" "$port" ;;
    *) printf '%s:%s' "$host" "$port" ;;
  esac
}

fail_port_conflict() {
  local what="$1" addr="$2"
  echo "ERROR: ${what} (${addr}) is already in use." >&2
  local sug
  if sug="$(suggest_free_offset "$NATS_PROBE" "$BRIDGE_PROBE")"; then
    local launcher="$ROOT/scripts/dev.sh"
    [ -f "$ROOT/go.mod" ] || launcher="$ROOT/nervebus-up.sh"
    local rerun
    printf -v rerun '%q' "$launcher"
    [ "$EXPLICIT_CONFIG" -eq 0 ] || rerun+=" --config $(printf '%q' "$CONFIG_PATH")"
    [ "$WITH_WEB" -eq 0 ] || rerun+=" --web"
    [ -z "$CLI_AUTH_FILE" ] || rerun+=" --auth-file $(printf '%q' "$CLI_AUTH_FILE")"
    [ "$NO_AUTH" -eq 0 ] || rerun+=" --no-auth"
    [ "$CLEAN_DATA" -eq 0 ] || rerun+=" --clean"
    [ -z "$CLI_STORE_DIR" ] || rerun+=" --store-dir $(printf '%q' "$CLI_STORE_DIR")"
    local np=$((4222 + sug)) bp=$((8081 + sug)) wp=$((5173 + sug))
    local na ba
    na="$(format_host_port "$NATS_HOST" "$np")"
    ba="$(format_host_port "$BRIDGE_HOST" "$bp")"
    local cfg_hint="${CONFIG_PATH:-${XDG_CONFIG_HOME:-$HOME/.config}/nervebus/hub.env}"
    if [ -n "$ENV_NATS_ADDR$ENV_BRIDGE_ADDR$ENV_WEB_PORT$CFG_NATS_ADDR$CFG_BRIDGE_ADDR$CFG_WEB_PORT$CLI_NATS_ADDR$CLI_BRIDGE_ADDR$CLI_WEB_PORT" ]; then
      rerun+=" --nats-addr $(printf '%q' "$na") --bridge-addr $(printf '%q' "$ba")"
      [ "$WITH_WEB" -eq 0 ] || rerun+=" --web-port ${wp}"
      echo "       Rerun on free ports: ${rerun}" >&2
    else
      echo "       Rerun on free ports: ${rerun} --port-offset ${sug}" >&2
    fi
    echo "       Or configure defaults in ${cfg_hint}:" >&2
    echo "         NATS_ADDR=${na}" >&2
    echo "         BRIDGE_ADDR=${ba}" >&2
    [ "$WITH_WEB" -eq 0 ] || echo "         WEB_PORT=${wp}" >&2
  fi
  exit 1
}

check_prereqs_and_ports() {
  NATS_BIN="$(find_nats_bin)"
  if [ -z "$NATS_BIN" ] || [ ! -x "$NATS_BIN" ]; then
    echo "ERROR: nats-server not found (place in ./bin/nats-server, add to PATH, or set NATS_SERVER_BIN)" >&2
    exit 1
  fi
  [ -z "$AUTH_FILE" ] || [ -f "$AUTH_FILE" ] || { echo "ERROR: auth file not found: $AUTH_FILE" >&2; exit 1; }

  BRIDGE_BIN="$ROOT/bin/bus-bridge"
  # A binary built without the Makefile version stamp (a plain `go build`) reports the bare
  # version "dev", which then shows in /healthz and the Board. In a source checkout rebuild it
  # through make, which stamps the same version as `make build-go`.
  if [ "$FORCE_BUILD" -eq 0 ] && [ -x "$BRIDGE_BIN" ] && [ -f "$ROOT/go.mod" ] && command -v make >/dev/null 2>&1; then
    case "$("$BRIDGE_BIN" -version 2>/dev/null)" in
      "bus-bridge dev "*)
        echo "==> $BRIDGE_BIN reports version dev (no version stamp); rebuilding via make build-go"
        FORCE_BUILD=1
        ;;
    esac
  fi
  if [ "$FORCE_BUILD" -eq 1 ] || [ ! -x "$BRIDGE_BIN" ]; then
    if [ -f "$ROOT/go.mod" ] && command -v make >/dev/null 2>&1; then
      echo "==> Building Go binaries via make build-go..."
      make -C "$ROOT" build-go
    else
      echo "ERROR: $BRIDGE_BIN not found or not executable" >&2
      exit 1
    fi
  fi

  if [ "$WITH_WEB" -eq 1 ]; then
    [ -f "$ROOT/web/package.json" ] || { echo "ERROR: --web requires a source checkout (web/package.json missing)" >&2; exit 1; }
    command -v npm >/dev/null 2>&1 || { echo "ERROR: npm not found on PATH (required for --web)" >&2; exit 1; }
    [ -d "$ROOT/web/node_modules" ] || { echo "ERROR: web/node_modules not found. Run: cd web && npm ci" >&2; exit 1; }
    port_in_use 127.0.0.1 "$WEB_PORT" && fail_port_conflict "Vite dev port" "127.0.0.1:${WEB_PORT}"
  elif [ -z "$WEB_DIR" ]; then
    if [ -f "$ROOT/web/dist/index.html" ] && [ -d "$ROOT/web/dist/assets" ]; then
      WEB_DIR="$ROOT/web/dist"
    elif [ ! -f "$ROOT/web/package.json" ] && [ -f "$ROOT/web/index.html" ] && [ -d "$ROOT/web/assets" ]; then
      WEB_DIR="$ROOT/web"
    fi
  fi

  port_in_use "$NATS_PROBE" "$NATS_PORT" && fail_port_conflict "NATS port" "${NATS_PROBE}:${NATS_PORT}"
  port_in_use "$BRIDGE_PROBE" "$BRIDGE_PORT" && fail_port_conflict "bus-bridge port" "${BRIDGE_PROBE}:${BRIDGE_PORT}"
  return 0
}

# running_bridge_pid prints the pid of the bus-bridge this launcher started (pid file in the
# store dir), after checking that the pid still belongs to a bus-bridge.
running_bridge_pid() {
  local pidfile="$STORE_DIR/bus-bridge.pid" pid
  [ -f "$pidfile" ] || { echo "ERROR: no running stack found (missing $pidfile); same --store-dir/--config as the stack?" >&2; return 1; }
  pid="$(tr -cd '0-9' <"$pidfile")"
  if [ -z "$pid" ] || [ "$(ps -p "$pid" -o comm= 2>/dev/null | tr -d ' ')" != "bus-bridge" ]; then
    echo "ERROR: pid $pid from $pidfile is not a running bus-bridge" >&2
    return 1
  fi
  echo "$pid"
}

do_reload() {
  local pid
  pid="$(running_bridge_pid)" || exit 1
  kill -HUP "$pid"
  echo "==> SIGHUP sent to bus-bridge (pid $pid); see its log for the 'auth reloaded' line"
}

do_add_agent() {
  [ "${#SUBARGS[@]}" -ge 3 ] && [ "${#SUBARGS[@]}" -le 4 ] || { echo "Usage: dev.sh add-agent <team> <ws> <name> [out-env-file]" >&2; exit 2; }
  [ -n "$AUTH_FILE" ] || { echo "ERROR: add-agent needs an auth file; pass --auth-file <private auth.json>" >&2; exit 2; }
  if [ "$AUTH_FILE" -ef "$ROOT/auth.example.json" ]; then
    echo "ERROR: refusing to add tokens to the shared demo file auth.example.json; copy it to a private file and pass --auth-file" >&2
    exit 2
  fi
  validate_file_perm "$AUTH_FILE" "auth file"
  local cli="$ROOT/bin/nervebus"
  [ -x "$cli" ] || { echo "ERROR: $cli not found (run: make build-go)" >&2; exit 1; }
  local args=(auth add -file "$AUTH_FILE" -team "${SUBARGS[0]}" -ws "${SUBARGS[1]}" -name "${SUBARGS[2]}" -url "$BRIDGE_URL")
  [ -z "${SUBARGS[3]:-}" ] || args+=(-out "${SUBARGS[3]}")
  "$cli" "${args[@]}"
  local pid
  if pid="$(running_bridge_pid 2>/dev/null)"; then
    kill -HUP "$pid" && echo "==> bus-bridge (pid $pid) told to reload; it also polls every 10s" >&2
  else
    echo "==> no running stack found; start it, or it reloads on its next poll" >&2
  fi
}

# run_subcommand handles "reload" and "add-agent" against a running stack, then exits.
run_subcommand() {
  case "$SUBCMD" in
    reload) do_reload; exit 0 ;;
    add-agent) do_add_agent; exit 0 ;;
  esac
}

check_auth_file_perm() {
  [ "$NO_AUTH" -eq 1 ] || [ -z "$AUTH_FILE" ] || validate_file_perm "$AUTH_FILE" "auth file"
}

record_bridge_pid() {
  BRIDGE_PIDFILE="$STORE_DIR/bus-bridge.pid"
  printf '%s\n' "$BRIDGE_PID" >"$BRIDGE_PIDFILE"
  echo "==> bus-bridge pid ${BRIDGE_PID} (reload auth: ./scripts/dev.sh reload, or kill -HUP ${BRIDGE_PID})"
}

# wait_for_service_exit blocks until a service pid exits. A trapped signal (SIGHUP) also
# wakes "wait", so it only returns once a pid is really gone; the status is left in WAIT_RC.
wait_for_service_exit() {
  local p all_alive
  while :; do
    set +e
    wait -n "$@"
    WAIT_RC=$?
    set -e
    all_alive=1
    for p in "$@"; do kill -0 "$p" 2>/dev/null || all_alive=0; done
    [ "$all_alive" -eq 1 ] || return 0
  done
}

has_extra_flag() {
  local needle="$1" arg
  for arg in "${BRIDGE_EXTRA_ARGS[@]+"${BRIDGE_EXTRA_ARGS[@]}"}"; do
    case "$arg" in "$needle"|"$needle"=*|"--${needle#-}"|"--${needle#-}="*) return 0 ;; esac
  done
  return 1
}

main() {
  parse_cli "$@"
  resolve_settings

  readarray -t NATS_HP < <(split_host_port "$NATS_ADDR" "--nats-addr")
  NATS_HOST="${NATS_HP[0]}"; NATS_PORT="${NATS_HP[1]}"; NATS_PROBE="$(probe_host "$NATS_HOST")"

  readarray -t BRIDGE_HP < <(split_host_port "$BRIDGE_ADDR" "--bridge-addr")
  BRIDGE_HOST="${BRIDGE_HP[0]}"; BRIDGE_PORT="${BRIDGE_HP[1]}"; BRIDGE_PROBE="$(probe_host "$BRIDGE_HOST")"
  BRIDGE_URL="http://${BRIDGE_PROBE}:${BRIDGE_PORT}"

  run_subcommand
  check_no_auth_bind
  check_auth_file_perm
  check_distinct_ports
  check_prereqs_and_ports

  STORE_MODE="reusing existing"
  if [ "$CLEAN_DATA" -eq 1 ]; then
    echo "==> Cleaning JetStream store: $STORE_DIR"
    rm -rf "$STORE_DIR"
    STORE_MODE="fresh (--clean)"
  elif [ ! -d "$STORE_DIR" ]; then
    STORE_MODE="new store"
  fi
  # Tokens live in plaintext in the MSGBUS_AUTH KV inside the store; chmod only the store dir, never its parent.
  mkdir -p "$STORE_DIR" && chmod 700 "$STORE_DIR"

  NATS_LOG="$(mktemp -t nervebus-nats-XXXXXX.log)"
  trap cleanup EXIT
  trap on_signal INT TERM
  trap on_hup HUP

  echo "==> Starting nats-server (${NATS_HOST}:${NATS_PORT}, store=${STORE_DIR})..."
  "$NATS_BIN" -a "$NATS_HOST" -p "$NATS_PORT" -js -sd "$STORE_DIR" >"$NATS_LOG" 2>&1 &
  NATS_PID=$!

  local ready=0
  for _ in $(seq 1 50); do
    kill -0 "$NATS_PID" 2>/dev/null || break
    if port_in_use "$NATS_PROBE" "$NATS_PORT"; then ready=1; break; fi
    sleep 0.1
  done
  if [ "$ready" -ne 1 ]; then
    echo "ERROR: nats-server failed to become ready on ${NATS_PROBE}:${NATS_PORT}" >&2
    cat "$NATS_LOG" >&2 || true
    exit 1
  fi
  if [ "$VERBOSE" -eq 1 ] && [ "$QUIET_NATS" -eq 0 ]; then
    local nats_lines
    nats_lines="$(wc -l <"$NATS_LOG" | tr -d ' ')"
    [ "$nats_lines" -eq 0 ] || sed -n "1,${nats_lines}p" "$NATS_LOG"
    tail -n "+$((nats_lines + 1))" -f "$NATS_LOG" &
    TAIL_PID=$!
  fi

  local bridge_args=(-addr "$BRIDGE_ADDR" -nats "nats://${NATS_PROBE}:${NATS_PORT}")
  bridge_args+=("${AUTH_ARGS[@]}")
  [ -z "$WEB_DIR" ] || [ "$WITH_WEB" -eq 1 ] || bridge_args+=(-web-dir "$WEB_DIR")
  if [ "$WITH_WEB" -eq 1 ] && [ "$WEB_PORT" -ne 5173 ] && ! has_extra_flag "-cors-origins"; then
    bridge_args+=(-cors-origins "http://127.0.0.1:${WEB_PORT},http://localhost:${WEB_PORT}")
  fi
  has_extra_flag "-hub-ledger" || bridge_args+=(-hub-ledger "$STORE_DIR/hub-ledger.log")
  [ "${#BRIDGE_EXTRA_ARGS[@]}" -eq 0 ] || bridge_args+=("${BRIDGE_EXTRA_ARGS[@]}")

  echo "==> Starting bus-bridge (${BRIDGE_ADDR})..."
  "$BRIDGE_BIN" "${bridge_args[@]}" &
  BRIDGE_PID=$!
  record_bridge_pid

  ready=0
  for _ in $(seq 1 50); do
    kill -0 "$BRIDGE_PID" 2>/dev/null || break
    if health_ok "$BRIDGE_URL"; then ready=1; break; fi
    sleep 0.1
  done
  if [ "$ready" -ne 1 ]; then
    echo "ERROR: bus-bridge failed to pass /healthz at ${BRIDGE_URL}" >&2
    exit 1
  fi

  if [ "$WITH_WEB" -eq 1 ]; then
    echo "==> Starting Visual Board (cd web && npm run dev on :${WEB_PORT} -> ${BRIDGE_URL})..."
    (cd "$ROOT/web" && VITE_WEB_PORT="$WEB_PORT" VITE_BRIDGE_URL="$BRIDGE_URL" exec npm run dev) &
    WEB_PID=$!
  fi

  local auth_desc="--no-auth"
  [ -z "$AUTH_FILE" ] || auth_desc="auth-file ($AUTH_FILE)"
  local bridge_ver
  bridge_ver="$("$BRIDGE_BIN" -version 2>/dev/null || echo "bus-bridge")"

  echo
  echo "Nervebus stack ready (Ctrl+C to stop):"
  echo "  Build:  ${bridge_ver}"
  [ -z "$CONFIG_PATH" ] || echo "  Config: ${CONFIG_PATH}"
  echo "  NATS:   nats://${NATS_PROBE}:${NATS_PORT}  (store: ${STORE_DIR} [${STORE_MODE}])"
  echo "  Bridge: ${BRIDGE_URL}  (mode: ${auth_desc})"
  print_no_auth_warning
  if [ "$BRIDGE_URL" != "http://127.0.0.1:8081" ]; then
    echo "  Agent:  export MSGBUS_URL=\"${BRIDGE_URL}\""
  fi
  if [ "$WITH_WEB" -eq 1 ]; then
    echo "  Board:  http://127.0.0.1:${WEB_PORT}  (Vite dev)"
  elif [ -n "$WEB_DIR" ]; then
    echo "  Board:  ${BRIDGE_URL}  (static: ${WEB_DIR})"
  else
    echo "  Board:  disabled (pass --web for Vite, or --web-dir / 'make build-web')"
  fi
  echo

  local pids=("$NATS_PID" "$BRIDGE_PID")
  [ -z "$WEB_PID" ] || pids+=("$WEB_PID")
  wait_for_service_exit "${pids[@]}"
  local rc=$WAIT_RC
  echo "ERROR: a Nervebus service exited unexpectedly (status=$rc)" >&2
  if ! kill -0 "$NATS_PID" 2>/dev/null; then
    echo "--- nats-server log ---" >&2
    cat "$NATS_LOG" >&2 || true
  fi
  exit "$rc"
}

main "$@"
