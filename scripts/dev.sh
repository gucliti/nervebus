#!/usr/bin/env bash
# Nervebus Hub launcher (local source dev & binary release bundles):
#   - Supports ~/.config/nervebus/hub.env (or --config <path>) and --port-offset N
#   - Precedence: CLI flags > process env > hub.env > defaults (4222/8081/5173)
#   - Cleans up child processes on Ctrl+C / SIGTERM or unexpected child exit
set -euo pipefail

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

CONFIG_PATH=""
EXPLICIT_CONFIG=0
PORT_OFFSET=""
WITH_WEB=0
FORCE_BUILD=0
CLEAN_DATA=0
VERBOSE=1
QUIET_NATS=0
BRIDGE_EXTRA_ARGS=()

NATS_PID=""
TAIL_PID=""
BRIDGE_PID=""
WEB_PID=""
NATS_LOG=""
CLEANED=0

usage() {
  cat <<'EOF'
Usage: ./scripts/dev.sh [options] [-- <extra bus-bridge flags>]

Start local NATS JetStream + bus-bridge (and optionally the Vite dev Board)
with per-user config support (~/.config/nervebus/hub.env) and clean shutdown.

Options:
  -c, --config <path>       Load KEY=VALUE hub config (default: ~/.config/nervebus/hub.env if present)
      --port-offset <N>     Shift default ports by N (4222+N, 8081+N, 5173+N)
  -w, --web                 Also start the Vite dev Board (source checkout only)
  -a, --auth                Enable token auth with ./auth.example.json
      --auth-file <path>    Enable token auth with a custom auth JSON file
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

validate_config_perm() {
  local cfg="$1" perm uid
  [ -f "$cfg" ] || { echo "ERROR: config file not found: $cfg" >&2; exit 2; }
  if command -v stat >/dev/null 2>&1; then
    uid="$(stat -c '%u' "$cfg")"
    perm="$(stat -c '%a' "$cfg")"
  else
    echo "ERROR: 'stat' not found; cannot verify config permissions for $cfg" >&2
    exit 2
  fi
  [ "$uid" = "$(id -u)" ] || { echo "ERROR: config file must be owned by current user: $cfg" >&2; exit 2; }
  if [ "$(( 8#$perm & 8#022 ))" -ne 0 ]; then
    echo "ERROR: config file must not be group/world-writable (run: chmod go-w $cfg)" >&2
    exit 2
  fi
}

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
  validate_config_perm "$cfg"
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    line="${line%$'\r'}"
    line="$(trim_ws "$line")"
    [ -z "$line" ] && continue
    case "$line" in \#*) continue ;; esac
    case "$line" in
      *=*) ;;
      *) echo "ERROR: $cfg:$lineno: expected KEY=VALUE" >&2; exit 2 ;;
    esac
    key="$(trim_ws "${line%%=*}")"
    val="$(trim_ws "${line#*=}")"
    case "$val" in
      \"*\") val="${val#\"}"; val="${val%\"}" ;;
      \'*\') val="${val#\'}"; val="${val%\'}" ;;
    esac
    case "$val" in
      *'$'*|*'\'*|*'`'*|*';'*|*'|'*|*'&'*|*'>'*|*'<'*|*[[:cntrl:]]*)
        echo "ERROR: $cfg:$lineno: disallowed shell metacharacter or control char in value for $key" >&2
        exit 2
        ;;
    esac
    assign_config_key "$key" "$val" "$cfg" "$lineno"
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

stop_stack() {
  [ "$CLEANED" -eq 0 ] || return 1
  CLEANED=1
  trap - EXIT INT TERM
  stop_pid "$WEB_PID"
  stop_pid "$BRIDGE_PID"
  stop_pid "$TAIL_PID"
  stop_pid "$NATS_PID"
  [ -z "$NATS_LOG" ] || rm -f "$NATS_LOG"
}

cleanup() {
  local rc=$?
  stop_stack || return 0
  exit "$rc"
}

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
  WEB_DIR="${CLI_WEB_DIR:-${ENV_WEB_DIR:-${CFG_WEB_DIR:-}}}"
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

  NATS_LOG="$(mktemp -t nervebus-nats-XXXXXX.log)"
  trap cleanup EXIT
  trap on_signal INT TERM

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
  [ -z "$AUTH_FILE" ] || bridge_args+=(-auth-file "$AUTH_FILE")
  [ -z "$WEB_DIR" ] || [ "$WITH_WEB" -eq 1 ] || bridge_args+=(-web-dir "$WEB_DIR")
  if [ "$WITH_WEB" -eq 1 ] && [ "$WEB_PORT" -ne 5173 ] && ! has_extra_flag "-cors-origins"; then
    bridge_args+=(-cors-origins "http://127.0.0.1:${WEB_PORT},http://localhost:${WEB_PORT}")
  fi
  [ "${#BRIDGE_EXTRA_ARGS[@]}" -eq 0 ] || bridge_args+=("${BRIDGE_EXTRA_ARGS[@]}")

  echo "==> Starting bus-bridge (${BRIDGE_ADDR})..."
  "$BRIDGE_BIN" "${bridge_args[@]}" &
  BRIDGE_PID=$!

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
  case "$BRIDGE_HOST" in
    127.*|localhost|"::1") ;;
    *) [ -n "$AUTH_FILE" ] || echo "  WARN: non-loopback --bridge-addr (${BRIDGE_ADDR}) without --auth/--auth-file!" ;;
  esac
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
  set +e
  wait -n "${pids[@]}"
  local rc=$?
  set -e
  echo "ERROR: a Nervebus service exited unexpectedly (status=$rc)" >&2
  if ! kill -0 "$NATS_PID" 2>/dev/null; then
    echo "--- nats-server log ---" >&2
    cat "$NATS_LOG" >&2 || true
  fi
  exit "$rc"
}

main "$@"
