#!/usr/bin/env bash
# Optional local browser smoke test of the Board (not part of make gate). It starts a throwaway
# NATS + bus-bridge with dummy tokens and drives the built Board in blood-browser over raw CDP
# (scripts/smoke-board.mjs, Node's built-in WebSocket: no npm install, no network at run time).
# It never touches :8081 or ~/.config/nervebus.
set -euo pipefail
# Never inherit a real deployment: drop every variable the bridge, NATS or the browser read.
while IFS= read -r v; do unset "$v"; done < <(compgen -v | grep -E '^(BRIDGE_|NATS_|MSGBUS_)' || true)
unset BLOOD_BROWSER_TOKEN
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BB="${BLOOD_BROWSER:-$(command -v blood-browser || true)}"
[ -z "$BB" ] && [ -x "$HOME/.local/bin/blood-browser" ] && BB="$HOME/.local/bin/blood-browser"
if [ -z "$BB" ]; then
  echo "smoke-board: blood-browser not found. Install the prebuilt binary (see README 'make smoke-board')" >&2
  echo "  e.g. curl -fsSL https://raw.githubusercontent.com/context-dot-dev/blood-browser/main/install.sh | sh" >&2
  exit 2
fi
for f in bin/bus-bridge bin/nats-server web/dist/index.html; do
  [ -e "$ROOT/$f" ] || { echo "smoke-board: $f is missing; run 'make build' first" >&2; exit 2; }
done
# Refuse a stale Board build: it would test old markup and fail on checks for new controls.
WEB_SOURCES=("$ROOT/web/src" "$ROOT/web/index.html" "$ROOT/web/package.json")
for f in "$ROOT"/web/tsconfig*.json "$ROOT"/web/vite.config.*; do
  [ -e "$f" ] && WEB_SOURCES+=("$f")
done
STALE="$(find "${WEB_SOURCES[@]}" -newer "$ROOT/web/dist/index.html" -print -quit 2>/dev/null || true)"
if [ -n "$STALE" ]; then
  echo "smoke-board: web/dist is older than $STALE; run 'make build-web' (or 'make build') first" >&2
  exit 1
fi
command -v node >/dev/null || { echo "smoke-board: node (22+) is required" >&2; exit 2; }

TMP="$(mktemp -d)"
PIDS=()
cleanup() {
  for p in "${PIDS[@]+"${PIDS[@]}"}"; do kill "$p" 2>/dev/null || true; done
  for p in "${PIDS[@]+"${PIDS[@]}"}"; do wait "$p" 2>/dev/null || true; done
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$TMP/ports" "$TMP/js"
cat >"$TMP/auth.json" <<'JSON'
[{"token":"nb_smoke_op","name":"smoke_op","role":"operator","team":"team-a","allowed_workspaces":["*"]},
 {"token":"nb_smoke_agent","name":"smoke_agent","role":"agent","team":"team-a","allowed_workspaces":["ws"]}]
JSON
chmod 600 "$TMP/auth.json"

"$ROOT/bin/nats-server" -a 127.0.0.1 -p -1 -js -sd "$TMP/js" --ports_file_dir "$TMP/ports" >"$TMP/nats.log" 2>&1 &
PIDS+=("$!")
NATS_URL=""
for _ in $(seq 100); do
  f="$(find "$TMP/ports" -name '*.ports' 2>/dev/null | head -n 1)"
  if [ -n "$f" ] && NATS_URL="$(node -e 'process.stdout.write(JSON.parse(require("fs").readFileSync(process.argv[1],"utf8")).nats[0])' "$f" 2>/dev/null)" && [ -n "$NATS_URL" ]; then break; fi
  sleep 0.1
done
[ -n "$NATS_URL" ] || { echo "smoke-board: nats-server did not report its port" >&2; exit 1; }

"$ROOT/bin/bus-bridge" -addr 127.0.0.1:0 -nats "$NATS_URL" -auth-file "$TMP/auth.json" -auth-dir "" -auth-source=file -cors-origins "" \
  -web-dir "$ROOT/web/dist" -hub-ledger "$TMP/hub.log" -auth-reload-interval 200ms -log-format text -log-level info >"$TMP/bridge.log" 2>&1 &
PIDS+=("$!")
BRIDGE=""
for _ in $(seq 150); do
  BRIDGE="$(sed -n 's#.*msg=bridge\.listening .*addr=\([^ ]*\).*#\1#p' "$TMP/bridge.log" | head -n 1)"
  [ -n "$BRIDGE" ] && break
  sleep 0.1
done
[ -n "$BRIDGE" ] || { echo "smoke-board: bus-bridge did not start" >&2; cat "$TMP/bridge.log" >&2; exit 1; }

CDP_PORT=""
for _ in 1 2 3 4 5; do
  port=$((20000 + RANDOM % 30000))
  "$BB" serve --cdp --host 127.0.0.1 --port "$port" >"$TMP/bb.log" 2>&1 &
  pid=$!
  for _ in $(seq 40); do
    if curl -fs "http://127.0.0.1:$port/json/version" >/dev/null 2>&1; then CDP_PORT="$port"; break; fi
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.05
  done
  if [ -n "$CDP_PORT" ]; then PIDS+=("$pid"); break; fi
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
done
[ -n "$CDP_PORT" ] || { echo "smoke-board: blood-browser did not start" >&2; cat "$TMP/bb.log" >&2; exit 1; }

echo "smoke-board: $("$BB" --version) bridge=$BRIDGE cdp=$CDP_PORT"
SMOKE_BASE="http://$BRIDGE" SMOKE_CDP="http://127.0.0.1:$CDP_PORT" SMOKE_AUTH_FILE="$TMP/auth.json" \
  node "$ROOT/scripts/smoke-board.mjs"
