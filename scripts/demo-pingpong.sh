#!/usr/bin/env bash
# Zero-LLM local end-to-end demo: real nats-server + bus-bridge (token auth) + two nervebus runners.
# Each runner holds one hub stream (/hub/join, /hub/agent, /hub/ack) under its agent token.
# Demonstrates:
#   1. A -> B -> A cross-team request + auto-reply (MSGBUS_REPLY_FILE + -report-state)
#   2. One hub stream on Team A carrying both the team queue response and the direct L1 human unblock
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BRIDGE_BIN="$ROOT/bin/bus-bridge"
CLI_BIN="$ROOT/bin/nervebus"
NATS_BIN="${NATS_SERVER_BIN:-$( [ -x "$ROOT/bin/nats-server" ] && echo "$ROOT/bin/nats-server" || command -v nats-server || true )}"

if [ -z "$NATS_BIN" ] || [ ! -x "$NATS_BIN" ]; then
  echo "ERROR: nats-server not found (set NATS_SERVER_BIN or place in ./bin/nats-server)" >&2
  exit 1
fi
if [ ! -x "$BRIDGE_BIN" ] || [ ! -x "$CLI_BIN" ]; then
  echo "Building Go binaries via make build-go..."
  make -C "$ROOT" build-go
fi

TMP="$(mktemp -d -t nervebus-demo-XXXXXX)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

pick_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

NATS_PORT="$(pick_port)"
BRIDGE_PORT="$(pick_port)"
BRIDGE_URL="http://127.0.0.1:${BRIDGE_PORT}"

"$NATS_BIN" -a 127.0.0.1 -p "$NATS_PORT" -js -sd "$TMP/jetstream" >"$TMP/nats.log" 2>&1 &
PIDS+=($!)

"$BRIDGE_BIN" -addr "127.0.0.1:${BRIDGE_PORT}" -nats "nats://127.0.0.1:${NATS_PORT}" \
  -auth-file "$ROOT/auth.example.json" -hub-ledger "$TMP/hub.ledger" >"$TMP/bridge.log" 2>&1 &
PIDS+=($!)

for _ in $(seq 1 40); do
  if "$CLI_BIN" health -url "$BRIDGE_URL" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
"$CLI_BIN" health -url "$BRIDGE_URL" >/dev/null

# Team B wrapper: logs incoming request and auto-replies via MSGBUS_REPLY_FILE.
cat >"$TMP/team-b.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
cat >/dev/null
echo "[Team B woke] kind=$MSGBUS_KIND from=$MSGBUS_FROM_TEAM/$MSGBUS_FROM corr=$MSGBUS_CORR_ID summary=$MSGBUS_SUMMARY"
printf 'pong from platform-team (re: %s)\n' "$MSGBUS_SUMMARY" >"$MSGBUS_REPLY_FILE"
EOF
chmod +x "$TMP/team-b.sh"

# Team A wrapper: receives both cross-team responses AND L1 P2P human replies.
A_LOG="$TMP/team-a-seen.log"
cat >"$TMP/team-a.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
cat >/dev/null
echo "[Team A woke] kind=\$MSGBUS_KIND from=\$MSGBUS_FROM_TEAM/\$MSGBUS_FROM corr=\$MSGBUS_CORR_ID summary=\$MSGBUS_SUMMARY" | tee -a "$A_LOG"
EOF
chmod +x "$TMP/team-a.sh"

# The hub binds each runner to its token identity (see auth.example.json). The identity
# flags below repeat it so ambient MSGBUS_TEAM/WS/AGENT variables cannot conflict with it.
echo "==> Starting Team B runner (platform-team/core_api/pi_api, -report-state, auto-reply)"
"$CLI_BIN" run -url "$BRIDGE_URL" -token tok-platform-agent \
  -team platform-team -ws core_api -agent pi_api \
  -report-state -dedup-file "$TMP/dedup-b.jsonl" \
  -http-timeout 10s -- "$TMP/team-b.sh" >"$TMP/runner-b.log" 2>&1 &
PIDS+=($!)

echo "==> Starting Team A runner (frontend-squad/web_ui/pi_fe, -wake-kinds all)"
"$CLI_BIN" run -url "$BRIDGE_URL" -token tok-frontend-agent \
  -team frontend-squad -ws web_ui -agent pi_fe \
  -wake-kinds all -dedup-file "$TMP/dedup-a.jsonl" \
  -http-timeout 10s -- "$TMP/team-a.sh" >"$TMP/runner-a.log" 2>&1 &
PIDS+=($!)

# Both runners must be hub-joined (visible in presence) before the first message is sent.
for _ in $(seq 1 50); do
  presence="$(curl -fsS -H "Authorization: Bearer tok-board-operator" "$BRIDGE_URL/api/presence" 2>/dev/null || true)"
  if grep -q '"agent":"pi_api"' <<<"$presence" && grep -q '"agent":"pi_fe"' <<<"$presence"; then break; fi
  sleep 0.1
done

echo "==> Step 1: Team A sends cross-team request to platform-team"
"$CLI_BIN" send -url "$BRIDGE_URL" -token tok-frontend-agent \
  -team frontend-squad -ws web_ui -agent pi_fe -delivery queue -to-team platform-team \
  -trace trc_demo_1 -corr corr_demo_1 "ping from demo"

echo "==> Step 2: Operator sends L1 direct unblock reply to frontend-squad/web_ui/pi_fe"
"$CLI_BIN" reply -url "$BRIDGE_URL" -token tok-board-operator \
  -team frontend-squad -ws web_ui -agent human_ops -delivery direct -to-team frontend-squad -to pi_fe -to-ws web_ui \
  -trace trc_demo_1 -corr corr_l1_1 "L1 approved: proceed with v2"

echo "==> Waiting for Team A to receive both Team B auto-reply and L1 reply..."
for _ in $(seq 1 50); do
  if [ -f "$A_LOG" ] && [ "$(wc -l <"$A_LOG")" -ge 2 ]; then
    break
  fi
  sleep 0.2
done

echo
echo "=== Team A Received Events ==="
cat "$A_LOG" 2>/dev/null || echo "(none)"

if [ ! -f "$A_LOG" ] || ! grep -q "pong from platform-team" "$A_LOG" || ! grep -q "L1 approved" "$A_LOG"; then
  echo "ERROR: demo did not observe both expected replies" >&2
  cat "$TMP/runner-a.log" "$TMP/runner-b.log" >&2
  exit 1
fi
echo
echo "SUCCESS: A -> B -> A auto-reply and the L1 direct wakeup both succeeded over the hub."
