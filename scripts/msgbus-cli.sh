#!/usr/bin/env bash
# Shell fallback helper for independent agents (uses curl + python3 to build JSON).
# Prefer the single static binary `bin/nervebus` (see README.md) when available.
# Send-side only: receiving runs over the hub (`nervebus run`/`wait`, the Pi or DSH plugin).
# Configure via environment variables:
#   MSGBUS_URL   (default: http://127.0.0.1:8081 for local dev; use http://127.0.0.1:8080 for Docker Compose)
#   MSGBUS_TOKEN (optional Bearer token for multi-team auth mode)
#   MSGBUS_TEAM  (default: frontend-squad)
#   MSGBUS_WS    (default: web_ui)
#   MSGBUS_AGENT (default: pi_agent_1)

set -euo pipefail

MSGBUS_URL="${MSGBUS_URL:-http://127.0.0.1:8081}"
MSGBUS_TOKEN="${MSGBUS_TOKEN:-}"
MSGBUS_TEAM="${MSGBUS_TEAM:-frontend-squad}"
MSGBUS_WS="${MSGBUS_WS:-web_ui}"
MSGBUS_AGENT="${MSGBUS_AGENT:-pi_agent_1}"

auth_args=()
if [ -n "$MSGBUS_TOKEN" ]; then
  auth_args=(-H "Authorization: Bearer $MSGBUS_TOKEN")
fi

usage() {
  cat <<'EOF'
Usage: msgbus-cli.sh <command> [args...]

Commands:
  health
      Check bus-bridge & JetStream health (/healthz)

  state <idle|working|blocked|done|error> "<summary>" [--trace <trace_id>]
      Report this agent's current state

  send-artifact <to_team> <artifact_type> "<summary>" [--review] [--ref <uri>] [--corr <corr_id>] [--trace <trace_id>]   (delivery=queue)
      Deliver an artifact to another team's work queue (or hold in L2 Review Gate with --review)

  send-msg <to_agent> "<summary>" [--to-ws <ws>] [--corr <corr_id>] [--trace <trace_id>]
      Send a direct request to another agent of your team (team+ws+agent)

  reply-agent <to_agent> <corr_id> "<summary>" [--to-ws <ws>] [--trace <trace_id>]
      Send a direct response to another agent of your team (team+ws+agent)

  reply-team <to_team> <corr_id> "<summary>" [--trace <trace_id>]   (delivery=queue)
      Send a cross-team receipt / response back to another team's work queue

Environment variables:
  MSGBUS_URL, MSGBUS_TOKEN, MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT
EOF
}

post_json() {
  local path="$1"
  local payload="$2"
  curl -fsS -X POST "${MSGBUS_URL}${path}" \
    -H "Content-Type: application/json" \
    "${auth_args[@]}" \
    -d "$payload"
  echo
}

cmd="${1:-help}"
shift || true

case "$cmd" in
  health)
    curl -fsS "${MSGBUS_URL}/healthz"
    echo
    ;;

  state)
    state="${1:?missing state (idle|working|blocked|done|error)}"
    summary="${2:-}"
    shift 2 || shift 1
    trace_id=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --trace) trace_id="$2"; shift 2 ;;
        *) echo "Unknown flag: $1" >&2; exit 2 ;;
      esac
    done
    body=$(python3 -c '
import json, sys
env = {
  "team": sys.argv[1], "ws": sys.argv[2], "from": sys.argv[3],
  "kind": "event", "state": sys.argv[4], "summary": sys.argv[5],
}
if sys.argv[6]: env["trace_id"] = sys.argv[6]
print(json.dumps(env))
' "$MSGBUS_TEAM" "$MSGBUS_WS" "$MSGBUS_AGENT" "$state" "$summary" "$trace_id")
    post_json "/api/events" "$body"
    ;;

  send-artifact)
    to_team="${1:?missing to_team}"
    art_type="${2:?missing artifact_type}"
    summary="${3:?missing summary}"
    shift 3
    review="false"; to_ws=""; ref_uri=""; corr_id=""; trace_id=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --review) review="true"; shift ;;
        --to-ws) to_ws="$2"; shift 2 ;;
        --ref) ref_uri="$2"; shift 2 ;;
        --corr) corr_id="$2"; shift 2 ;;
        --trace) trace_id="$2"; shift 2 ;;
        *) echo "Unknown flag: $1" >&2; exit 2 ;;
      esac
    done
    body=$(python3 -c '
import json, sys
env = {
  "team": sys.argv[1], "to_team": sys.argv[2], "ws": sys.argv[3], "from": sys.argv[4],
  "kind": "artifact", "delivery": "queue", "artifact_type": sys.argv[5], "summary": sys.argv[6],
}
if sys.argv[7] == "true": env["state"] = "pending_review"
if sys.argv[9]: env["refs"] = [{"uri": sys.argv[9], "title": sys.argv[9].rsplit("/", 1)[-1]}]
if sys.argv[10]: env["corr_id"] = sys.argv[10]
if sys.argv[11]: env["trace_id"] = sys.argv[11]
print(json.dumps(env))
' "$MSGBUS_TEAM" "$to_team" "$MSGBUS_WS" "$MSGBUS_AGENT" "$art_type" "$summary" "$review" "$to_ws" "$ref_uri" "$corr_id" "$trace_id")
    post_json "/api/events" "$body"
    ;;

  send-msg)
    to_agent="${1:?missing to_agent}"
    summary="${2:?missing summary}"
    shift 2
    to_ws=""; corr_id=""; trace_id=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --to-ws) to_ws="$2"; shift 2 ;;
        --corr) corr_id="$2"; shift 2 ;;
        --trace) trace_id="$2"; shift 2 ;;
        *) echo "Unknown flag: $1" >&2; exit 2 ;;
      esac
    done
    body=$(python3 -c '
import json, sys
env = {
  "team": sys.argv[1], "ws": sys.argv[2], "from": sys.argv[3],
  "to": sys.argv[4], "kind": "request", "summary": sys.argv[5],
  "delivery": "direct", "to_team": sys.argv[1], "to_ws": sys.argv[6] or sys.argv[2],
}
if sys.argv[7]: env["corr_id"] = sys.argv[7]
if sys.argv[8]: env["trace_id"] = sys.argv[8]
print(json.dumps(env))
' "$MSGBUS_TEAM" "$MSGBUS_WS" "$MSGBUS_AGENT" "$to_agent" "$summary" "$to_ws" "$corr_id" "$trace_id")
    post_json "/api/events" "$body"
    ;;

  reply-agent)
    to_agent="${1:?missing to_agent}"
    corr_id="${2:?missing corr_id}"
    summary="${3:?missing summary}"
    shift 3
    to_ws=""; trace_id=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --to-ws) to_ws="$2"; shift 2 ;;
        --trace) trace_id="$2"; shift 2 ;;
        *) echo "Unknown flag: $1" >&2; exit 2 ;;
      esac
    done
    body=$(python3 -c '
import json, sys
env = {
  "team": sys.argv[1], "ws": sys.argv[2], "from": sys.argv[3],
  "to": sys.argv[4], "corr_id": sys.argv[5], "kind": "response", "summary": sys.argv[6],
  "delivery": "direct", "to_team": sys.argv[1], "to_ws": sys.argv[7] or sys.argv[2],
}
if sys.argv[8]: env["trace_id"] = sys.argv[8]
print(json.dumps(env))
' "$MSGBUS_TEAM" "$MSGBUS_WS" "$MSGBUS_AGENT" "$to_agent" "$corr_id" "$summary" "$to_ws" "$trace_id")
    post_json "/api/events" "$body"
    ;;

  reply-team)
    to_team="${1:?missing to_team}"
    corr_id="${2:?missing corr_id}"
    summary="${3:?missing summary}"
    shift 3
    to_ws=""; trace_id=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --to-ws) to_ws="$2"; shift 2 ;;
        --trace) trace_id="$2"; shift 2 ;;
        *) echo "Unknown flag: $1" >&2; exit 2 ;;
      esac
    done
    body=$(python3 -c '
import json, sys
env = {
  "team": sys.argv[1], "to_team": sys.argv[2], "ws": sys.argv[3], "from": sys.argv[4],
  "corr_id": sys.argv[5], "kind": "response", "delivery": "queue", "summary": sys.argv[6],
}
if sys.argv[8]: env["trace_id"] = sys.argv[8]
print(json.dumps(env))
' "$MSGBUS_TEAM" "$to_team" "$MSGBUS_WS" "$MSGBUS_AGENT" "$corr_id" "$summary" "$to_ws" "$trace_id")
    post_json "/api/events" "$body"
    ;;

  help|-h|--help)
    usage
    ;;

  *)
    echo "Unknown command: $cmd" >&2
    usage >&2
    exit 2
    ;;
esac
