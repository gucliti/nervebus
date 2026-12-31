#!/usr/bin/env bash
# Assemble binary distribution artifacts under dist/:
#   - dist/nervebus-<version>-<os>-<arch>.tar.gz  (Hub bundle: binaries + web UI + launcher + docs)
#   - dist/nervebus-cli-<version>-<os>-<arch>     (Standalone Agent CLI binary)
#   - dist/SHA256SUMS
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST_DIR="${DIST_DIR:-$ROOT/dist}"
TARGETOS="${TARGETOS:-linux}"
TARGETARCH="${TARGETARCH:-amd64}"
BASE_VERSION="$(tr -d '[:space:]' <"$ROOT/VERSION" 2>/dev/null || echo 0.2.5)"
EXACT_TAG="$(git -C "$ROOT" describe --tags --exact-match 2>/dev/null || true)"
GIT_SHA="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo dev)"
VERSION="${VERSION:-${EXACT_TAG:-v${BASE_VERSION}-dev+${GIT_SHA}}}"
GO_LDFLAGS="-s -w -X main.version=${VERSION}"

HOST_OS="$(go env GOHOSTOS)"
HOST_ARCH="$(go env GOHOSTARCH)"

resolve_nats_bin() {
  if [ -n "${NATS_SERVER_BIN:-}" ]; then
    echo "$NATS_SERVER_BIN"
    return
  fi
  if [ "$TARGETOS" = "$HOST_OS" ] && [ "$TARGETARCH" = "$HOST_ARCH" ] && [ -x "$ROOT/bin/nats-server" ]; then
    echo "$ROOT/bin/nats-server"
    return
  fi
  echo ""
}

verify_arch() {
  local bin_path="$1" label="$2"
  local want_mach elf_mach
  case "${TARGETOS}/${TARGETARCH}" in
    linux/amd64) want_mach="3e00" ;;
    linux/arm64) want_mach="b700" ;;
    *)
      echo "ERROR: unsupported target ${TARGETOS}/${TARGETARCH} (supported: linux/amd64, linux/arm64)" >&2
      exit 1
      ;;
  esac
  if command -v od >/dev/null 2>&1; then
    elf_mach="$(od -An -tx1 -j18 -N2 "$bin_path" | tr -d ' \n')"
    if [ "$elf_mach" != "$want_mach" ]; then
      echo "ERROR: $label ($bin_path) ELF machine=0x${elf_mach} does not match ${TARGETOS}/${TARGETARCH} (want 0x${want_mach})" >&2
      exit 1
    fi
    return 0
  fi
  if command -v file >/dev/null 2>&1; then
    local desc
    desc="$(file -b "$bin_path" || true)"
    case "${TARGETOS}/${TARGETARCH}" in
      linux/amd64) [[ "$desc" == *"ELF"* && "$desc" == *"x86-64"* ]] && return 0 ;;
      linux/arm64) [[ "$desc" == *"ELF"* && "$desc" == *"aarch64"* ]] && return 0 ;;
    esac
    echo "ERROR: $label ($bin_path) does not match ${TARGETOS}/${TARGETARCH}: $desc" >&2
    exit 1
  fi
  echo "ERROR: cannot verify architecture of $label ($bin_path): neither 'od' nor 'file' found" >&2
  exit 1
}

NATS_BIN="$(resolve_nats_bin)"
if [ -z "$NATS_BIN" ] || [ ! -x "$NATS_BIN" ]; then
  echo "ERROR: no nats-server binary for ${TARGETOS}/${TARGETARCH}." >&2
  echo "       Set NATS_SERVER_BIN=/path/to/nats-server-${TARGETOS}-${TARGETARCH} (or place host binary at ./bin/nats-server)." >&2
  exit 1
fi
verify_arch "$NATS_BIN" "nats-server"

if [ ! -f "$ROOT/web/dist/index.html" ]; then
  echo "==> Building web/dist..."
  (cd "$ROOT/web" && npm run build)
fi

BUNDLE_NAME="nervebus-${VERSION}-${TARGETOS}-${TARGETARCH}"
TARBALL="${BUNDLE_NAME}.tar.gz"
STAGE="$DIST_DIR/$BUNDLE_NAME"
rm -rf "$STAGE"
mkdir -p "$STAGE/bin" "$STAGE/web" "$STAGE/scripts" "$STAGE/docs" "$STAGE/skills/nervebus" "$STAGE/integrations/pi" "$STAGE/integrations/dsh/locale" "$STAGE/examples/reference-shim" "$STAGE/examples/observer-tools" "$DIST_DIR"

echo "==> Building static Go binaries (${TARGETOS}/${TARGETARCH}, version=${VERSION})..."
CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="$GO_LDFLAGS" -o "$STAGE/bin/bus-bridge" "$ROOT/cmd/bridge"
CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="$GO_LDFLAGS" -o "$STAGE/bin/nervebus" "$ROOT/cmd/nervebus"
CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="$GO_LDFLAGS" -o "$STAGE/bin/sim" "$ROOT/cmd/sim"

cp "$NATS_BIN" "$STAGE/bin/nats-server"
chmod 0755 "$STAGE/bin/nats-server"
cp -R "$ROOT/web/dist/." "$STAGE/web/"
cp "$ROOT/scripts/dev.sh" "$STAGE/scripts/dev.sh"
chmod 0755 "$STAGE/scripts/dev.sh"
cp "$ROOT/auth.example.json" "$STAGE/auth.example.json"
cp "$ROOT/hub.env.example" "$STAGE/hub.env.example"
cp "$ROOT/docs/PROTOCOL.md" "$STAGE/docs/PROTOCOL.md"
cp -R "$ROOT/skills/nervebus/." "$STAGE/skills/nervebus/"
cp "$ROOT/integrations/pi/nervebus.ts" "$STAGE/integrations/pi/nervebus.ts"
cp "$ROOT/integrations/dsh/package.json" \
   "$ROOT/integrations/dsh/index.js" \
   "$ROOT/integrations/dsh/cordis.patch.yml" \
   "$ROOT/integrations/dsh/icon.svg" \
   "$ROOT/integrations/dsh/README.md" \
   "$STAGE/integrations/dsh/"
cp "$ROOT/integrations/dsh/locale/"*.json "$STAGE/integrations/dsh/locale/"
cp "$ROOT/examples/reference-shim/nervebus_shim.py" "$ROOT/examples/reference-shim/README.md" "$STAGE/examples/reference-shim/"
cp "$ROOT/examples/observer-tools/nervebus_notify.py" "$ROOT/examples/observer-tools/nervebus_digest.py" \
   "$ROOT/examples/observer-tools/README.md" "$STAGE/examples/observer-tools/"
chmod 0755 "$STAGE/examples/observer-tools/nervebus_notify.py" "$STAGE/examples/observer-tools/nervebus_digest.py"

cat >"$STAGE/nervebus-up.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$ROOT/scripts/dev.sh" "$@"
EOF
chmod 0755 "$STAGE/nervebus-up.sh"

NATS_VER="$("$NATS_BIN" --version 2>/dev/null | head -n 1 || echo "unknown")"
cat >"$STAGE/VERSION" <<EOF
version=${VERSION}
commit=${GIT_SHA}
target=${TARGETOS}/${TARGETARCH}
nats_server=${NATS_VER}
EOF

cat >"$STAGE/README.txt" <<EOF
Nervebus Binary Bundle (${VERSION}, ${TARGETOS}/${TARGETARCH})
============================================================

All binaries (bus-bridge, nervebus, sim, nats-server) are static Linux ELFs
with zero glibc/Go/Node/Docker dependencies (tested for RHEL 8+ / Ubuntu).

- Letting an AI agent install this server? Hand it ./AGENT_INSTALL.md.
- External HTTP wire contract (agents/CI): ./docs/PROTOCOL.md
- Bundled agent skill (offline):           ./skills/nervebus/ (SKILL.md + references/)
- Bundled Pi extension:                    ./integrations/pi/nervebus.ts
- Bundled DeepSeek Harness (DSH) plugin:   ./integrations/dsh/
- Python reference shim (not an SDK):      ./examples/reference-shim/ (stdlib only, Python 3.8+)
- Read-only observer alerts and digest:   ./examples/observer-tools/ (stdlib only, Python 3.8+)

1. Quick Start (Demo / Local Loopback)
   ./nervebus-up.sh
   Open http://127.0.0.1:8081 (demo operator token in ./auth.example.json).
   Bundle data defaults to: \${XDG_DATA_HOME:-\$HOME/.local/share}/nervebus/jetstream

2. Recommended Setup (Private KV Auth + Structured JSON Logs)
   # Shared host: the MSGBUS_AUTH KV stores tokens in plaintext inside the JetStream data dir, so keep it private.
   umask 077
   DATA="\${XDG_DATA_HOME:-\$HOME/.local/share}/nervebus/jetstream"
   mkdir -p ~/.config/nervebus/agents "\$DATA" ~/.local/state/nervebus
   chmod 700 ~/.config/nervebus ~/.config/nervebus/agents "\$DATA" "\$(dirname "\$DATA")" ~/.local/state/nervebus
   ./bin/nervebus auth add -file ~/.config/nervebus/auth.json -role admin    -name ops_admin -out ~/.config/nervebus/agents/admin.env
   ./bin/nervebus auth add -file ~/.config/nervebus/auth.json -role operator -name human_ops -ws "*" -out ~/.config/nervebus/agents/operator.env
   chmod 600 ~/.config/nervebus/auth.json ~/.config/nervebus/agents/*.env
   ./nervebus-up.sh --auth-file ~/.config/nervebus/auth.json -- -auth-source=kv -log-format=json

   Useful flags:
     ./nervebus-up.sh --port-offset 1                    # shift ports to 4223/8082 on shared hosts
     ./nervebus-up.sh --config ~/.config/nervebus/hub.env # auto-loads this path if present (copy from hub.env.example)
     ./nervebus-up.sh reload                             # send SIGHUP to reload/resync auth
     ./nervebus-up.sh --clean                            # wipe JetStream/KV store and reseed from scratch
     ./nervebus-up.sh --help                             # all flags

   Visual Board (http://127.0.0.1:8081):
     - Paste operator token -> Visual Board + L2 Review Gate + Delivery receipts
     - Paste admin token    -> Admin Console (manage entries & 5m one-time enroll codes)

3. Standalone Agent CLI & Host Plugins
   # On a Hub host (follows the 'current' symlink on upgrades):
   mkdir -p ~/.local/bin ~/.agents/skills
   ln -sfn ~/.local/opt/nervebus/current/bin/nervebus ~/.local/bin/nervebus
   rm -rf ~/.agents/skills/nervebus && ln -sfn ~/.local/opt/nervebus/current/skills/nervebus ~/.agents/skills/nervebus
   # (On a CLI-only machine without the Hub bundle, copy nervebus-cli-* and skills/nervebus/ instead.)
   MSGBUS_URL=http://<hub-host>:8081 nervebus health
   # Pi TUI (load directly with agent credentials sourced; zero external deps):
   (set -a; source ~/.config/nervebus/agents/<name>.env; set +a; pi -e ~/.local/opt/nervebus/current/integrations/pi/nervebus.ts)
   # DeepSeek Harness (DSH 0.4.0-rc.1, Host-only local bundle):
   # Plugins > Add plugin, or: plugin_manager install_bundle ~/.local/opt/nervebus/current/integrations/dsh

4. Upgrades & Rollback (Keep State & Auth Outside Versioned Folders)
   Maintain symlink: current -> ${BUNDLE_NAME}
   Upgrade: unpack new release -> stop Hub cleanly (SIGTERM) -> back up JetStream ->
            repoint current -> restart ./nervebus-up.sh -> verify /healthz bridge_version.
   Rollback: stop Hub -> repoint current -> restart.
EOF

cat >"$STAGE/AGENT_INSTALL.md" <<EOF
# Nervebus Server Install Guide (for AI Agents)

Bundle: \`${BUNDLE_NAME}\` (${TARGETOS}/${TARGETARCH})
All bundled binaries (\`bin/bus-bridge\`, \`bin/nervebus\`, \`bin/sim\`, \`bin/nats-server\`) are static ELFs with no glibc, Go, Node.js, or Docker dependencies. They run directly on RHEL 8+ (glibc 2.28), Rocky/Alma 8+, Debian, and Ubuntu.

## Rules (Follow Strictly)
- **Never print, echo, or log real tokens or enrollment codes** (always use \`-out\` / \`-out-code\` / \`-token-file\` with mode \`0600\`).
- **Never use \`auth.example.json\` or \`--no-auth\`** for a real server.
- **Keep NATS private** (\`127.0.0.1\`); never bind \`nats-server\` to \`0.0.0.0\`.
- **Shared hosts: keep tokens private on disk.** The \`MSGBUS_AUTH\` KV stores tokens in plaintext inside the JetStream data directory. Run every install step under \`umask 077\`, keep the data dir, its parent \`nervebus\` dir, the state dir and the config dir at \`0700\`, and keep \`hub.log\`, \`auth.json\`, \`hub.env\` and \`agents/*.env\` at \`0600\`.
- **Keep mutable state and auth outside the versioned bundle directory** so upgrades only repoint the \`current\` symlink.

## Step 0 — Detect Environment & Choose Path
Run read-only probes first:
\`\`\`bash
id -u; uname -m; cat /etc/os-release | head -n 4
command -v systemctl tmux curl || true
ss -tln 2>/dev/null | grep -E ':(4222|8081)\b' || true
\`\`\`
Choose the layout that matches your privilege level:
- **Path A (Non-root / shared dev server, e.g., RHEL 8 without \`sudo\`)**:
  - Install root: \`\$HOME/.local/opt/nervebus\` (symlink \`current\`)
  - CLI: \`\$HOME/.local/bin/nervebus\` · Skill: \`\$HOME/.agents/skills/nervebus\` (symlink to \`current/skills/nervebus\`)
  - Config: \`\$HOME/.config/nervebus\` (\`0700\`) · Data: \`\$HOME/.local/share/nervebus/jetstream\` (\`0700\`, parent \`nervebus\` dir \`0700\`; holds plaintext tokens in the KV)
  - Logs: \`\$HOME/.local/state/nervebus/hub.log\` (state dir \`0700\`, log \`0600\`)
  - If \`4222\` or \`8081\` is taken, pick an offset \`N\` (e.g., \`--port-offset 1\` -> \`4223\`/\`8082\`) and save ports in \`hub.env\`.
- **Path B (Root Linux server / dedicated team host)**:
  - Create system user \`nervebus\` (\`useradd -r -s /sbin/nologin nervebus\`)
  - Install root: \`/opt/nervebus\` (symlink \`current\`) · CLI: \`/usr/local/bin/nervebus\`
  - Config: \`/etc/nervebus\` (\`0700\`, \`auth.json\` and \`hub.env\` \`0600\`, owned by \`nervebus\`)
  - Data: \`/var/lib/nervebus/jetstream\` (\`0700\`, parent \`/var/lib/nervebus\` \`0700\`, owned by \`nervebus\`; holds plaintext tokens in the KV)

## Step 1 — Verify Checksum, Unpack & Install CLI + Skill
If \`SHA256SUMS\` was downloaded beside the tarball:
\`\`\`bash
sha256sum -c SHA256SUMS --ignore-missing
\`\`\`
Unpack into the chosen install root (export \`OPT_DIR\` so Steps 1–5 reuse it):
\`\`\`bash
export OPT_DIR="\${OPT_DIR:-\$HOME/.local/opt/nervebus}"  # Path B: /opt/nervebus
mkdir -p "\$OPT_DIR"
tar -xzf "${TARBALL}" -C "\$OPT_DIR"
ln -sfn "\$OPT_DIR/${BUNDLE_NAME}" "\$OPT_DIR/current"
\`\`\`
Install CLI and offline skill via symlinks into \`current\` so upgrades automatically update \`SKILL.md\` and any future \`references/\` files (Path A shown; for Path B symlink \`/usr/local/bin/nervebus\`, and symlink \`skills/nervebus\` into the target user's \`~/.agents/skills/nervebus\`):
\`\`\`bash
mkdir -p "\$HOME/.local/bin" "\$HOME/.agents/skills"
ln -sfn "\$OPT_DIR/current/bin/nervebus" "\$HOME/.local/bin/nervebus"
# Remove any older copied directory first so ln creates the symlink itself, not a nested link inside it.
rm -rf "\$HOME/.agents/skills/nervebus"
ln -sfn "\$OPT_DIR/current/skills/nervebus" "\$HOME/.agents/skills/nervebus"
\`\`\`

## Step 2 — Bootstrap Private KV Auth & Config
Set a private umask, create private directories and seed \`auth.json\` with one \`admin\` (control plane) and one \`operator\` (Visual Board + L2 Review Gate + \`/metrics\`):
\`\`\`bash
CFG="\${CFG:-\$HOME/.config/nervebus}"           # Path B: /etc/nervebus
DATA="\${DATA:-\$HOME/.local/share/nervebus/jetstream}"  # Path B: /var/lib/nervebus/jetstream
BRIDGE_PORT="\${BRIDGE_PORT:-8081}"
NATS_PORT="\${NATS_PORT:-4222}"
BRIDGE_URL="http://127.0.0.1:\${BRIDGE_PORT}"

umask 077   # keep this shell's umask for Steps 2-4 so every new file/dir is private
mkdir -p "\$CFG/agents" "\$DATA"
# Tokens live in plaintext in the MSGBUS_AUTH KV under \$DATA, so lock down \$DATA and its parent nervebus dir too.
chmod 700 "\$CFG" "\$CFG/agents" "\$DATA" "\$(dirname "\$DATA")"
"\$OPT_DIR/current/bin/nervebus" auth add -file "\$CFG/auth.json" -role admin    -name ops_admin -url "\$BRIDGE_URL" -out "\$CFG/agents/admin.env"
"\$OPT_DIR/current/bin/nervebus" auth add -file "\$CFG/auth.json" -role operator -name human_ops -ws "*" -url "\$BRIDGE_URL" -out "\$CFG/agents/operator.env"
chmod 600 "\$CFG/auth.json" "\$CFG/agents/"*.env
\`\`\`
Write \`\$CFG/hub.env\` (no tokens inside; chmod \`0600\`):
\`\`\`bash
cat >"\$CFG/hub.env" <<ENVEOF
NATS_ADDR=127.0.0.1:\${NATS_PORT}
BRIDGE_ADDR=127.0.0.1:\${BRIDGE_PORT}
NATS_STORE_DIR=\${DATA}
BRIDGE_AUTH_FILE=\${CFG}/auth.json
ENVEOF
chmod 600 "\$CFG/hub.env"
\`\`\`
> First start with \`-auth-source=kv\` seeds the empty NATS KV bucket \`MSGBUS_AUTH\` from \`auth.json\` once; afterwards manage principals online via \`nervebus admin\` or the Board Admin Console.

## Step 3 — Start & Keep Running

### Path A — Non-Root Server (Choose A1 or A2)
**A1 — Zero-systemd (works on every RHEL 8 dev box via \`nohup\` or \`tmux\`):**
\`\`\`bash
umask 077
DATA="\${DATA:-\$HOME/.local/share/nervebus/jetstream}"
mkdir -p "\$HOME/.local/state/nervebus" "\$DATA"
chmod 700 "\$HOME/.local/state/nervebus" "\$DATA" "\$(dirname "\$DATA")"
: >"\$HOME/.local/state/nervebus/hub.log" && chmod 600 "\$HOME/.local/state/nervebus/hub.log"
nohup "\$OPT_DIR/current/nervebus-up.sh" --config "\$CFG/hub.env" -- -auth-source=kv -log-format=json \
  >"\$HOME/.local/state/nervebus/hub.log" 2>&1 </dev/null &
HUB_LAUNCHER_PID=\$!
echo "\$HUB_LAUNCHER_PID" >"\$HOME/.local/state/nervebus/hub-launcher.pid"
chmod 600 "\$HOME/.local/state/nervebus/hub-launcher.pid"
\`\`\`
(Stop cleanly later with \`kill -TERM \$(cat "\$HOME/.local/state/nervebus/hub-launcher.pid")\` so \`nervebus-up.sh\` shuts down \`bus-bridge\` first and then \`nats-server\` with exit \`0\`; do not kill only \`bus-bridge.pid\` or the launcher reports an unexpected exit. Reload auth with \`"\$OPT_DIR/current/nervebus-up.sh" --config "\$CFG/hub.env" reload\`.)

**A2 — Optional \`systemd --user\` (only if \`systemctl --user status\` works and lingering is enabled):**
\`\`\`ini
# ~/.config/systemd/user/nervebus.service
[Unit]
Description=Nervebus Hub (NATS + bus-bridge)
After=network-online.target

[Service]
Type=simple
UMask=0077
ExecStart=%h/.local/opt/nervebus/current/nervebus-up.sh --config %h/.config/nervebus/hub.env -- -auth-source=kv -log-format=json
ExecReload=%h/.local/opt/nervebus/current/nervebus-up.sh --config %h/.config/nervebus/hub.env reload
KillMode=mixed
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
\`\`\`
\`\`\`bash
umask 077
DATA="\${DATA:-\$HOME/.local/share/nervebus/jetstream}"
mkdir -p "\$HOME/.local/state/nervebus" "\$DATA"
chmod 700 "\$HOME/.local/state/nervebus" "\$DATA" "\$(dirname "\$DATA")"
systemctl --user daemon-reload && systemctl --user enable --now nervebus
\`\`\`

### Path B — Root Linux Server (\`systemd\` + Optional TLS Proxy)
\`\`\`ini
# /etc/systemd/system/nervebus.service
[Unit]
Description=Nervebus Hub (NATS + bus-bridge)
After=network-online.target

[Service]
Type=simple
User=nervebus
Group=nervebus
UMask=0077
ExecStart=/opt/nervebus/current/nervebus-up.sh --config /etc/nervebus/hub.env -- -auth-source=kv -log-format=json
ExecReload=/opt/nervebus/current/nervebus-up.sh --config /etc/nervebus/hub.env reload
KillMode=mixed
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
\`\`\`
\`\`\`bash
# dev.sh checks that hub.env and auth.json are owned by the service user (nervebus), not root.
umask 077
mkdir -p /etc/nervebus/agents /var/lib/nervebus/jetstream
chown -R nervebus:nervebus /etc/nervebus /var/lib/nervebus
chmod 700 /etc/nervebus /etc/nervebus/agents /var/lib/nervebus /var/lib/nervebus/jetstream
chmod 600 /etc/nervebus/auth.json /etc/nervebus/hub.env
chmod 600 /etc/nervebus/agents/*.env
systemctl daemon-reload && systemctl enable --now nervebus
\`\`\`
- **Remote HTTPS access**: \`bus-bridge\` speaks plain HTTP. Keep \`BRIDGE_ADDR=127.0.0.1:8081\` and put Nginx or Caddy with TLS in front. Disable proxy buffering and set long read timeouts (3600s) for both \`/api/stream\` and \`/hub/agent\`; block \`/metrics\` externally. On RHEL 8 with SELinux enforcing, allow Nginx upstream connect if needed (\`setsebool -P httpd_can_network_connect 1\`).

## Step 4 — Onboard an Agent (Remote-Ready KV Enrollment)
Codes are single-use and valid for \`5m\` by default (pass \`-ttl 30m\`, max \`24h\`, if needed). \`admin.env\` carries \`MSGBUS_URL\`, so \`admin\` uses the configured port automatically:
\`\`\`bash
(
  set -euo pipefail
  umask 077
  ENROLL_DIR="\$(mktemp -d "\$CFG/agents/.enroll.XXXXXX")"   # 0700 parent; do not override TMPDIR
  trap 'rm -rf "\$ENROLL_DIR"' EXIT
  (set -a; source "\$CFG/agents/admin.env"; set +a
    "\$OPT_DIR/current/bin/nervebus" admin enroll create \\
      -role agent -name worker1 -team dev-team -ws dev-ws -out-code "\$ENROLL_DIR/worker1.code")
  "\$OPT_DIR/current/bin/nervebus" enroll -url "\$BRIDGE_URL" -code-file "\$ENROLL_DIR/worker1.code" -out "\$CFG/agents/worker1.env"
  chmod 600 "\$CFG/agents/worker1.env"
)
\`\`\`

### Optional Host Plugins (Pi & DeepSeek Harness)
Both plugins are bundled inside this tarball (zero build step, zero npm install):
- **Pi agent** (\`\$OPT_DIR/current/integrations/pi/nervebus.ts\`): load with the agent's env sourced (do not echo \`MSGBUS_TOKEN\`):
  \`\`\`bash
  (set -a; source "\$CFG/agents/worker1.env"; set +a; pi -e "\$OPT_DIR/current/integrations/pi/nervebus.ts")
  \`\`\`
  Or run \`/nervebus join <team> [agent] [ws] --url <url>\` inside Pi.
- **DeepSeek Harness / DSH** (\`\$OPT_DIR/current/integrations/dsh\`, targets DSH \`0.4.0-rc.1\`): install as a Host-only local bundle via **Plugins > Add plugin** or \`plugin_manager install_bundle "\$OPT_DIR/current/integrations/dsh"\` (absolute path; restart/reload DSH after upgrading \`current\`). Pass \`MSGBUS_URL\` + \`MSGBUS_TOKEN\` (and optional \`MSGBUS_TEAM\`/\`MSGBUS_WS\`/\`MSGBUS_AGENT\` for single-session auto-join), or use \`/nervebus join\`.
- **Custom external agents / CI bots** (Python, Go, Rust, Node, \`curl\`): hand the normative external HTTP wire contract at \`\$OPT_DIR/current/docs/PROTOCOL.md\` (\`./docs/PROTOCOL.md\` inside this bundle) to the integrating team or agent.
- Note: both plugins require a token-auth bridge (\`hub_v2\`). Never share one agent token/identity across two live sessions simultaneously (a second \`GET /hub/agent\` replaces the first).

## Step 5 — Mandatory Verification (Confirm All Pass)
\`\`\`bash
# 1. Bridge health (expect ok=true, nats=connected, auth_source=kv)
"\$OPT_DIR/current/bin/nervebus" health -url "\$BRIDGE_URL"

# 2. Admin identity & KV entry list (expect ops_admin, human_ops, worker1)
(set -a; source "\$CFG/agents/admin.env"; set +a
  "\$OPT_DIR/current/bin/nervebus" whoami
  "\$OPT_DIR/current/bin/nervebus" admin entries list)

# 3. Operator identity & capabilities (expect hub_v2, delivery_v1)
(set -a; source "\$CFG/agents/operator.env"; set +a
  "\$OPT_DIR/current/bin/nervebus" whoami)

# 4. Static Visual Board responds HTTP 200
curl -fsS -o /dev/null -w "board_http=%{http_code}\n" "\$BRIDGE_URL/"
\`\`\`
Report back to the user:
- Bridge URL and Board URL (remind user: paste the \`operator.env\` token for Board/L2 reviews, or \`admin.env\` token for the Admin Console; **never** paste tokens into chat).
- Paths created (\`current\`, \`hub.env\`, \`auth.json\`, \`agents/*.env\`, log location) and how to stop/restart.
- Confirm \`~/.agents/skills/nervebus\` is symlinked to \`\$OPT_DIR/current/skills/nervebus\` (and note Pi/DSH plugin paths under \`\$OPT_DIR/current/integrations/\` if used).

## Recovery & Upgrades
- **Backup and upgrade state is four pieces, taken together with the Hub stopped (\`SIGTERM\`; a live copy is not consistent)**: the JetStream dir \`\$DATA\` (streams, \`MSGBUS_REVIEWS\` and the plaintext-token \`MSGBUS_AUTH\` KV), \`hub-ledger.log\` and \`hub-ledger.log.ckpt\` (both inside \`\$DATA\` by default) and \`auth.json\` (plus any \`-auth-dir\`). Never mix an old ledger with a different JetStream store. Work under \`umask 077\`: archive \`0600\` in a \`0700\` dir, record a \`SHA256SUMS\` file and verify it before any restore.
- **Upgrade**: unpack new tarball beside old -> stop Hub cleanly -> cold backup of all four pieces -> repoint \`current\` symlink -> restart -> verify \`nervebus health\`. Rollback repoints \`current\`; restore the matched backup only if the old version cannot open the store.
- **Exact fail-fast commands** (backup, upgrade, restore, rollback, report template): \`./skills/nervebus/references/backup-restore.md\`. Prove the cycle on a scratch stack from a repo checkout with \`make drill-backup\`.
- **Lost every admin token**: stop Hub -> delete \`MSGBUS_AUTH/auth.entries\` (if the \`nats\` CLI is installed: \`nats kv del MSGBUS_AUTH auth.entries\`; otherwise wipe \`\$DATA\` if history is disposable) -> put a new admin in \`auth.json\` -> restart once to reseed.
EOF

CLI_NAME="nervebus-cli-${VERSION}-${TARGETOS}-${TARGETARCH}"
CLI_ARTIFACT="$DIST_DIR/$CLI_NAME"
cp "$STAGE/bin/nervebus" "$CLI_ARTIFACT"
chmod 0755 "$CLI_ARTIFACT"

tar -C "$DIST_DIR" -czf "$DIST_DIR/$TARBALL" "$BUNDLE_NAME"
rm -rf "$STAGE"

(
  cd "$DIST_DIR"
  SUMS_TMP="$(mktemp)"
  if [ -f SHA256SUMS ]; then
    awk -v a="$TARBALL" -v b="$CLI_NAME" '$2 != a && $2 != b' SHA256SUMS >"$SUMS_TMP"
  fi
  sha256sum "$TARBALL" "$CLI_NAME" >>"$SUMS_TMP"
  chmod 0644 "$SUMS_TMP"
  mv "$SUMS_TMP" SHA256SUMS
)

echo "==> Release artifacts ready in $DIST_DIR:"
ls -lh "$DIST_DIR/$TARBALL" "$CLI_ARTIFACT" "$DIST_DIR/SHA256SUMS"
