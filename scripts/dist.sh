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
BASE_VERSION="$(tr -d '[:space:]' <"$ROOT/VERSION" 2>/dev/null || echo 0.1.0)"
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
STAGE="$DIST_DIR/$BUNDLE_NAME"
rm -rf "$STAGE"
mkdir -p "$STAGE/bin" "$STAGE/web" "$STAGE/scripts" "$DIST_DIR"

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

1. Quick Start (Hub: NATS + bus-bridge + Visual Board)
   ./nervebus-up.sh
   Open http://127.0.0.1:8081 in your browser.
   By default, bundle mode stores JetStream outside this folder at:
     \${XDG_DATA_HOME:-\$HOME/.local/share}/nervebus/jetstream

   Useful flags:
     ./nervebus-up.sh --clean             # wipe JetStream store and start fresh
     ./nervebus-up.sh --auth              # enable token auth (./auth.example.json)
     ./nervebus-up.sh --port-offset 1     # shift default ports to 4223/8082 (when not set in env/hub.env)
     ./nervebus-up.sh --config /path/file # load custom env config (auto-loads ~/.config/nervebus/hub.env if present)
     ./nervebus-up.sh --help              # all flags

2. Shared Multi-User Hosts (Port Isolation)
   Copy hub.env.example to ~/.config/nervebus/hub.env (chmod 0600, no tokens inside)
   and set distinct NATS_ADDR / BRIDGE_ADDR / NATS_STORE_DIR per user. Agents on
   non-default ports must set MSGBUS_URL=http://127.0.0.1:<bridge-port>.

3. Standalone Agent CLI (on agent machines)
   install -Dm0755 bin/nervebus ~/.local/bin/nervebus
   MSGBUS_URL=http://<hub-host>:8081 nervebus health

4. Production-Friendly Layout & Safe Upgrades
   Keep real auth tokens OUTSIDE this versioned folder:
     export BRIDGE_AUTH_FILE="\$HOME/.config/nervebus/auth.json"
   Maintain a symlink: current -> ${BUNDLE_NAME}
   To upgrade:
     a) Verify checksums and unpack new release alongside the old folder.
     b) Stop the running Hub cleanly (Ctrl+C / SIGTERM so JetStream flushes) and optionally back up the JetStream store.
     c) Point 'current' symlink to the new version and restart ./nervebus-up.sh.
     d) Verify http://127.0.0.1:8081/healthz reports the new bridge_version.
     e) Upgrade 'nervebus' on agent machines if protocol_version changed (keep the prior CLI binary for rollback).
   To rollback: stop Hub, repoint 'current' (and restore prior CLI binary / JetStream backup if needed), and restart.
EOF

CLI_NAME="nervebus-cli-${VERSION}-${TARGETOS}-${TARGETARCH}"
CLI_ARTIFACT="$DIST_DIR/$CLI_NAME"
cp "$STAGE/bin/nervebus" "$CLI_ARTIFACT"
chmod 0755 "$CLI_ARTIFACT"

TARBALL="${BUNDLE_NAME}.tar.gz"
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
