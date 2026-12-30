# Backup, Restore, Upgrade and Rollback (Agent SOP)

For an agent operating a Nervebus Hub on a single host: RHEL 8 without root (Path A) or a root `systemd` server (Path B). Loaded on demand from `SKILL.md`. Run every block as its own `bash` script (`bash -euo pipefail <file>` or a heredoc), never `set -e` in your interactive shell. The sequence is fixed: stop, verify, change, start, verify.

## Rules

- Never wipe, move or overwrite live data unless the human asked for it in this session **and** a SHA-256-verified backup exists. Move aside (`.corrupt-<ts>`), never `rm -rf` a store.
- Never print, `cat`, paste or log tokens, enrollment codes, `*.env`, `auth.json` or archive contents. Report paths, sizes, modes and hashes only. Keep `set +x`.
- A copy taken while `nats-server` or `bus-bridge` runs is **not** consistent. Always stop both with `SIGTERM` first (bridge first, then NATS, exit `0`; the launcher or `systemctl` does this).
- The four pieces below are one unit. Back them up and restore them together. Never pair an old hub ledger or `.ckpt` with a different JetStream store: queue ownership and direct acks would point at sequences that do not exist, so mail is lost or replayed.
- The archive holds plaintext tokens (the `MSGBUS_AUTH` KV lives in the JetStream store). Keep it `0600` in a `0700` directory on the same trust level as the host. Encrypt before it leaves the host (`gpg --symmetric` or your site tool); never attach it to chat.

## What is state

| Piece | Where (Path A / Path B) |
|---|---|
| JetStream store `$DATA`: `AGENTS_STREAM` (24h retention), `MSGBUS_REVIEWS` KV (L2 drafts and decisions, 7d), `MSGBUS_AUTH` KV (principals, plaintext tokens) | `~/.local/share/nervebus/jetstream` / `/var/lib/nervebus/jetstream` |
| `-hub-ledger` file `hub-ledger.log` (queue ownership). `nervebus-up.sh` places it inside `$DATA` | `$DATA/hub-ledger.log` |
| `-hub-ledger` checkpoint `hub-ledger.log.ckpt` (direct/broadcast acks) | `$DATA/hub-ledger.log.ckpt` |
| `auth.json` (and any `-auth-dir`): seeds an empty KV and is the recovery source when `-auth-source=file`; also keep `hub.env` | `~/.config/nervebus` / `/etc/nervebus` |

If a custom `-hub-ledger` points outside `$DATA`, stop and ask the human: this SOP assumes the default location.

## Preamble (prepend to every block)

```bash
set -euo pipefail; umask 077; set +x
OPT_DIR="${OPT_DIR:-$HOME/.local/opt/nervebus}"       # Path B: /opt/nervebus
CFG="${CFG:-$HOME/.config/nervebus}"                   # Path B: /etc/nervebus
DATA="${DATA:-$HOME/.local/share/nervebus/jetstream}"  # Path B: /var/lib/nervebus/jetstream
BK="${BK:-$HOME/.local/state/nervebus/backups}"        # Path B: /var/backups/nervebus
BRIDGE_URL="${BRIDGE_URL:-http://127.0.0.1:8081}"
NB="$OPT_DIR/current/bin/nervebus"
stop_hub() {   # Path A1: launcher pid; A2: systemctl --user; B: systemctl (as root)
  if [ -f "$HOME/.local/state/nervebus/hub-launcher.pid" ]; then
    kill -TERM "$(cat "$HOME/.local/state/nervebus/hub-launcher.pid")" 2>/dev/null || true
  elif systemctl --user cat nervebus >/dev/null 2>&1; then systemctl --user stop nervebus
  else systemctl stop nervebus; fi
  for _ in $(seq 40); do pgrep -u "$(id -u)" -x bus-bridge >/dev/null || pgrep -u "$(id -u)" -x nats-server >/dev/null || return 0; sleep 0.5; done
  echo "hub did not stop; do not copy or change state" >&2; return 1
}
start_hub() {  # mirror how it was started (see AGENT_INSTALL.md Step 3)
  if systemctl --user cat nervebus >/dev/null 2>&1; then systemctl --user start nervebus
  elif systemctl cat nervebus >/dev/null 2>&1; then systemctl start nervebus
  else nohup "$OPT_DIR/current/nervebus-up.sh" --config "$CFG/hub.env" -- -auth-source=kv -log-format=json \
         >>"$HOME/.local/state/nervebus/hub.log" 2>&1 </dev/null &
       echo "$!" >"$HOME/.local/state/nervebus/hub-launcher.pid"; fi
}
verify_hub() { # health, auth source, Board, admin identity. Prints no secrets.
  for _ in $(seq 40); do H="$(curl -fsS "$BRIDGE_URL/healthz" 2>/dev/null)" && break; sleep 1; done
  for want in '"ok":true' '"review_kv":"ok"' '"auth_source":"kv"'; do
    grep -q "$want" <<<"$H" || { echo "healthz lacks $want" >&2; return 1; }
  done
  echo "board_http=$(curl -sS -o /dev/null -w '%{http_code}' "$BRIDGE_URL/")"
  echo "bridge_version=$(echo "$H" | grep -oE '"bridge_version":"[^"]*"')"
  ( set -a; . "$CFG/agents/admin.env"; set +a
    "$NB" whoami >/dev/null && echo "whoami=ok"
    echo "admin_entries=$("$NB" admin entries list | wc -l)" )
}
```

Under Path B run as root and `chown -R nervebus:nervebus` restored trees; start_hub then uses `systemctl`. Skip the `admin.env` step of verify_hub only if that file does not exist, and say so in the report.

## 1. Cold backup

```bash
# preamble first
TS="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$BK"; chmod 700 "$BK"
# Pre-flight checks run BEFORE stopping the hub, so a missing piece never leaves it down.
[ -f "$DATA/hub-ledger.log" ] || { echo "hub-ledger.log missing in \$DATA: stop and ask" >&2; exit 1; }
[ -f "$CFG/auth.json" ] || { echo "auth.json missing: stop and ask" >&2; exit 1; }
stop_hub
CFGFILES="auth.json hub.env"; [ -d "$CFG/auth.d" ] && CFGFILES="$CFGFILES auth.d"
tar -C "$DATA" -czf "$BK/nervebus-data-$TS.tar.gz" .          # JetStream + hub-ledger + .ckpt
tar -C "$CFG"  -czf "$BK/nervebus-config-$TS.tar.gz" $CFGFILES # add the -auth-dir directory if the unit sets one
chmod 600 "$BK"/nervebus-*-"$TS".tar.gz
( cd "$BK" && sha256sum nervebus-data-"$TS".tar.gz nervebus-config-"$TS".tar.gz >"SHA256SUMS-$TS" && chmod 600 "SHA256SUMS-$TS" && sha256sum -c "SHA256SUMS-$TS" )
tar -tzf "$BK/nervebus-data-$TS.tar.gz" | grep -E 'hub-ledger.log(\.ckpt)?$'   # both must be listed
stat -c '%a %n' "$BK"/*"$TS"*
start_hub; verify_hub
```

The hub is down for the duration of the copy. Tell the human before you stop it, and start it again even if a step fails (start_hub). Offsite copy and `gpg` are optional extras after the hash is recorded.

## 2. Upgrade

```bash
# preamble first; NEW=<bundle dir name>, TARBALL=<path to the new tarball>
( cd "$(dirname "$TARBALL")" && sha256sum -c SHA256SUMS --ignore-missing )   # refuse on mismatch
tar -xzf "$TARBALL" -C "$OPT_DIR"; test -x "$OPT_DIR/$NEW/bin/bus-bridge"
# Bundle dir name only: `current` may be an absolute or a relative symlink (readlink -f resolves both).
PREV="$(basename "$(readlink -f "$OPT_DIR/current")")"; echo "previous=$PREV"
# run section 1 now (it stops the hub, writes TS, and restarts); then stop again for the switch
stop_hub
ln -sfn "$OPT_DIR/$NEW" "$OPT_DIR/current.new" && mv -T "$OPT_DIR/current.new" "$OPT_DIR/current"
test -x "$OPT_DIR/current/nervebus-up.sh" || { echo "current/nervebus-up.sh missing: fix current before starting" >&2; exit 1; }
start_hub; verify_hub
```

State and auth stay outside the bundle, so only `current` moves. The `bridge_version` printed by verify_hub must show the new version.

## 3. Restore

Only on an explicit human request. Pick one `TS` whose `SHA256SUMS-<TS>` exists.

```bash
# preamble first; TS=<backup timestamp>
( cd "$BK" && sha256sum -c "SHA256SUMS-$TS" )                 # refuse to continue on any mismatch
for f in "$BK/nervebus-data-$TS.tar.gz" "$BK/nervebus-config-$TS.tar.gz"; do
  if tar -tzf "$f" | grep -E '(^/|(^|/)\.\.(/|$))' >/dev/null; then echo "unsafe path in $f" >&2; exit 1; fi  # no absolute or parent paths
done
stop_hub
mv "$DATA" "$DATA.corrupt-$TS"                                 # keep the old tree until verified
mkdir -m 700 "$DATA"; tar -xzf "$BK/nervebus-data-$TS.tar.gz" -C "$DATA"
for f in auth.json hub.env; do [ -e "$CFG/$f" ] && mv "$CFG/$f" "$CFG/$f.pre-restore-$TS"; done
tar -xzf "$BK/nervebus-config-$TS.tar.gz" -C "$CFG"
find "$DATA" -type d -exec chmod 700 {} +; find "$DATA" -type f -exec chmod 600 {} +
chmod 700 "$DATA" "$(dirname "$DATA")"; chmod 600 "$CFG/auth.json" "$CFG/hub.env"
test -f "$DATA/hub-ledger.log" && test -f "$DATA/hub-ledger.log.ckpt"
start_hub; verify_hub
```

Everything after the backup time is gone: mail, L2 decisions and principals added since. Say so in the report. Delete `$DATA.corrupt-<TS>` only when the human confirms.

## 4. Rollback

Try the cheap path first: the old binaries usually read the same store.

```bash
# preamble first; PREV=<bundle dir name recorded during the upgrade, e.g. nervebus-v0.2.1-linux-amd64>
test -x "$OPT_DIR/$PREV/nervebus-up.sh"
stop_hub
ln -sfn "$OPT_DIR/$PREV" "$OPT_DIR/current.new" && mv -T "$OPT_DIR/current.new" "$OPT_DIR/current"
test -x "$OPT_DIR/current/nervebus-up.sh" || { echo "current/nervebus-up.sh missing: fix current before starting" >&2; exit 1; }
start_hub; verify_hub
```

Restore the matched backup (section 3, the `TS` taken just before that upgrade) only if the old version cannot open the upgraded store (bridge exits at start with a stream, KV or ledger error in `hub.log`). That discards post-upgrade data.

## 5. Check the procedure itself

`make drill-backup` (from a repo checkout) rehearses the cold backup and restore cycle — sections 1 and 3 — on a throwaway stack (random loopback ports, temporary directories, no live data): enrolled identity, an acked and an unacked direct, a queue message and an L2 draft survive a cold backup, wipe and restore. It does not exercise the upgrade or rollback bundle switches (sections 2 and 4); verify those on a scratch install after changing this file or the Hub flags.

## Report (zero secrets)

```
operation: backup | upgrade | restore | rollback    host path: A | B
hub stopped at / started at (UTC): ...              downtime: ...
backup files + mode + size: nervebus-data-<TS>.tar.gz 600 ..., nervebus-config-<TS>.tar.gz 600 ...
sha256 (data / config): ... / ...                   SHA256SUMS-<TS> verified: yes
version before -> after: ... -> ...                 current -> <bundle>   rollback target: <PREV>
verify_hub: healthz ok, review_kv ok, auth_source kv, board_http=200, whoami=ok, admin_entries=<n>
moved-aside tree (if any): $DATA.corrupt-<TS>       data lost since backup (restore only): ...
```
