#!/usr/bin/env bash
# Zero-dependency lint for skills/nervebus: size budget, frontmatter, link integrity.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SKILL_DIR="${SKILL_DIR:-$ROOT/skills/nervebus}"
SKILL="$SKILL_DIR/SKILL.md"
MAX_BYTES="${SKILL_MAX_BYTES:-16000}"

fail=0
err() { echo "lint-skill: $*" >&2; fail=1; }

[ -f "$SKILL" ] || { echo "lint-skill: missing $SKILL" >&2; exit 1; }

size="$(wc -c <"$SKILL" | tr -d '[:space:]')"
[ "$size" -le "$MAX_BYTES" ] || err "SKILL.md is $size bytes (max $MAX_BYTES)"

# Frontmatter: first line '---', closing '---', required keys inside.
[ "$(head -n 1 "$SKILL")" = "---" ] || err "SKILL.md must start with '---' frontmatter"
front="$(awk 'NR==1{next} /^---[[:space:]]*$/{closed=1; exit} {print} END{if(!closed) exit 2}' "$SKILL")" || {
  err "unterminated frontmatter (no closing '---')"
  front=""
}
[ -n "$front" ] || err "empty frontmatter"
grep -qE '^name:[[:space:]]*[^[:space:]]' <<<"$front" || err "frontmatter: missing name"
grep -qE '^description:' <<<"$front" || err "frontmatter: missing description"
grep -qE '^[[:space:]]+version:[[:space:]]*"?[0-9]+([.][0-9]+)*"?[[:space:]]*$' <<<"$front" || err "frontmatter: missing metadata.version"

# Markdown links in SKILL.md and references/*.md: relative targets must exist.
check_links() {
  local file="$1" dir target path
  dir="$(dirname "$file")"
  while IFS= read -r target; do
    case "$target" in
      http://* | https://* | mailto:* | '#'*) continue ;;
    esac
    path="${target%%#*}"
    [ -n "$path" ] || continue
    [ -e "$dir/$path" ] || err "$(basename "$file"): broken link '$target'"
  done < <(grep -oE '\]\([^) ]+\)' "$file" | sed -e 's/^](//' -e 's/)$//')
}

check_links "$SKILL"
shopt -s nullglob
refs=("$SKILL_DIR"/references/*.md)
for f in "${refs[@]}"; do check_links "$f"; done

# Every references/*.md linked from SKILL.md, and no orphan reference files.
linked="$(grep -oE 'references/[A-Za-z0-9_-]+[.]md' "$SKILL" | sort -u || true)"
[ -n "$linked" ] || err "SKILL.md links no references/*.md files"
for l in $linked; do
  [ -f "$SKILL_DIR/$l" ] || err "SKILL.md links missing $l"
done
for f in "${refs[@]}"; do
  rel="references/$(basename "$f")"
  grep -qxF "$rel" <<<"$linked" || err "orphan reference file: $rel"
done

# Fenced shell examples: fast greps for regressions that shipped before. The full flag
# check against the real CLI lives in cmd/nervebus (TestSkillCommandExamplesMatchCLI).
shell_examples() {
  awk '/^```/ { if (infence) { infence = 0 } else if ($0 ~ /^```(bash|sh)[[:space:]]*$/) { infence = 1 } ; next }
       infence { print FILENAME ":" FNR ": " $0 }' "$@" |
    sed -E 's/[[:space:]]+#.*$//' | grep -vE '^[^:]+:[0-9]+: [[:space:]]*#' || true
}
lint_examples() {
  local ex
  ex="$(shell_examples "$SKILL" "${refs[@]}")"
  grep -E 'heartbeat[^|]* -state' <<<"$ex" && err "heartbeat takes the state positionally (no -state flag)"
  grep -E ' send .*-kind[ =](info|event|response)' <<<"$ex" && err "send -kind is request|artifact"
  grep -E ' watch .*-last-n' <<<"$ex" | grep -vE -- '-once|-timeout' && err "watch -last-n without -once or -timeout hangs as a live tail"
  return 0
}
lint_examples

# Tool-surface parity: every nervebus_<name> registered in Pi/DSH must appear in docs.
check_tool_parity() {
  local tools="" t f pi_tools dsh_tools
  pi_tools="$(grep -oE 'name: "nervebus_[a-z_]+"' "$ROOT/integrations/pi/nervebus.ts" 2>/dev/null | grep -oE 'nervebus_[a-z_]+' || true)"
  dsh_tools="$(grep -oE "name: 'nervebus_[a-z_]+'" "$ROOT/integrations/dsh/index.js" 2>/dev/null | grep -oE 'nervebus_[a-z_]+' || true)"
  tools="$(printf '%s\n%s\n' "$pi_tools" "$dsh_tools" | grep -oE 'nervebus_[a-z_]+' | sort -u || true)"
  [ -n "$tools" ] || return 0
  for t in $tools; do
    for f in "$SKILL" "$ROOT/skills/nervebus/references/interactive-clients.md" "$ROOT/README.md" "$ROOT/docs/USER_GUIDE.md" "$ROOT/docs/USER_GUIDE_cn.md" "$ROOT/integrations/dsh/README.md"; do
      [ -f "$f" ] || continue
      grep -qF "$t" "$f" || err "tool-surface parity: $t not found in ${f#"$ROOT/"}"
    done
  done
}
check_tool_parity

# Version-stamp consistency: VERSION base vs docs.
check_version_stamps() {
  local ver base_v
  ver="$(tr -d '[:space:]' < "$ROOT/VERSION" 2>/dev/null || true)"
  [ -n "$ver" ] || return 0
  base_v="${ver%%-dev*}"; base_v="${base_v#v}"
  [ -n "$base_v" ] || return 0
  # PROTOCOL.md: "verified against v<X.Y.Z>" (with optional backticks)
  if [ -f "$ROOT/docs/PROTOCOL.md" ]; then
    local proto_v
    proto_v="$(grep -oE 'verified against `?v[0-9]+\.[0-9]+\.[0-9]+' "$ROOT/docs/PROTOCOL.md" 2>/dev/null | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -n1 || true)"
    if [ -z "$proto_v" ]; then
      err "version-stamp: docs/PROTOCOL.md has no verified-against version stamp"
    elif [ "$proto_v" != "v$base_v" ]; then
      err "version-stamp: docs/PROTOCOL.md has $proto_v, want v$base_v (from VERSION=$ver)"
    fi
  fi
  # README.md: "VERSION=v<X.Y.Z>"
  if [ -f "$ROOT/README.md" ]; then
    local readme_v
    readme_v="$(grep -oE 'VERSION=v[0-9]+\.[0-9]+\.[0-9]+' "$ROOT/README.md" 2>/dev/null | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -n1 || true)"
    if [ -z "$readme_v" ]; then
      err "version-stamp: README.md has no VERSION=v stamp"
    elif [ "$readme_v" != "v$base_v" ]; then
      err "version-stamp: README.md has $readme_v, want v$base_v (from VERSION=$ver)"
    fi
  fi
}
check_version_stamps

[ "$fail" -eq 0 ] || exit 1
echo "lint-skill: ok (SKILL.md ${size}B/${MAX_BYTES}B, ${#refs[@]} references)"
