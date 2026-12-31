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

[ "$fail" -eq 0 ] || exit 1
echo "lint-skill: ok (SKILL.md ${size}B/${MAX_BYTES}B, ${#refs[@]} references)"
