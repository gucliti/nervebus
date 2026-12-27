#!/usr/bin/env bash
# Exit 1 with a rebuild hint when the Go tool at $1 was built with a Go older than go.mod's
# `go` line; exit 0 when it is current, newer, or not a Go binary.
set -u
bin="${1:?usage: tool-fresh.sh BINARY}"
want="go$(awk '$1=="go"{print $2}' "$(dirname "$0")/../go.mod")"
built="$(go version -m "$bin" 2>/dev/null | head -n 1 | awk '{print $2}')"
case "$built" in go*) ;; *) exit 0 ;; esac
[ "$built" = "$want" ] && exit 0
[ "$(printf '%s\n%s\n' "$built" "$want" | sort -V | head -n 1)" = "$built" ] || exit 0
echo "$(basename "$bin") was built with $built, older than go.mod $want; rebuild it with go install <module>@latest" >&2
exit 1
