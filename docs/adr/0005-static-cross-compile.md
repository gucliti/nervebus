# ADR-0005: Cross-compile a static, portable `bus-bridge` binary

- Status: accepted
- Date: 2026-12-16

## Context

`bus-bridge` must run on Linux hosts that may have old glibc (e.g. RHEL 8 / glibc 2.28). A dynamically-linked Go binary built on a newer host can fail with `GLIBC_2.xx not found`. The deliverable is a single self-contained binary.

## Decision

- Build with CGO disabled so the binary links **no** glibc at all (pure static, musl-free):
  ```
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/bus-bridge ./cmd/bridge
  ```
- Dependencies are limited to the Go standard library plus `github.com/nats-io/nats.go` (and its `jetstream` package). No heavy web framework, no ORM.
- `-trimpath` keeps the build reproducible; `-ldflags="-s -w"` strips the symbol table and DWARF to shrink the artifact.
- The NATS *server* is a separate single binary (`bin/nats-server`), downloaded from the official release (v2.15.4, linux-amd64). It is not built from source.

## Consequences

- + One file to ship; runs on any linux/amd64 regardless of glibc version.
- + Tiny dependency surface → small, auditable `go.sum`.
- - CGO off means no platform-specific speedups; irrelevant for this workload.
- - The NATS server binary is architecture-specific; the README documents re-downloading for other targets.
