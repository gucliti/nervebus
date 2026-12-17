# ADR-0011: Docker Compose Deployment for Intranet Bus and Board

- Status: accepted
- Date: 2026-12-17

## Context

The MVP binaries (`nats-server`, `bus-bridge`, `sim`, `bus-runner`) and `web/` frontend run locally across separate terminals. Deploying on a shared intranet host with Docker needs:

1. **Network isolation for NATS**: Prevent external or host-level clients from bypassing `bus-bridge` auth and L2 approval rules (ADR-0009).
2. **Single-origin HTTP entry**: Serve the Board UI and `/api/*` behind one port so teams avoid cross-host CORS friction and connect via one URL.
3. **Zero-buffering SSE and long-poll proxying**: Preserve real-time `/api/stream` delivery and 30-second `/api/inbox` long polling through the reverse proxy.
4. **Secret hygiene**: Keep real team Bearer tokens out of built container images.
5. **Minimal, reproducible images**: Reuse static `CGO_ENABLED=0` Go builds (ADR-0005) and clean graceful shutdown (`FetchContext`).

## Decision

Package the central bus and Visual Board as a 3-service Docker Compose stack (`compose.yaml`) plus an opt-in `demo` profile for `sim`, while keeping `bus-runner` and each team's Pi Agents on their own hosts.

### 1. Service Topology and Network Isolation

- **`nats` (`nats:2.15-alpine`)**:
  - Runs `nats-server -js -sd /data/jetstream`.
  - Attached only to the private `msgbus_net` Docker network with **no published host ports**. Only containers on `msgbus_net` (`bridge`, and optional `sim`) can reach `nats:4222`.
  - Stores `AGENTS_STREAM` and `MSGBUS_REVIEWS` KV in the named volume `jetstream_data:/data/jetstream`.
- **`bridge` (`Dockerfile`, target `bridge`)**:
  - Multi-stage build: `golang:1.27-alpine` compiles static `CGO_ENABLED=0` binaries into a minimal `scratch` runtime image (`USER 65532:65532`, ~8 MB).
  - Attached only to `msgbus_net` (no host port required when accessed via `web`).
  - Mounts the operator/team auth file read-only at `/etc/msgbus/auth.json` (`MSGBUS_AUTH_FILE`, defaulting to `./auth.example.json` for local evaluation; production deployments mount an untracked `auth.json` readable by UID/GID `65532`).
  - Runs `-healthcheck` (built into `bus-bridge`) for native Docker `HEALTHCHECK` without needing `curl` or `wget` in `scratch`.
- **`web` (`web/Dockerfile`, `node:24-alpine` -> `nginx:alpine`)**:
  - Serves the production `web/dist` bundle and reverse-proxies `/api/` and `/healthz` to `http://bridge:8081` on a single host port (`${MSGBUS_PORT:-8080}:80`, or behind an existing TLS ingress).
  - `web/nginx.conf` uses Docker's embedded DNS (`resolver 127.0.0.11 valid=5s ipv6=off;` with variable `proxy_pass`) so recreating or scaling `bridge` replicas updates upstream IPs without restarting `web`. It configures `/api/stream` with `proxy_buffering off`, `proxy_cache off`, `proxy_http_version 1.1`, `proxy_set_header Connection ""`, and `proxy_read_timeout 3600s` so SSE frames flush immediately; `/api/inbox` uses `proxy_read_timeout 60s` to cover the 30-second server wait cap.
- **`sim` (`profiles: ["demo"]`, `Dockerfile`, target `sim`)**:
  - Disabled by default; started only with `docker compose --profile demo up` for live demonstrations.

### 2. What Stays Outside Central Compose

Each team's `bus-runner` (`Dockerfile` target `runner` or host binary `bin/bus-runner`) and Pi Agent processes run on that team's own host/container where local codebases and LLM credentials reside. They communicate strictly over outbound HTTP(S) to the `web` gateway URL (`POST /api/events`, `GET /api/inbox`, `POST /api/inbox/ack`).

### 3. Graceful Shutdown and Health

- `web` sets `STOPSIGNAL SIGTERM` (`stop_grace_period: 5s`) so open `/api/stream` SSE and `/api/inbox` long-poll connections close immediately instead of hanging Nginx's default `SIGQUIT` until Docker's `SIGKILL` timeout.
- `bridge` sets `stop_grace_period: 10s` and depends on `nats`. On `docker compose down`, Compose stops `web` -> `bridge` -> `nats` in reverse dependency order, and `bridge` cancels in-flight inbox long-polls immediately via `FetchContext`.
- `web` waits on `bridge: condition: service_healthy` so traffic does not hit an uninitialized bridge.

## Alternatives Considered

- **Caddy instead of Nginx for `web`**: Deferred for the default Compose file. Nginx is lighter for intranet HTTP and corporate TLS-ingress setups; teams requiring built-in automatic TLS/mTLS can replace `web` with Caddy using the same upstream (`bridge:8081`) and zero-buffering SSE rules (ADR-0009).
- **Running `bus-runner` inside central Compose**: Rejected. Runners execute team-specific agent shells against local repositories and credentials, which violates team boundary isolation.

## Verification Plan

Verify with real Docker Compose on the target host:

1. `docker compose build` succeeds for `bridge`, `web`, and `sim`.
2. `docker compose up -d` reaches healthy state with zero host ports exposed on `nats`.
3. End-to-end smoke against `http://127.0.0.1:${MSGBUS_PORT}`: `GET /healthz`, `GET /` (Board HTML), unauthenticated `401`, agent direct cross-team artifact `403`, L2 draft -> operator approve -> `platform-team` inbox pull with preserved `corr_id`, and live `GET /api/stream` SSE delivery without Nginx buffering delay.
4. `docker compose down` exits cleanly with zero error logs.

## Consequences

- + Enforces NATS network isolation structurally via Docker private networking (zero exposed NATS host ports).
- + Single-port same-origin deployment removes cross-host CORS friction for the Board and simplifies agent configuration.
- + Tiny static Go `scratch` images (~8 MB) and fast multi-stage builds without embedding secrets.
- - Production external/multi-team exposure still requires TLS/mTLS termination in front of `web`, real rotated `auth.json` credentials, and NATS cluster/ACL hardening per ADR-0009.
