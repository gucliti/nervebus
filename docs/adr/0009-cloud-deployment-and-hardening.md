# ADR-0009: Cloud Deployment Security and Operations Plan

- Status: proposed
- Date: 2026-12-16

## Context

The current MVP runs locally or inside a trusted intranet. Moving `bus-bridge` to a cloud environment exposes it to cross-network traffic, untrusted clients, and higher reliability expectations. This ADR records the required hardening before cloud deployment.

## Decision

Defer implementation until cloud rollout, and enforce the following constraints when deploying:

### 1. Network Isolation

- Bind `nats-server` strictly to loopback (`127.0.0.1`) or an internal VPC subnet with no public IP.
- Route all external and cross-team traffic exclusively through `bus-bridge`.
- Terminate TLS (and mTLS where supported) at a reverse proxy or ingress gateway in front of `bus-bridge`.
- Configure explicit CORS allowlists via `-cors-origins`; never use `*` in production.

### 2. Identity and Access Control

- Replace the static JSON token file with an identity provider (OIDC / short-lived JWTs) or secret manager with hot reload and per-user revocation.
- Issue individual operator identities so `approved_by` and `rejected_by` map to specific people.
- If any host requires direct NATS access, enable NATS authentication with per-team publish/subscribe subject ACLs mirroring `bus-bridge` rules.

### 3. Storage, Retention, and Availability

- Run a 3-node JetStream cluster (R3 replication) on persistent volumes with automated backups.
- Tune stream retention (`MaxAge`, `MaxMsgs`, `MaxBytes`) for the target offline window, or split long-term audit events into a dedicated stream with external archival.
- Define dead-letter handling and alerting for inbox messages exceeding `MaxDeliver`.

### 4. Operational Controls

- Add structured JSON logs, Prometheus metrics (publish rate, inbox lag, consumer count, evictions, auth failures), and per-token rate limits.
- Restrict durable consumer names per team to prevent unbounded consumer creation.
- Ship container images, systemd/Kubernetes manifests, and CI checks before production rollout.

## Consequences

- + Local MVP remains lightweight and fast to iterate.
- + Cloud security and reliability gaps are explicitly documented before exposure.
- - Current deployment remains scoped to trusted local or intranet environments until these items are implemented.
