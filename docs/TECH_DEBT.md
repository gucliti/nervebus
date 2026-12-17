# Technical Debt and Follow-Up Backlog

This backlog tracks remaining deferred engineering and hardening items. Already completed: server-enforced L2 artifact gate (in `-auth-file` mode), KV-backed atomic operator review store (`MSGBUS_REVIEWS` with KV `Create` CAS returning `409` on concurrent/repeat decisions, outliving 24h stream retention, loud error on snapshot timeout, server-stamped `approved_by`/`rejected_by`, operator-only `state: rejected`, cross-team-only `pending_review`, mandatory operator `name`), pull-based wakeup runner (`cmd/runner` with `+WPI`/`num_delivered`/`max_deliver` and cross-team receipt tests), CSRF/CORS hardening, `human*` anti-spoofing, RFC3339 `ts` validation, inbox and review UI error handling, Go integration tests, Vitest frontend tests, `Makefile` quality checks, and explicit threat-model / retention doc alignment.

## Remaining Items

### Operations and Repository Hygiene

- **Direct NATS auth example**: Add a sample `nats.conf` with per-team subject ACLs for deployments that expose NATS beyond loopback.
- **CI workflow and license**: Add a CI workflow running `make check && make build` and add a `LICENSE` file.
- **Expanded integration coverage**: Add tests specifically covering `MaxDeliver: 5` exhaustion and team-scoped SSE filtering.

### Protocol and API Refinements

- **Review listing and KV capacity scaling**: `GET /api/reviews` enumerates all keys in `MSGBUS_REVIEWS` (`7d` TTL, `16 MiB` cap) and still scans `agents.*.review.>` for direct-NATS drafts (such as `cmd/sim`). Note that `jetstream.KeyLister` exposes no error channel, so non-cancellation watch disconnects can still close the key stream early (`ctx.Err()` only catches cancellations/timeouts). Monitor KV utilization, add pagination/archival export for high review volume, and avoid direct-NATS fallback scans when not needed.
- **Schema versioning**: Add `schema_version` to `bus.Envelope` for future protocol evolution.
- **Reserved tokens**: Reject `broadcast` as an agent `from` or `to` name in `Validate()` to match `"*"` semantics.
- **SHA-256 validation**: Optionally validate `refs[].sha256` as 64 lowercase hex characters when present.
- **Inbox HTTP semantics**: Consider `POST /api/inbox/pull` (in addition to `GET /api/inbox` with `Cache-Control: no-store`) to make delivery side effects explicit for proxies.
- **Consumer lifecycle management**: Enforce allowed consumer names per token, specify explicit `DeliverPolicy` for new consumers, and add operator list/delete endpoints.
- **Presence heartbeats**: Introduce periodic `state: idle` heartbeats or server-side receive timestamps so idle agents do not appear offline after 120s.
- **Frontend tick optimization**: Decouple 3s edge-animation expiration and 120s presence checks from full-canvas 1s re-renders for larger topologies.

### Cloud and Production Readiness

- See [ADR-0009](adr/0009-cloud-deployment-and-hardening.md) for loopback/VPC isolation, TLS/mTLS, OIDC/token rotation, JetStream clustering, long-term audit archival, metrics, and rate limiting.
