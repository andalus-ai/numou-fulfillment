# Roadmap

## M0 — Standalone extraction foundation
- [x] Establish standalone Maven reactor and module boundaries.
- [x] Preserve existing domain, application and tests from Supply Chain.
- [x] Separate application ports/contracts into SPI.
- [x] Verify standalone Maven build and tests in CI (JDK 21; GitHub Actions run 52487397016, `mvn verify` succeeded).
- [ ] Update Numou capability catalog and dependency map (tracked as a separate catalog integration step).

## M1 — Domain boundary hardening
- [ ] Separate fulfillment coordination progress from Warehouse physical task execution.
- [x] Introduce a separate Fulfillment handoff identity and projection; Logistics assigns shipment identity.
- [x] Add a versioned outbound Logistics handoff request event and atomic handoff/outbox persistence port.
- [x] Add authenticated Logistics shipment event contracts and projection handler.
- [ ] Migrate existing consumers from legacy `FulfillmentOrder.shipmentReference` and shipment lifecycle commands.
- [x] Define versioned Warehouse work and Logistics handoff request contracts.
- [x] Define tenant-scoped external event envelope and deterministic duplicate/stale/gap/conflict sequencing policy.
- [x] Implement authenticated Warehouse progress handler for picked, packed and staged events.
- [ ] Define versioned inbound demand contracts.
- [ ] Model partial allocation, split sourcing, backorders, substitutions and cancellation races explicitly.
- [ ] Add production transport adapters and source-authentication integration; current authorizer is an SPI port.

## M2 — Production reliability
- [x] Add PostgreSQL order, handoff and inbound event persistence with atomic receipts, inbox/cursors and outbox commits.
- [x] Add PostgreSQL Testcontainers coverage for handoff replay, tenant isolation, rollback and Warehouse/Logistics event persistence (CI verification pending).
- [ ] Expand concurrency/race, migration-upgrade and failure-injection coverage.
- [x] Implement bounded at-least-once outbox dispatch with stable event IDs.
- [x] Implement lease-based multi-worker claims, capped exponential retry scheduling and terminal dead-letter transitions.
- [x] Implement tenant-scoped dead-letter inspection and operator-authorized, transactionally audited replay.
- [x] Add tenant-scoped outbox health snapshots (pending/ready/retry/lease/dead-letter counts and queue ages).
- [ ] Add metrics exporter, dashboards, alert routing and deployment-specific runbooks.
- [ ] Persist allocation saga workflow inputs, immutable request fingerprint and per-line reservation progress in PostgreSQL with optimistic concurrency (implementation in PR; CI verification pending).
- [ ] Add tenant-scoped bounded recovery scans and an allocation saga recovery runbook (implementation in PR; CI verification pending).
- [ ] Add deployment recovery-worker scheduling, failure-injection/concurrency coverage and operational alerting.

## M3 — Capability integrations
- [ ] Inventory reservation adapter and contract tests.
- [ ] Warehouse execution adapter and contract tests.
- [ ] Logistics handover adapter and contract tests.
- [ ] Authorization, tenant propagation, observability and audit integration.

Do not mark a milestone complete based on documentation or unit tests alone.
