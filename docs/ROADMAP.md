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
- [x] Add the PostgreSQL JDBC module, tenant-scoped Fulfillment order table, command receipts and transactional outbox for the base order repository.
- [x] Add PostgreSQL persistence for the separate Logistics handoff aggregate and atomic handoff/outbox creation.
- [x] Add PostgreSQL external-event inbox, message deduplication and contiguous source-stream cursors.
- [x] Implement atomic Warehouse projection + inbox + cursor + receipt + outbox commits.
- [x] Implement atomic Logistics handoff projection + inbox + cursor + receipt + outbox commits.
- [x] Add PostgreSQL Testcontainers coverage for handoff replay, tenant isolation, rollback and Warehouse/Logistics event persistence (CI verification pending).
- [ ] Expand concurrency/race, migration-upgrade and failure-injection coverage.
- [x] Implement bounded outbox dispatcher with stable event IDs and at-least-once publication semantics.
- [x] Implement lease-based multi-worker claims, capped exponential retry scheduling and terminal dead-letter transitions.
- [ ] Implement dead-letter reconciliation/replay workflow, metrics, alerting and operational runbooks.
- [ ] Add durable saga recovery and operational runbooks.

## M3 — Capability integrations
- [ ] Inventory reservation adapter and contract tests.
- [ ] Warehouse execution adapter and contract tests.
- [ ] Logistics handover adapter and contract tests.
- [ ] Authorization, tenant propagation, observability and audit integration.

Do not mark a milestone complete based on documentation or unit tests alone.
