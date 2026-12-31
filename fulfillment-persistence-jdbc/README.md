# Fulfillment PostgreSQL JDBC Persistence

This module contains PostgreSQL outbound adapters for Fulfillment order coordination, inbound Warehouse/Logistics projections and outbox operations.

## Implemented adapters

- `JdbcFulfillmentRepository`: tenant-scoped order snapshots, optimistic aggregate versions, command receipts and transactional outbox.
- `JdbcFulfillmentLogisticsHandoffRepository`: separate handoff projection and atomic handoff/receipt/outbox creation.
- `JdbcFulfillmentExternalEventRepository`: Warehouse progress inbox, deduplication, contiguous stream cursor, order projection, receipt and outbox in one transaction.
- `JdbcFulfillmentLogisticsEventRepository`: Logistics event inbox, deduplication, contiguous stream cursor, handoff projection, receipt and outbox in one transaction.
- `JdbcFulfillmentOutboxRepository`: multi-worker claims, expiring leases, retry scheduling and terminal dead-letter transitions.
- `JdbcFulfillmentOutboxReconciliationRepository`: tenant-scoped dead-letter inspection and transactionally audited replay.
- `JdbcFulfillmentOutboxHealthRepository`: tenant-scoped aggregate counters and oldest-pending/dead-letter ages without returning event payloads.

## Migrations

Apply all migrations in version order using the deployment migration runner:

1. `V1__fulfillment_order_transactional_persistence.sql`
2. `V2__fulfillment_logistics_handoff_persistence.sql`
3. `V3__fulfillment_external_event_inbox_and_cursors.sql`
4. `V4__fulfillment_outbox_delivery_state.sql`
5. `V5__fulfillment_outbox_reconciliation_audit.sql`

## Transaction and delivery guarantees

- Tenant identity is part of aggregate, receipt, inbox and cursor keys.
- Aggregate writes use optimistic version predicates.
- Command and stream advisory transaction locks serialize concurrent first attempts and retries.
- Inbound event processing commits projection, inbox, cursor, receipt and outbox together.
- Exact message retries are idempotent; conflicting identity/fingerprint reuse is rejected.
- Outbox workers claim bounded batches using `FOR UPDATE SKIP LOCKED`.
- Acknowledgement, retry scheduling and dead-letter transitions require the current unexpired lease owner.
- Failed events use capped exponential backoff and eventually enter a terminal dead-letter state.
- Manual replay requires application-layer authorization, a non-empty operator identity and an explanation.
- Replay preserves the original event ID, resets delivery attempts for a fresh retry budget, and atomically records the prior dead-letter timestamp, reason and attempt count in `fulfillment_outbox_replay_audit`.
- Replay is tenant-scoped and refuses events that are already published or are not currently dead-lettered.
- Health snapshots report pending, dispatch-ready, retry-waiting, actively leased, expired-lease and dead-letter counts plus oldest pending/dead-letter ages.

## Wiring and operational boundary

Provide a PostgreSQL-backed `javax.sql.DataSource` to the repository constructors. The deployment owns credentials, connection pooling, migration execution, tenant identity resolution and runtime composition. The `FulfillmentOutboxReconciliationAuthorizer` and `FulfillmentOutboxHealthAuthorizer` must be wired to trusted deployment identity/role authorization; caller-supplied IDs are not authenticated principals.

The health snapshot is an application/persistence query, not a Prometheus/Micrometer exporter. The dispatcher does not implement a concrete broker publisher, transport authentication, metrics backend, alert routing or deployment runbooks. PostgreSQL Testcontainers tests are evidence only when the relevant CI workflow has completed successfully.
