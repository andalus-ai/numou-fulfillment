# Fulfillment PostgreSQL JDBC Persistence

This module contains PostgreSQL outbound adapters for Fulfillment order coordination, authenticated Warehouse/Logistics projections, allocation saga recovery and outbox operations.

## Implemented adapters

- `JdbcFulfillmentRepository`: tenant-scoped order snapshots, optimistic aggregate versions, command receipts and transactional outbox.
- `JdbcFulfillmentLogisticsHandoffRepository`: separate handoff projection and atomic handoff/receipt/outbox creation.
- `JdbcFulfillmentExternalEventRepository`: Warehouse progress inbox, deduplication, contiguous stream cursor, order projection, receipt and outbox in one transaction.
- `JdbcFulfillmentLogisticsEventRepository`: Logistics event inbox, deduplication, contiguous stream cursor, handoff projection, receipt and outbox in one transaction.
- `JdbcFulfillmentOutboxRepository`: bounded multi-worker claims, expiring leases, retry scheduling and terminal dead-letter transitions.
- `JdbcFulfillmentOutboxReconciliationRepository`: tenant-scoped dead-letter inspection and transactionally audited replay.
- `JdbcFulfillmentOutboxHealthRepository`: tenant-scoped aggregate operational health snapshots.
- `JdbcFulfillmentAllocationSagaRepository`: durable allocation workflow inputs, per-line Inventory reservation references, optimistic updates and bounded recovery scans.

## Migrations

Apply all migrations in version order using the deployment migration runner:

1. `V1__fulfillment_order_transactional_persistence.sql`
2. `V2__fulfillment_logistics_handoff_persistence.sql`
3. `V3__fulfillment_external_event_inbox_and_cursors.sql`
4. `V4__fulfillment_outbox_delivery_state.sql`
5. `V5__fulfillment_outbox_reconciliation_audit.sql`
6. `V6__fulfillment_allocation_saga_recovery.sql`

The allocation saga has a tenant/order foreign key and a partial unique index allowing at most one non-terminal allocation workflow per order. Reservation references are append-only child records; Inventory remains authoritative for reservation state and stock.

## Transaction and delivery guarantees

- Tenant identity is part of aggregate, receipt, inbox, cursor, outbox and saga keys.
- Aggregate writes use optimistic version predicates.
- Command and stream advisory transaction locks serialize concurrent first attempts and retries.
- Inbound event processing commits projection, inbox, cursor, receipt and outbox together.
- Exact message retries are idempotent; conflicting identity/fingerprint reuse is rejected.
- Outbox workers claim bounded batches using `FOR UPDATE SKIP LOCKED`; leases expire and can be reclaimed.
- Acknowledgement, retry scheduling and dead-letter transitions require the current unexpired lease owner.
- Dead-letter replay requires application-layer authorization and atomically records an audit while preserving the original event ID and payload.
- Allocation saga updates use expected versions and atomically persist status plus newly recorded reservation IDs.
- Recovery scans are tenant-scoped, bounded and exclude terminal workflows. The stored warehouse reference, reservation expiry and allocation request fingerprint are immutable across retries.

## Migration baseline caveat

The existing migration directory contains two different files both numbered V2 (`V2__fulfillment_handoff_and_external_event_inbox.sql` and `V2__fulfillment_logistics_handoff_persistence.sql`), while V3 also defines the external inbox/cursor tables already present in the combined V2 script. This is a pre-existing migration-history conflict. Do not blindly apply the entire directory with a version-based runner until the legacy baseline is reconciled against deployed migration history. V6 is additive to the current V1 order schema and is covered independently by its Testcontainers test.

## Wiring and operational boundary

Provide a PostgreSQL-backed `javax.sql.DataSource` to the repository constructors. The deployment owns credentials, connection pooling, migration execution, tenant identity resolution and runtime composition. The outbox reconciliation authorizer must use trusted operator identity/role context.

The allocation recovery worker must run within an authenticated tenant context, scan `findRecoverable`, and resume each workflow using its persisted order ID, warehouse reference, reservation expiry and workflow key. Inventory adapters must enforce stable-key/same-request semantics and support reservation lookup by command key so uncertain reserve outcomes can be reconciled safely.

Concrete broker publishing, transport authentication, recovery scheduling, alert routing and runtime composition remain deployment responsibilities. These JDBC adapters do not constitute a complete production runtime.
