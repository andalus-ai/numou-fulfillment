# Fulfillment PostgreSQL JDBC Persistence

This module contains the PostgreSQL outbound adapters for Fulfillment order coordination and authenticated Warehouse/Logistics event projections.

## Implemented adapters

- `JdbcFulfillmentRepository`: tenant-scoped order snapshots, optimistic aggregate versions, command receipts and transactional outbox.
- `JdbcFulfillmentLogisticsHandoffRepository`: separate handoff projection, stable command replay and atomic handoff/receipt/outbox creation.
- `JdbcFulfillmentExternalEventRepository`: Warehouse progress inbox, message deduplication, contiguous stream cursor, order projection, command receipt and outbox in one transaction.
- `JdbcFulfillmentLogisticsEventRepository`: Logistics shipment event inbox, message deduplication, contiguous stream cursor, handoff projection, command receipt and outbox in one transaction.
- `JdbcFulfillmentEventStore`: shared stream-lock, inbox, cursor and outbox SQL primitives used by both inbound event adapters.
- `JdbcFulfillmentOutboxRepository`: multi-worker PostgreSQL outbox claiming with `SKIP LOCKED`, lease ownership, retry scheduling and dead-letter transitions.

## Migrations

Apply migrations in order using the deployment migration runner:

1. `V1__fulfillment_order_transactional_persistence.sql`
2. `V2__fulfillment_logistics_handoff_persistence.sql`
3. `V3__fulfillment_external_event_inbox_and_cursors.sql`
4. `V4__fulfillment_outbox_delivery_state.sql`

The handoff row has a tenant-scoped foreign key to its originating Fulfillment order. Shipment identity is nullable until Logistics accepts the handoff and assigns it.

## Transaction guarantees

- Tenant identity is part of all aggregate, receipt, inbox and cursor keys.
- Aggregate changes use optimistic version predicates.
- Tenant-scoped command keys and stream-scoped PostgreSQL advisory transaction locks serialize concurrent first attempts and retries.
- Handoff creation commits the handoff, command receipt and outbound request event together.
- Inbound Warehouse/Logistics processing commits projection, inbox record, cursor advancement, receipt and outbox event together.
- Exact message retries return the stored result; conflicting message/fingerprint reuse is rejected.
- A gap or stale cursor is not silently skipped.
- Outbox workers claim bounded batches using row locks with `SKIP LOCKED`; claims have expiring owner leases.
- Publication acknowledgement, retry scheduling and dead-letter transitions require the current unexpired lease owner.
- Retry eligibility is stored separately from lease expiry; failed events use capped exponential backoff and eventually move to a terminal dead-letter state.

## Wiring

## Explicit limitations
The Warehouse `FulfillmentExternalEventRepository` adapter remains pending. Durable outbox dispatch, retry/backoff, dead-letter/reconciliation, and PostgreSQL integration/concurrency/tenant-isolation tests remain pending. This increment is not a complete production persistence release.
Provide a PostgreSQL-backed `javax.sql.DataSource` to the repository constructors. This module does not own credentials, connection pooling, tenant identity resolution, migration execution, application startup or broker authentication.

## Remaining production work

The outbox dispatcher and bounded exponential retry/dead-letter transitions are implemented. Reconciliation workflow, operational metrics, publisher/broker adapters and deployment wiring remain separate milestones. PostgreSQL integration tests use Testcontainers and are skipped only when Docker is unavailable. The adapters are persistence implementations, not proof that transport authentication or production runtime composition is complete.
