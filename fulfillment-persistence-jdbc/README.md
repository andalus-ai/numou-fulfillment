# Fulfillment PostgreSQL JDBC Persistence

This module provides the PostgreSQL persistence adapters for the Fulfillment bounded context.

## Scope
- Implements `FulfillmentRepository` for tenant-scoped Fulfillment order snapshots, command receipts and transactional outbox append.
- Implements `FulfillmentLogisticsHandoffRepository` for the separate Fulfillment-owned Logistics handoff projection.
- Migration V1 creates order/receipt/outbox tables; V2 adds handoff storage and durable external-event inbox/cursor schema.
- Uses optimistic aggregate version checks and tenant-scoped command idempotency.

## Wiring
Provide a PostgreSQL-backed `javax.sql.DataSource` to the JDBC repositories. Apply migrations with the deployment migration runner before enabling the adapters. This module does not own DataSource creation, credentials, pooling, tenant identity resolution, source authentication or application startup.

## Explicit limitations
The V2 inbox/cursor tables are schema groundwork only. The atomic JDBC implementations of `FulfillmentExternalEventRepository` and `FulfillmentLogisticsEventRepository` remain pending, as do the durable outbox dispatcher, dead-letter/reconciliation workflow, and PostgreSQL integration/concurrency/tenant-isolation tests. Do not represent the persistence layer as production-complete.
