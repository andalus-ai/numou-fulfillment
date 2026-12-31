# Fulfillment PostgreSQL JDBC Persistence

This module provides PostgreSQL persistence adapters for the Fulfillment bounded context.

## Scope
- `JdbcFulfillmentRepository`: tenant-scoped Fulfillment order snapshots, command receipts and transactional outbox append.
- `JdbcFulfillmentLogisticsHandoffRepository`: Fulfillment-owned Logistics handoff creation with command receipt and outbox in one transaction.
- `JdbcFulfillmentLogisticsEventRepository`: atomic Logistics event projection, inbox, cursor, receipt and downstream outbox commit.
- V1 creates order/receipt/outbox tables; V2 adds handoff storage and external-event inbox/cursor schema.

## Transaction guarantees
The Logistics event adapter serializes tenant-scoped command retries and source-stream commits with PostgreSQL transaction advisory locks, checks the expected handoff version and stream cursor, and commits the projection, immutable inbox record, cursor advancement, command receipt and outbox event in one transaction. Producer authentication and authorization must be completed before the repository is called.

## Wiring
Provide a PostgreSQL-backed `javax.sql.DataSource` to the JDBC repositories. Apply migrations with the deployment migration runner before enabling the adapters. This module does not own DataSource creation, credentials, pooling, tenant identity resolution, source authentication or application startup.

## Explicit limitations
The Warehouse `FulfillmentExternalEventRepository` adapter remains pending. Durable outbox dispatch, retry/backoff, dead-letter/reconciliation, and PostgreSQL integration/concurrency/tenant-isolation tests remain pending. This increment is not a complete production persistence release.
