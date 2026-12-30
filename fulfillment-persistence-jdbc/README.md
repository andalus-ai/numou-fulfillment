# Fulfillment PostgreSQL JDBC Persistence

This module provides the first production-persistence increment for the Fulfillment bounded context.

## Scope

- Implements `FulfillmentRepository` for the Fulfillment order aggregate.
- Stores tenant-scoped order snapshots and command receipts.
- Appends outbox events in the same database transaction as the aggregate update and command receipt.
- Uses optimistic aggregate version checks and a tenant-scoped unique command key.
- Includes the initial PostgreSQL schema migration at `src/main/resources/db/migration/V1__fulfillment_order_transactional_persistence.sql`.

## Wiring

Provide a PostgreSQL-backed `javax.sql.DataSource` to `JdbcFulfillmentRepository`. Apply the SQL migration with the deployment's migration runner before enabling the adapter. The module intentionally does not own DataSource creation, credentials, pooling, tenant identity resolution, or application startup.

## Explicit limitations

This is not yet the complete persistence adapter for Fulfillment. The following SPI ports remain unimplemented:

- `FulfillmentLogisticsHandoffRepository`
- `FulfillmentExternalEventRepository`
- `FulfillmentLogisticsEventRepository`

The durable outbox publisher/dispatcher, dead-letter/reconciliation workflow, and PostgreSQL concurrency/integration tests are also pending. Do not represent those capabilities as production-ready based on this module alone.
