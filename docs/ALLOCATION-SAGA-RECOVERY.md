# Allocation saga recovery

The allocation coordinator is a durable, resumable workflow. Its PostgreSQL adapter stores immutable workflow inputs, the current step/status, optimistic version, and the Inventory reservation ID recorded for each Fulfillment line.

## Recovery contract

1. A worker operates inside one authenticated tenant context and calls `FulfillmentAllocationSagaRepository.findRecoverable(tenantId, updatedBefore, limit)`.
2. For each returned saga, reload the Fulfillment order and invoke `FulfillmentAllocationCoordinator.allocate` with the persisted order ID, warehouse reference, reservation expiry, and workflow key.
3. The coordinator resumes from the persisted status. It does not repeat reservation steps already recorded in the saga.
4. If a process stopped after Inventory committed a reservation but before Fulfillment recorded its ID, the stable Inventory idempotency key makes the repeated reserve safe. The Inventory adapter must enforce same-key/same-request semantics and support lookup by command key for compensation.
5. Compensation uses a stable release key. A failed compensation remains `COMPENSATION_REQUIRED` and is returned by recovery scans; it is not marked complete until every release is confirmed.
6. Terminal `COMPLETED` and `COMPENSATED` workflows are excluded from recovery scans. A new attempt requires a new workflow key.

## Persistence guarantees

- Tenant/workflow is the saga identity; tenant/order has at most one non-terminal allocation saga.
- The saga stores the warehouse reference, reservation expiry and SHA-256 fingerprint of the sorted allocation line inputs (line ID, item reference, requested quantity and unit) so a restarted worker cannot silently substitute changed order inputs.
- Reservation IDs are append-only per line and uniquely recorded per tenant.
- Every state/step update uses an expected aggregate version and commits with its reservation rows in one PostgreSQL transaction.
- A recovery scan is tenant-scoped, bounded (1–500), ordered by oldest update, and only returns non-terminal work.
- Fulfillment stores coordination progress only. Inventory remains the source of truth for reservation state and stock; the adapter must reconcile uncertain remote outcomes.

This is at-least-once orchestration, not exactly-once distributed execution. Runtime scheduling, authenticated tenant resolution, alerting, and deployment-specific recovery worker wiring remain deployment responsibilities.
