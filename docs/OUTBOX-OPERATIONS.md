# Fulfillment Outbox Operations

## Scope

This runbook covers the PostgreSQL outbox dispatcher and its tenant-scoped health/reconciliation use cases. It does not prescribe a broker-specific command or claim a production monitoring exporter exists.

## Health signals

Poll `FulfillmentOutboxHealthService.snapshot(tenantId, principalId)` from a trusted operational endpoint. The service authorizes access before reading. The JDBC query returns aggregate counters only and never returns payloads.

| Signal | Meaning | Operational response |
| --- | --- | --- |
| `pending` | Unpublished, non-dead-lettered events | Track backlog trend and capacity |
| `readyToDispatch` | Due now and not under an active lease | Persistent growth may indicate dispatcher/broker throughput failure |
| `retryWaiting` | Retry scheduled for a future time | Correlate with broker errors and retry rate |
| `activelyLeased` | A worker currently owns an unexpired lease | Compare with worker count and dispatch duration |
| `expiredLeases` | Worker lease expired before acknowledgement/retry transition | Check worker crashes, pauses, network stalls and lease sizing |
| `deadLettered` | Terminal failed events awaiting operator action | Review promptly; do not auto-replay |
| `oldestPendingAge` | Age of oldest unpublished non-dead-lettered event | Alert on sustained age beyond the business SLO |
| `oldestDeadLetterAge` | Age of oldest terminal event | Alert when operator review is overdue |

## Suggested alert policy

Thresholds must be set from the consuming capability's delivery SLO; do not hard-code one global threshold for every tenant.

- Alert when `readyToDispatch` and `oldestPendingAge` rise continuously across consecutive polling windows.
- Alert when `expiredLeases` remain non-zero across multiple lease periods.
- Page or open an operational incident when `deadLettered` becomes non-zero; severity depends on event type and downstream impact.
- Alert when `oldestDeadLetterAge` exceeds the agreed operator-review objective.
- Track retry rate, successful publication rate, publish latency, claim batch size and lease-loss exceptions at the dispatcher/broker adapter boundary. These runtime metrics require an exporter/telemetry adapter not included here.

Avoid tenant IDs, event IDs, aggregate IDs, payload values, exception messages and other unbounded identifiers as metric labels. Use tenant-scoped authorization for drill-down, and aggregate counters for fleet dashboards.

## First response: backlog growth

1. Confirm database availability, connection-pool saturation and migration/schema compatibility.
2. Check dispatcher liveness, worker count, claim batch size and broker connectivity.
3. Inspect whether events are ready, retry-waiting, or blocked by active leases.
4. Compare oldest pending age with publish latency and broker throttling.
5. Do not manually clear lease columns or update outbox rows outside the repository.
6. If workers died, allow leases to expire and verify that another worker reclaims the stable event IDs.

## First response: expired leases

1. Identify worker restarts, process pauses, deployment churn and broker calls exceeding lease duration.
2. Verify clock synchronization across application hosts and database.
3. Confirm lease duration exceeds normal publish latency with an appropriate safety margin.
4. Do not acknowledge an event after lease loss; the repository must reject stale worker transitions.
5. Expect at-least-once redelivery after lease expiry; broker consumers must deduplicate using the stable event ID.

## First response: dead-letter event

1. Use the tenant-authorized dead-letter inspection endpoint.
2. Review event type, aggregate reference, delivery attempt count, failure reason and downstream impact.
3. Confirm the underlying broker/consumer issue is corrected.
4. Replay only through the authorized reconciliation use case with a named operator and meaningful reason.
5. Verify a replay audit record exists and the same event ID is delivered again.
6. If the payload itself is invalid, do not mutate the immutable outbox row. Use a reviewed compensating/domain event or an explicit repair workflow.

## Replay safety

- The reconciliation authorizer must derive permissions from trusted identity and role context.
- A caller-supplied operator ID is audit metadata, not authentication.
- Replay is tenant-scoped and rejects published/non-dead-lettered events.
- Audit insertion and requeue occur in one database transaction.
- The original event ID and payload are retained. Consumers must be idempotent.
- Never bulk-replay all dead-letter events without reviewing event type, impact and the cause of failure.

## Recovery verification

After recovery, verify pending backlog and oldest pending age trend toward normal, expired leases stop accumulating, dead-letter review is complete, and downstream consumers have processed the stable event IDs. Record incident cause, affected tenant/capability scope, event IDs in the incident system (not metric labels), and any follow-up change.

## Remaining deployment work

A deployment must still provide broker publishing, transport authentication, migration management, trusted operator authorization, metrics export, alert routing, dashboards, and a concrete incident/on-call process.
