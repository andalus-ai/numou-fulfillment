# Architecture

## Bounded context

Fulfillment coordinates demand satisfaction. It accepts a fulfillment request from an originating business capability, selects/coordinates sources, requests reservations from Inventory, coordinates physical work with Warehouse, and requests transport handover through Logistics.

The originating domain remains authoritative for the commercial or operational demand. Fulfillment stores stable external references and its own coordination state only.

## Hexagonal structure

- Domain: pure business model and invariants.
- Application: use cases and orchestration.
- SPI: outbound ports and versioned integration contracts.
- Adapters: concrete persistence, messaging and remote capability implementations (introduced only with real implementations).
- Runtime: composition and deployment profile (introduced when a runnable application is required).

## Reliability

- Tenant scope is explicit at every application and persistence boundary.
- Commands use stable tenant-scoped idempotency keys and request fingerprints.
- Aggregate writes use optimistic concurrency.
- Aggregate state, command receipt and outbox events commit atomically in one local transaction.
- Cross-context workflows use durable saga progress, immutable workflow inputs, idempotent operations, compensations and bounded tenant-scoped recovery scans; no distributed database transaction is assumed.
- Events are versioned, tenant-scoped and safe for at-least-once delivery.

## Lifecycle boundary warning

The migrated aggregate currently contains picked/packed quantity progress and shipment/handoff statuses. These are useful legacy orchestration projections but must not turn Fulfillment into the authority for physical Warehouse tasks or Logistics shipment records. A follow-up domain refinement must make those ownership relationships explicit and ensure physical execution confirmations arrive through Warehouse/Logistics contracts.


## Cross-capability contracts

### Warehouse work request

`WarehouseWorkRequest` is a versioned instruction from Fulfillment to Warehouse. It carries tenant, fulfillment identity/revision, a stable work-request identity, originating reference, correlation ID and requested line quantities. It does not create a Warehouse task, move stock, or claim that picking/packing has occurred. Warehouse remains authoritative for task identity, physical execution, locations, scans, quantities actually processed and dispatch readiness.

### Logistics handoff request

`LogisticsHandoffRequest` asks Logistics to establish shipment execution after the required Warehouse work is ready. It carries a stable handoff request identity and Warehouse work reference. Logistics assigns and owns shipment identity, carrier, tracking, delivery attempts and proof of delivery. Fulfillment must not mint a Logistics shipment ID or advance shipment lifecycle from a local command.

### Inbound progress envelope

Warehouse and Logistics progress messages use `FulfillmentIntegrationEnvelope` with:
- globally unique message ID within a tenant;
- tenant and authoritative source capability;
- event type and schema version;
- source aggregate identity/revision plus a named consumer-stream identity and contiguous stream sequence (these are deliberately separate);
- correlation and causation IDs;
- occurrence timestamp and opaque schema-versioned payload.

The payload is validated against its event type/schema version before mapping to a Fulfillment projection update. Do not deserialize unknown versions into a permissive fallback.

### Ordering and idempotency

`FulfillmentExternalEventSequencer` is a pure policy:
- `APPLY`: exactly the next sequence in the named delivery stream;
- `DUPLICATE`: same latest stream sequence, message ID and content fingerprint;
- `STALE`: stream sequence older than the current cursor;
- `GAP`: missing delivery-stream sequence(s); defer and retry/reconcile rather than skipping;
- `CONFLICT`: same sequence with different content, tenant/source/aggregate/stream identity mismatch, or an event type outside its source namespace.

Each named stream starts at sequence 1. Source aggregate revisions are provenance only and may skip between delivered events. Producers that cannot provide a contiguous consumer stream must publish a snapshot/bootstrap contract before incremental events are accepted. The stream identity is part of the cursor key so independent event streams for one source aggregate cannot interfere with each other.

The `FulfillmentExternalEventRepository` port requires one atomic transaction for aggregate projection update, delivery-stream cursor advance, tenant-scoped message deduplication, command receipt and outbox append. Persisting a cursor separately from the projection is forbidden: a crash between those writes would lose or double-apply progress. The port is a contract only; no production adapter is claimed by this extraction step.

### Security and trust

The transport adapter must authenticate the producer and authorize its source capability for the tenant and source aggregate. Envelope fields are not proof of identity or authorization. Tenant identity must be derived/verified from the authenticated transport context and compared with the envelope before invoking application logic.


## Authenticated Warehouse progress handling

The application layer accepts a typed Warehouse progress payload only alongside an authenticated producer identity supplied by a trusted transport adapter. It verifies that the authenticated tenant and source match the envelope, asks the `FulfillmentProducerAuthorizer` port to authorize the principal for the source aggregate, and requires the source aggregate identity to match the Warehouse work reference in the payload.

The handler resolves that work reference through `FulfillmentWarehouseWorkReferenceRepository`; it does not trust a Fulfillment order ID supplied by Warehouse. Schema-v1 event names are matched to the typed progress kind before the compatibility projection is changed. Supported progress kinds are picked, packed and staged. The resulting aggregate candidate, event cursor, message deduplication, command receipt and outbox must be committed through `FulfillmentExternalEventRepository.commitExternalEvent` as one durable transaction.

The current implementation supplies application policy and SPI contracts, not a production authentication or persistence adapter. An adapter must derive `AuthenticatedFulfillmentProducer` from verified credentials, never directly deserialize it from an untrusted message body. The work-reference mapping must be created transactionally when the outbound Warehouse work request is accepted/issued.


## Logistics handoff identity and shipment projection

Fulfillment and Logistics use different identities and own different lifecycles:

- `handoffRequestId` is generated and owned by Fulfillment. It identifies the coordination request and remains stable across retries through the command receipt.
- `logisticsShipmentId` is assigned and owned by Logistics. Fulfillment must not generate it, infer it from the handoff ID, or accept a caller-supplied shipment identity when creating the request.
- `FulfillmentLogisticsHandoff` is a separate coordination aggregate keyed by tenant and handoff request ID. It records the Warehouse work reference, Logistics-assigned shipment reference after acceptance, projected lifecycle and source version.
- `FulfillmentLogisticsHandoffService` creates the handoff only after the order reaches the Warehouse-staged state and verifies that the Warehouse work reference maps to that same tenant/order.
- `FulfillmentLogisticsHandoffRepository` must atomically persist the handoff record, command receipt and `fulfillment.logistics-handoff-requested.v1` outbox event.
- Authenticated Logistics events are processed by `FulfillmentLogisticsShipmentEventHandler`. The handler authorizes the producer, validates event/schema identity, sequences the named source stream and commits the handoff projection with cursor, deduplication, receipt and outbox through `FulfillmentLogisticsEventRepository` atomically.

The handoff projection is not a copy of the Logistics shipment aggregate. It stores only the coordination state Fulfillment needs. Carrier, tracking, route, delivery attempts, proof-of-delivery evidence and shipment operational history remain in Logistics.

### Legacy compatibility

The original `FulfillmentOrder.shipmentReference`, `HANDOFF_REQUESTED`, `SHIPPED` and `DELIVERED` transitions remain for existing callers and migrated data. The old application commands/domain transitions are deprecated for new integrations but are not removed or reinterpreted in this change. Consumers must migrate to the separate handoff contract and projection before a later version can remove legacy fields. Existing persisted shipment references must not be automatically reclassified as Logistics IDs without provenance review.


## PostgreSQL persistence boundary

The optional `fulfillment-persistence-jdbc` module is an outbound adapter. It depends on application/SPI and domain contracts; domain and application remain persistence-neutral. PostgreSQL schema changes are versioned under `src/main/resources/db/migration`.

Implemented adapters:
- `JdbcFulfillmentRepository` atomically stores the order snapshot, tenant-scoped command receipt and outbox events.
- `JdbcFulfillmentLogisticsHandoffRepository` atomically stores the Fulfillment-owned handoff projection, create receipt and Logistics handoff request outbox event. The database enforces tenant/order ownership and unique Logistics shipment identity per tenant.
- `JdbcFulfillmentExternalEventRepository` atomically commits Warehouse-driven order projection, inbox message, source-stream cursor, command receipt and an internal state-change outbox event.
- `JdbcFulfillmentLogisticsEventRepository` atomically commits Logistics-driven handoff projection, inbox message, source-stream cursor, command receipt and an internal state-change outbox event.
- `JdbcFulfillmentEventStore` centralizes shared inbox/cursor/outbox SQL and stream-scoped advisory transaction locks.

The inbound event adapters lock the named stream, verify the observed cursor and contiguous next sequence, compare message fingerprints, use aggregate optimistic concurrency, and commit all projection/inbox/cursor/receipt/outbox records in one transaction. An exact retry returns the stored result. A conflicting reuse or stale expected cursor is rejected rather than advancing the cursor independently.

PostgreSQL Testcontainers tests cover handoff atomicity/rollback, command replay, tenant isolation and Warehouse/Logistics projection commits. These tests still require successful CI execution before being treated as verified.

The application-level `FulfillmentOutboxDispatcher` publishes outside database transactions using stable event IDs for at-least-once delivery. `JdbcFulfillmentOutboxRepository` claims bounded batches with PostgreSQL `FOR UPDATE SKIP LOCKED`, increments delivery attempts, and assigns expiring worker leases. Acknowledgement, retry scheduling and dead-letter transitions require the current unexpired lease owner. Retry eligibility is represented by `next_attempt_at`, separately from `claim_until`, and the dispatcher applies capped exponential backoff before moving exhausted events to a terminal dead-letter state. An interrupted publisher leaves the lease to expire and be reclaimed rather than incorrectly acknowledging an unknown outcome.

Audited dead-letter inspection/replay is implemented as a separate privileged workflow. Operational metrics/alerts, a concrete broker publisher, transport authentication implementation and runtime/DataSource composition remain outstanding. This JDBC module must not be described as a complete production runtime.


## Outbox dead-letter reconciliation

The dispatcher uses at-least-once delivery and moves exhausted events into a terminal dead-letter state. Dead-letter inspection and replay are separate privileged application use cases:

- `FulfillmentOutboxReconciliationService` validates the tenant, event, operator identity and replay explanation, then delegates authorization to `FulfillmentOutboxReconciliationAuthorizer`.
- The authorizer must validate the operator against trusted deployment identity and role context; a caller-supplied operator string is not proof of identity.
- `JdbcFulfillmentOutboxReconciliationRepository` scopes every query and state transition by tenant and event ID.
- Replay takes a transaction-scoped advisory lock, locks the dead-letter row, writes an immutable replay audit record, then clears dead-letter/lease state and makes the original event ID immediately dispatchable in the same transaction.
- The audit preserves the previous dead-letter timestamp, reason and delivery-attempt count alongside operator, explanation and replay timestamp.
- The original event ID and payload are retained so downstream idempotency remains effective. A fresh delivery-attempt budget is granted only after the replay audit is committed.
- Already published events and events not currently dead-lettered cannot be replayed.

This workflow does not silently rewrite event payloads or create a replacement event. Correcting a poison payload requires a separately reviewed compensating/domain event, not mutation of the immutable outbox record.


## Allocation saga persistence and recovery

`FulfillmentAllocationSaga` stores only Fulfillment's coordination progress: workflow identity, originating order, warehouse reference, reservation expiry, a SHA-256 fingerprint of the sorted requested line inputs, status/version and the Inventory reservation IDs observed for each order line. It does not own reservation status, stock balances or stock movements.

`JdbcFulfillmentAllocationSagaRepository` persists the saga and append-only reservation references in PostgreSQL. Tenant/workflow is unique; a partial unique index prevents more than one non-terminal allocation saga for a tenant/order. State changes use optimistic versions and persist status plus newly observed reservation IDs atomically.

Recovery workers use the tenant-scoped, bounded `findRecoverable` scan and call the allocation coordinator again with the persisted workflow inputs. Stable reserve/release/allocation command keys make retries safe only when the Inventory adapter enforces idempotency and supports lookup by command key. A crash after remote reservation but before recording its ID is an uncertain outcome to reconcile, not permission to create another reservation.

This is at-least-once saga orchestration. Scheduling, trusted tenant context, monitoring and operational ownership belong to deployment composition.
