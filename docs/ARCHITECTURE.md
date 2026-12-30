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
- Cross-context workflows use durable saga progress, idempotent operations, compensations and reconciliation; no distributed database transaction is assumed.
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


## Inventory reservation adapter

`fulfillment-integration-inventory` is the concrete anti-corruption adapter for the `InventoryReservationGateway` port. It depends on Inventory's tenant-scoped application facade and maps opaque item, warehouse, and reservation references at the boundary. Fulfillment never writes stock movements, calculates availability, or owns reservation state.

Reservation commands use a stable Inventory command key with the `fulfillment:reservation` scope; Inventory adds tenant scope internally and enforces payload-bound idempotency. Recovery uses the same command key. Release delegates to Inventory's tenant-checked `releaseReservationIfActive` transition, which is safe to repeat for an already released or expired reservation. The gateway's release idempotency key is required for caller correlation but is not represented as a separate durable Inventory command receipt.

This module is an integration adapter, not a dependency of Fulfillment domain/application core. Keep Inventory dependencies out of the core reactor modules.
