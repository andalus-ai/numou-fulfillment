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
