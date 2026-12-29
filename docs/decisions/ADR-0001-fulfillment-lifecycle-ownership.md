# ADR-0001: Fulfillment lifecycle ownership boundaries

- Status: Accepted for the standalone extraction
- Date: 2026-12-29

## Context

The extracted implementation preserves the former Supply Chain fulfillment aggregate and application API. That model includes allocation, picking, packing, staging, shipment handoff, shipped and delivered states. Keeping this behavior during repository extraction avoids an unsafe, implicit breaking change, but it also risks turning Fulfillment into a second source of truth for Warehouse and Logistics.

A standalone repository needs explicit ownership before production persistence, adapters or external consumers are introduced.

## Decision

Fulfillment is the coordination context for satisfying a demand request. It owns:

- The fulfillment request identity and originating-domain reference.
- Requested line quantities and neutral item references.
- Allocation intent and allocation coordination outcomes, including partial allocation and backorder coordination.
- References to Inventory reservations, Warehouse work, and Logistics shipments, without owning those records.
- Fulfillment-level coordination state, cancellation/rejection decisions within its authority, and the durable workflow/outbox history needed to coordinate other capabilities.

Other capabilities remain authoritative:

| Concern | Authority | Fulfillment relationship |
|---|---|---|
| Stock on hand, reservations, reservation expiry/release | Inventory | Requests and references reservations; never writes inventory state directly |
| Warehouse locations, receiving, putaway, pick/pack tasks, staging and dispatch execution | Warehouse | Issues/coordinates work and stores external work references or read-only progress projections |
| Shipment, carrier assignment, transport, delivery attempts and proof of delivery | Logistics | Requests handoff and stores shipment references/status projections only |
| Commercial order, customer promise, price and demand amendments | Originating domain (e.g. Commerce) | Consumes a versioned demand request; does not redefine commercial truth |
| Financial recognition, invoicing, settlement and accounting entries | Finance | Publishes fulfillment facts; does not calculate or own financial postings |

## Compatibility and migration

The current aggregate's picked/packed quantities and shipment/delivery statuses are retained temporarily because they were migrated from the source implementation. They are compatibility projections, not authoritative records.

Before the first production release:

1. Introduce explicit versioned Warehouse work and Logistics handoff contracts.
2. Make commands such as pick/pack and shipment/delivery confirmations originate from the authoritative capability integration, not user-facing Fulfillment commands.
3. Persist external task/shipment identifiers and source event versions so duplicate and out-of-order events can be handled deterministically.
4. Replace aggregate-owned physical execution quantities/statuses with external references and read-only projections (or a separately versioned projection model).
5. Provide a compatibility/deprecation window and migration for existing consumers before removing legacy APIs or fields.

No legacy field or method is removed as part of this decision alone.

## Required invariants

- Fulfillment must not create, release, or mutate Inventory reservation records except through the Inventory port.
- Fulfillment must not directly mutate Warehouse task execution or Logistics shipment records.
- External events are tenant-scoped, idempotent, versioned and checked against the expected external aggregate/reference.
- Duplicate events are harmless; stale or conflicting events are rejected or quarantined for reconciliation.
- Cross-context coordination uses durable saga/outbox patterns, not distributed transactions.
- Cancellation after an irreversible warehouse or logistics action requires an explicit compensation/exception workflow; it is not a blind status change.

## Consequences

- The existing implementation remains behavior-compatible during extraction.
- Production adapters are gated on the contracts and migration above.
- Warehouse and Logistics can evolve independently without Fulfillment becoming their master record.
- M1 must include lifecycle contract tests and migration coverage, not only aggregate unit tests.
