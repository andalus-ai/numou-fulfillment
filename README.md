# Numou Fulfillment

Numou Fulfillment is an industry-neutral capability for coordinating the work required to satisfy a demand.

It can be composed by Commerce, Retail, Manufacturing, Construction, F&B, Healthcare, internal operations and other business applications. It is deployment-neutral: the same domain and application logic should work in a modular monolith or a separately deployed service.

## Ownership

| Concern | Owner |
|---|---|
| Commercial order, checkout, pricing and customer promise | Commerce or originating business domain |
| Fulfillment request, source selection, allocation orchestration, partial fulfillment and backorder coordination | Fulfillment |
| Stock balance, availability, reservation identity and reservation lifecycle | Inventory |
| Physical receiving, putaway, location, picking, packing, staging and dispatch tasks | Warehouse |
| Shipment, carrier, route, transport status and proof of delivery | Logistics |
| Payables, refunds, accounting entries and financial settlement | Finance |

Fulfillment coordinates other capabilities through public contracts. It must not become a second source of truth for their records.

## Modules

- `fulfillment-domain`: fulfillment request aggregate and domain invariants.
- `fulfillment-spi`: outbound ports and integration contracts.
- `fulfillment-application`: use cases, allocation coordination and saga orchestration.
- `fulfillment-persistence-jdbc`: PostgreSQL order, handoff, external-event, allocation-saga and outbox persistence adapters with transactional inbox/outbox semantics.

Concrete adapters and runtime composition are added only when implemented and tested; no empty adapter modules are created.

## Build

Requires the supported Numou Core parent artifact and Java version configured by that parent.

```bash
mvn -B verify
```

## Extraction status

This repository is the standalone target for the existing implementation extracted from `numou-supply-chain/fulfillment`. The initial migration preserves the existing domain/application code and establishes the SPI boundary. PostgreSQL persistence adapters now cover orders, Logistics handoffs and authenticated Warehouse/Logistics event projections with transactional inbox/outbox commits. It is not yet a complete production runtime: broker-specific publisher adapters, runtime recovery-worker scheduling, transport authentication integration, deployment wiring, metrics/alerting and operational operations remain deployment follow-up work.

The original Supply Chain copy must remain until this repository builds independently, consumers migrate to its published contracts/artifacts, and the source removal is reviewed separately.
