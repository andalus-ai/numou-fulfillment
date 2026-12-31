# Module Catalog

| Module | Responsibility | Must not own |
|---|---|---|
| `fulfillment-domain` | Fulfillment request identity, lifecycle and domain invariants | Commerce order, stock ledger, warehouse task, shipment or accounting records |
| `fulfillment-spi` | Persistence and external capability ports; command receipt, saga and outbox contracts | Concrete HTTP, database, broker or provider implementations |
| `fulfillment-application` | Use cases, allocation orchestration, reservation coordination and saga recovery | Direct database access, carrier execution or physical warehouse work |
| `fulfillment-persistence-jdbc` | PostgreSQL adapters for orders, handoffs, inbox/cursors, leased outbox dispatch and transactional outbox | Domain policy, tenant identity resolution, broker authentication or runtime composition |

## Dependency direction

```
fulfillment-application -> fulfillment-spi -> fulfillment-domain
fulfillment-application --------------------> fulfillment-domain
fulfillment-persistence-jdbc -> fulfillment-application + fulfillment-spi + fulfillment-domain
runtime (future) -> application + selected adapters
```

Domain must not depend on application, SPI, framework, persistence or sibling business capabilities.

## Ownership exclusions

- Inventory owns stock and reservation records.
- Warehouse owns physical warehouse execution.
- Logistics owns shipment and delivery lifecycle.
- Commerce/originating domain owns commercial orders and customer-facing promises.
- Finance owns financial settlement and accounting.
