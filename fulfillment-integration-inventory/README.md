# Fulfillment–Inventory integration

This module implements the Fulfillment-owned `InventoryReservationGateway` port.

- Uses `TenantScopedInventoryService` only; no direct persistence or stock mutation.
- Keeps item, warehouse, and reservation references opaque at the Fulfillment boundary.
- Uses the same stable `fulfillment:reservation` command scope for reserve and command recovery.
- Delegates reservation availability and idempotency to Inventory.
- Delegates release to Inventory's tenant-scoped idempotent release command, which binds the release key to one reservation and persists the receipt with the state transition.

The module is optional for deployments that provide another Inventory adapter. It is deliberately separate from Fulfillment domain and application modules.
