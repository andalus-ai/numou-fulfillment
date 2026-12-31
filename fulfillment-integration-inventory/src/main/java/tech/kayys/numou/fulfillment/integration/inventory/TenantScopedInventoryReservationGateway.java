package tech.kayys.numou.fulfillment.integration.inventory;

import tech.kayys.numou.fulfillment.application.InventoryReservationGateway;
import tech.kayys.numou.inventory.application.TenantScopedInventoryService;
import tech.kayys.numou.inventory.domain.inventory.InventoryCommandKey;
import tech.kayys.numou.inventory.domain.inventory.ItemId;
import tech.kayys.numou.inventory.domain.inventory.WarehouseId;
import tech.kayys.numou.inventory.domain.reservation.ReservationId;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Inventory adapter for Fulfillment reservation orchestration.
 *
 * <p>Inventory remains authoritative for availability, reservation lifecycle,
 * and stock mutations. This adapter only translates stable external references
 * and delegates through the tenant-scoped Inventory application API.</p>
 */
public final class TenantScopedInventoryReservationGateway implements InventoryReservationGateway {
    private static final String RESERVATION_SCOPE = "fulfillment:reservation";

    private final TenantScopedInventoryService inventory;

    public TenantScopedInventoryReservationGateway(TenantScopedInventoryService inventory) {
        this.inventory = Objects.requireNonNull(inventory, "Inventory service is required");
    }

    @Override
    public String reserve(String tenantId, String itemReference, String warehouseReference,
                          BigDecimal quantity, String uom, String sourceReference,
                          Instant expiresAt, String idempotencyKey) {
        var reservation = inventory.reserve(
                required(tenantId, "tenantId"),
                commandKey(idempotencyKey),
                ItemId.of(required(itemReference, "itemReference")),
                WarehouseId.of(required(warehouseReference, "warehouseReference")),
                Objects.requireNonNull(quantity, "quantity is required"),
                required(uom, "uom"),
                required(sourceReference, "sourceReference"),
                expiresAt
        );
        return reservation.id().value();
    }

    @Override
    public Optional<String> findReservationIdByCommandKey(String tenantId, String idempotencyKey) {
        return inventory.findReservationByCommandKey(
                        required(tenantId, "tenantId"),
                        commandKey(idempotencyKey))
                .map(reservation -> reservation.id().value());
    }

    @Override
    public void release(String tenantId, String reservationId, String idempotencyKey) {
        // The Inventory state transition is itself idempotent: repeated release
        // requests return the already released/expired reservation unchanged.
        // The gateway key remains part of the caller contract for correlation.
        required(idempotencyKey, "idempotencyKey");
        inventory.releaseReservationIfActive(
                required(tenantId, "tenantId"),
                ReservationId.of(required(reservationId, "reservationId"))
        );
    }

    private static InventoryCommandKey commandKey(String idempotencyKey) {
        return new InventoryCommandKey(RESERVATION_SCOPE, required(idempotencyKey, "idempotencyKey"));
    }

    private static String required(String value, String name) {
        Objects.requireNonNull(value, name + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return normalized;
    }
}
