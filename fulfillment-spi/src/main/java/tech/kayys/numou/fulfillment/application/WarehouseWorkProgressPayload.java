package tech.kayys.numou.fulfillment.application;

import java.math.BigDecimal;
import java.util.Objects;

/** Typed schema-v1 payload after strict event-type/schema validation by the transport adapter. */
public record WarehouseWorkProgressPayload(
        String warehouseWorkReference,
        WarehouseWorkProgressType progressType,
        String fulfillmentLineId,
        BigDecimal quantity) {
    public WarehouseWorkProgressPayload {
        warehouseWorkReference = requireText(warehouseWorkReference, "warehouseWorkReference");
        Objects.requireNonNull(progressType, "progressType is required");
        if (progressType == WarehouseWorkProgressType.STAGED) {
            if (fulfillmentLineId != null || quantity != null) {
                throw new IllegalArgumentException("STAGED progress must not contain line quantity");
            }
        } else {
            fulfillmentLineId = requireText(fulfillmentLineId, "fulfillmentLineId");
            Objects.requireNonNull(quantity, "quantity is required");
            if (quantity.signum() <= 0) throw new IllegalArgumentException("quantity must be positive");
        }
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
