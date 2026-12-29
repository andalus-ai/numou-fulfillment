package tech.kayys.numou.fulfillment.application;

import java.math.BigDecimal;
import java.util.Objects;

/** Fulfillment-side instruction for one neutral item line; Warehouse owns execution. */
public record WarehouseWorkLine(
        String fulfillmentLineId,
        String itemReference,
        BigDecimal quantity,
        String uom) {
    public WarehouseWorkLine {
        fulfillmentLineId = requireText(fulfillmentLineId, "fulfillmentLineId");
        itemReference = requireText(itemReference, "itemReference");
        uom = requireText(uom, "uom");
        Objects.requireNonNull(quantity, "quantity is required");
        if (quantity.signum() <= 0) throw new IllegalArgumentException("quantity must be positive");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
