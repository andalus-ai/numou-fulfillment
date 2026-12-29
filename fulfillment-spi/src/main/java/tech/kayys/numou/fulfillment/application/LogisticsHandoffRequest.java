package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/**
 * Versioned request for Logistics to create/manage shipment execution.
 * Shipment identity and all shipment/delivery state remain Logistics-owned.
 */
public record LogisticsHandoffRequest(
        int contractVersion,
        String tenantId,
        String fulfillmentId,
        long fulfillmentVersion,
        String handoffRequestId,
        String originatingReference,
        String warehouseWorkReference,
        String correlationId,
        Instant requestedAt) {
    public LogisticsHandoffRequest {
        tenantId = requireText(tenantId, "tenantId");
        fulfillmentId = requireText(fulfillmentId, "fulfillmentId");
        handoffRequestId = requireText(handoffRequestId, "handoffRequestId");
        originatingReference = requireText(originatingReference, "originatingReference");
        warehouseWorkReference = requireText(warehouseWorkReference, "warehouseWorkReference");
        correlationId = requireText(correlationId, "correlationId");
        Objects.requireNonNull(requestedAt, "requestedAt is required");
        if (contractVersion != 1) throw new IllegalArgumentException("Unsupported LogisticsHandoffRequest contractVersion");
        if (fulfillmentVersion < 1) throw new IllegalArgumentException("fulfillmentVersion must be positive");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
