package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/** Typed schema-v1 Logistics event payload; shipment identity is assigned by Logistics. */
public record LogisticsShipmentEventPayload(
        String handoffRequestId,
        LogisticsShipmentEventType eventType,
        String logisticsShipmentId,
        String failureCode,
        Instant occurredAt) {
    public LogisticsShipmentEventPayload {
        handoffRequestId = requireText(handoffRequestId, "handoffRequestId");
        Objects.requireNonNull(eventType, "eventType is required");
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        if (eventType == LogisticsShipmentEventType.ACCEPTED
                || eventType == LogisticsShipmentEventType.IN_TRANSIT
                || eventType == LogisticsShipmentEventType.DELIVERED) {
            logisticsShipmentId = requireText(logisticsShipmentId, "logisticsShipmentId");
            if (failureCode != null) throw new IllegalArgumentException("failureCode is only valid for FAILED");
        } else {
            failureCode = requireText(failureCode, "failureCode");
        }
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
