package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/** Immutable event selected from the durable outbox for at-least-once publication. */
public record FulfillmentOutboxMessage(
        String eventId,
        String tenantId,
        String aggregateId,
        long aggregateVersion,
        String eventType,
        String payload,
        Instant occurredAt,
        int deliveryAttempt) {
    public FulfillmentOutboxMessage {
        eventId = requireText(eventId, "eventId");
        tenantId = requireText(tenantId, "tenantId");
        aggregateId = requireText(aggregateId, "aggregateId");
        eventType = requireText(eventType, "eventType");
        Objects.requireNonNull(payload, "payload is required");
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        if (aggregateVersion < 1) throw new IllegalArgumentException("aggregateVersion must be positive");
        if (deliveryAttempt < 1) throw new IllegalArgumentException("deliveryAttempt must be positive");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
