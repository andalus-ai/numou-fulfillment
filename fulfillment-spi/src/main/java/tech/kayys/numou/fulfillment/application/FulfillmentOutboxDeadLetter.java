package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/** Read-only operational view of a dead-lettered outbox event. */
public record FulfillmentOutboxDeadLetter(
        String eventId, String tenantId, String aggregateId, long aggregateVersion,
        String eventType, String payload, Instant occurredAt, Instant deadLetteredAt,
        String reason, int deliveryAttempts) {
    public FulfillmentOutboxDeadLetter {
        eventId = required(eventId, "eventId");
        tenantId = required(tenantId, "tenantId");
        aggregateId = required(aggregateId, "aggregateId");
        eventType = required(eventType, "eventType");
        Objects.requireNonNull(payload, "payload is required");
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        Objects.requireNonNull(deadLetteredAt, "deadLetteredAt is required");
        reason = required(reason, "reason");
        if (aggregateVersion < 1 || deliveryAttempts < 1)
            throw new IllegalArgumentException("aggregateVersion and deliveryAttempts must be positive");
    }
    private static String required(String value, String name) {
        Objects.requireNonNull(value, name + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(name + " must not be blank");
        return normalized;
    }
}
