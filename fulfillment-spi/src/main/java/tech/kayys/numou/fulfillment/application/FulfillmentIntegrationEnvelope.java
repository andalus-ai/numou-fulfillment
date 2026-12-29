package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/**
 * Versioned, tenant-scoped integration envelope.
 * Payload is the producer's schema-versioned JSON document; adapters must validate it
 * against the eventType/schemaVersion contract before mapping it into application commands.
 */
public record FulfillmentIntegrationEnvelope(
        String messageId,
        String tenantId,
        FulfillmentEventSource source,
        String eventType,
        int schemaVersion,
        String sourceAggregateId,
        long sourceAggregateVersion,
        String correlationId,
        String causationId,
        Instant occurredAt,
        String payload) {

    public FulfillmentIntegrationEnvelope {
        messageId = requireText(messageId, "messageId");
        tenantId = requireText(tenantId, "tenantId");
        Objects.requireNonNull(source, "source is required");
        eventType = requireText(eventType, "eventType");
        sourceAggregateId = requireText(sourceAggregateId, "sourceAggregateId");
        correlationId = requireText(correlationId, "correlationId");
        causationId = requireText(causationId, "causationId");
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        Objects.requireNonNull(payload, "payload is required");
        if (schemaVersion < 1) throw new IllegalArgumentException("schemaVersion must be positive");
        if (sourceAggregateVersion < 1) throw new IllegalArgumentException("sourceAggregateVersion must be positive");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
