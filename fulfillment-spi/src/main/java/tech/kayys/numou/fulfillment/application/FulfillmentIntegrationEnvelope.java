package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.Objects;

/**
 * Versioned, tenant-scoped integration envelope.
 * sourceAggregateVersion identifies the producer aggregate revision. sourceStreamId and
 * sourceStreamSequence identify the contiguous stream delivered to this consumer.
 * Payload is the producer's schema-versioned JSON document; adapters validate it before mapping.
 */
public record FulfillmentIntegrationEnvelope(
        String messageId,
        String tenantId,
        FulfillmentEventSource source,
        String eventType,
        int schemaVersion,
        String sourceAggregateId,
        long sourceAggregateVersion,
        String sourceStreamId,
        long sourceStreamSequence,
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
        sourceStreamId = requireText(sourceStreamId, "sourceStreamId");
        correlationId = requireText(correlationId, "correlationId");
        causationId = requireText(causationId, "causationId");
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        Objects.requireNonNull(payload, "payload is required");
        if (schemaVersion < 1) throw new IllegalArgumentException("schemaVersion must be positive");
        if (sourceAggregateVersion < 1) throw new IllegalArgumentException("sourceAggregateVersion must be positive");
        if (sourceStreamSequence < 1) throw new IllegalArgumentException("sourceStreamSequence must be positive");
        String requiredPrefix = source == FulfillmentEventSource.WAREHOUSE ? "warehouse." : "logistics.";
        if (!eventType.startsWith(requiredPrefix)) {
            throw new IllegalArgumentException("eventType must use the authoritative source namespace " + requiredPrefix);
        }
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
