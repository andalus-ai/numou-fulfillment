package tech.kayys.numou.fulfillment.application;

import java.util.Objects;

/** Last successfully applied source revision for one tenant/source aggregate stream. */
public record FulfillmentExternalEventCursor(
        String tenantId,
        FulfillmentEventSource source,
        String sourceAggregateId,
        long lastAppliedVersion,
        String lastMessageId,
        String lastFingerprint) {

    public FulfillmentExternalEventCursor {
        tenantId = requireText(tenantId, "tenantId");
        Objects.requireNonNull(source, "source is required");
        sourceAggregateId = requireText(sourceAggregateId, "sourceAggregateId");
        lastMessageId = requireText(lastMessageId, "lastMessageId");
        lastFingerprint = requireText(lastFingerprint, "lastFingerprint");
        if (lastAppliedVersion < 1) throw new IllegalArgumentException("lastAppliedVersion must be positive");
        if (lastFingerprint.length() != 64) throw new IllegalArgumentException("lastFingerprint must be SHA-256 hex");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
