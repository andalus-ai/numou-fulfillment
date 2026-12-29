package tech.kayys.numou.fulfillment.application;

import java.util.Objects;

/** Identity established by a trusted transport adapter after credential verification. */
public record AuthenticatedFulfillmentProducer(String tenantId, FulfillmentEventSource source, String principalId) {
    public AuthenticatedFulfillmentProducer {
        tenantId = requireText(tenantId, "tenantId");
        Objects.requireNonNull(source, "source is required");
        principalId = requireText(principalId, "principalId");
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
