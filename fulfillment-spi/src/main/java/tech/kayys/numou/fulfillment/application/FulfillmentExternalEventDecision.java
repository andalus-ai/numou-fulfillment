package tech.kayys.numou.fulfillment.application;

import java.util.Objects;

public record FulfillmentExternalEventDecision(
        FulfillmentExternalEventDisposition disposition,
        long expectedSourceSequence,
        long receivedSourceSequence,
        String eventFingerprint) {
    public FulfillmentExternalEventDecision {
        Objects.requireNonNull(disposition, "disposition is required");
        Objects.requireNonNull(eventFingerprint, "eventFingerprint is required");
        if (expectedSourceSequence < 1) throw new IllegalArgumentException("expectedSourceSequence must be positive");
        if (receivedSourceSequence < 1) throw new IllegalArgumentException("receivedSourceSequence must be positive");
        if (eventFingerprint.length() != 64) throw new IllegalArgumentException("eventFingerprint must be SHA-256 hex");
    }

    public boolean shouldApply() {
        return disposition == FulfillmentExternalEventDisposition.APPLY;
    }
}
