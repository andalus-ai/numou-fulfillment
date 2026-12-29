package tech.kayys.numou.fulfillment.application;

import java.util.Objects;

public record FulfillmentExternalEventDecision(
        FulfillmentExternalEventDisposition disposition,
        long expectedSourceVersion,
        long receivedSourceVersion,
        String eventFingerprint) {
    public FulfillmentExternalEventDecision {
        Objects.requireNonNull(disposition, "disposition is required");
        Objects.requireNonNull(eventFingerprint, "eventFingerprint is required");
        if (expectedSourceVersion < 1) throw new IllegalArgumentException("expectedSourceVersion must be positive");
        if (receivedSourceVersion < 1) throw new IllegalArgumentException("receivedSourceVersion must be positive");
        if (eventFingerprint.length() != 64) throw new IllegalArgumentException("eventFingerprint must be SHA-256 hex");
    }

    public boolean shouldApply() {
        return disposition == FulfillmentExternalEventDisposition.APPLY;
    }
}
