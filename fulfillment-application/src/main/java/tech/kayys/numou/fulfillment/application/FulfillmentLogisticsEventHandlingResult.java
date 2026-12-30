package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import java.util.Objects;
import java.util.Optional;

/** Logistics event outcome with the handoff projection when a transition was committed. */
public record FulfillmentLogisticsEventHandlingResult(
        FulfillmentExternalEventDisposition disposition,
        Optional<FulfillmentLogisticsHandoff> handoff,
        long expectedSourceSequence) {
    public FulfillmentLogisticsEventHandlingResult {
        Objects.requireNonNull(disposition, "disposition is required");
        Objects.requireNonNull(handoff, "handoff is required");
        if (expectedSourceSequence < 1) throw new IllegalArgumentException("expectedSourceSequence must be positive");
    }

    public boolean acknowledge() {
        return disposition == FulfillmentExternalEventDisposition.APPLY
                || disposition == FulfillmentExternalEventDisposition.DUPLICATE
                || disposition == FulfillmentExternalEventDisposition.STALE;
    }

    public boolean retry() { return disposition == FulfillmentExternalEventDisposition.GAP; }

    public boolean quarantine() { return disposition == FulfillmentExternalEventDisposition.CONFLICT; }
}
