package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;

import java.util.Objects;
import java.util.Optional;

/** Outcome returned to an inbound transport adapter for ack, retry or quarantine policy. */
public record FulfillmentExternalEventHandlingResult(
        FulfillmentExternalEventDisposition disposition,
        Optional<FulfillmentOrder> order,
        long expectedSourceSequence) {
    public FulfillmentExternalEventHandlingResult {
        Objects.requireNonNull(disposition, "disposition is required");
        Objects.requireNonNull(order, "order is required");
        if (expectedSourceSequence < 1) throw new IllegalArgumentException("expectedSourceSequence must be positive");
    }

    public boolean acknowledge() {
        return disposition == FulfillmentExternalEventDisposition.APPLY
                || disposition == FulfillmentExternalEventDisposition.DUPLICATE
                || disposition == FulfillmentExternalEventDisposition.STALE;
    }

    public boolean retry() {
        return disposition == FulfillmentExternalEventDisposition.GAP;
    }

    public boolean quarantine() {
        return disposition == FulfillmentExternalEventDisposition.CONFLICT;
    }
}
