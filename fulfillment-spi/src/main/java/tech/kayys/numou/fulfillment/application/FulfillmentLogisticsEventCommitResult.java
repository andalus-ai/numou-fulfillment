package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import java.util.Objects;

/** Result of the atomic Logistics event/projection commit. */
public record FulfillmentLogisticsEventCommitResult(FulfillmentLogisticsHandoff handoff, boolean replayed) {
    public FulfillmentLogisticsEventCommitResult {
        Objects.requireNonNull(handoff, "handoff is required");
    }
}
