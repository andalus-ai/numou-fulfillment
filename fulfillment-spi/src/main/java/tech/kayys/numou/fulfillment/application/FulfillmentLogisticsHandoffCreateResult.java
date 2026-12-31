package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import java.util.Objects;

public record FulfillmentLogisticsHandoffCreateResult(FulfillmentLogisticsHandoff handoff, boolean replayed) {
    public FulfillmentLogisticsHandoffCreateResult {
        Objects.requireNonNull(handoff, "handoff is required");
    }
}
