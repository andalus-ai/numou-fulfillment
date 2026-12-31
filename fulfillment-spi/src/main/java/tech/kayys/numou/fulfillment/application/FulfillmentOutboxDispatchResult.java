package tech.kayys.numou.fulfillment.application;

/** Summary of one bounded outbox dispatch pass. */
public record FulfillmentOutboxDispatchResult(
        int claimed,
        int published,
        int scheduledForRetry,
        int deadLettered) {
    public FulfillmentOutboxDispatchResult {
        if (claimed < 0 || published < 0 || scheduledForRetry < 0 || deadLettered < 0)
            throw new IllegalArgumentException("Dispatch counters cannot be negative");
        if (published + scheduledForRetry + deadLettered > claimed)
            throw new IllegalArgumentException("Dispatch outcomes cannot exceed claimed messages");
    }
}
