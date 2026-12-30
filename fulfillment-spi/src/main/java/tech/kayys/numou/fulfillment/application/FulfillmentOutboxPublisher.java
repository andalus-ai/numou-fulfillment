package tech.kayys.numou.fulfillment.application;

/**
 * Transport adapter for publishing durable Fulfillment outbox messages.
 * Implementations must use eventId as the idempotency key because publication
 * can be repeated after a process/acknowledgement failure.
 */
@FunctionalInterface
public interface FulfillmentOutboxPublisher {
    void publish(FulfillmentOutboxMessage message) throws Exception;
}
