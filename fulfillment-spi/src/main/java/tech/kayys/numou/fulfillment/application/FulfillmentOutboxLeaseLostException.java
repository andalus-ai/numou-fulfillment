package tech.kayys.numou.fulfillment.application;

/** Raised when a worker attempts to acknowledge or reschedule an event after losing its lease. */
public final class FulfillmentOutboxLeaseLostException extends RuntimeException {
    public FulfillmentOutboxLeaseLostException(String message) {
        super(message);
    }
}
