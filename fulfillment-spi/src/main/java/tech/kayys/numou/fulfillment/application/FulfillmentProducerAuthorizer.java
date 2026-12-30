package tech.kayys.numou.fulfillment.application;

/** Authorizes an authenticated producer for a tenant-scoped source aggregate. */
public interface FulfillmentProducerAuthorizer {
    void assertMayPublish(AuthenticatedFulfillmentProducer producer, String sourceAggregateId);
}
