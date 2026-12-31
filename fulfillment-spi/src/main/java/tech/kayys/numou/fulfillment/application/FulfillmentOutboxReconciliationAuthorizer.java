package tech.kayys.numou.fulfillment.application;

/** Authorization boundary for privileged outbox dead-letter operations. */
@FunctionalInterface
public interface FulfillmentOutboxReconciliationAuthorizer {
    void assertMayReplay(String tenantId, String operatorId, String eventId);
}
