package tech.kayys.numou.fulfillment.application;

/** Authorization boundary for tenant-scoped operational health inspection. */
@FunctionalInterface
public interface FulfillmentOutboxHealthAuthorizer {
    void assertMayView(String tenantId, String principalId);
}
