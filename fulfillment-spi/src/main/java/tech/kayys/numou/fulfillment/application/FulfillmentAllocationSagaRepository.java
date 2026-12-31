package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Durable saga store with tenant/workflow uniqueness and optimistic version checks. */
public interface FulfillmentAllocationSagaRepository {
    FulfillmentAllocationSaga beginOrLoad(String tenantId, String workflowKey, String orderId,
                                          String warehouseReference, String requestFingerprint, Instant reservationExpiresAt);
    Optional<FulfillmentAllocationSaga> find(String tenantId, String workflowKey);
    List<FulfillmentAllocationSaga> findRecoverable(String tenantId, Instant updatedBefore, int limit);
    FulfillmentAllocationSaga save(FulfillmentAllocationSaga candidate, long expectedVersion);
}
