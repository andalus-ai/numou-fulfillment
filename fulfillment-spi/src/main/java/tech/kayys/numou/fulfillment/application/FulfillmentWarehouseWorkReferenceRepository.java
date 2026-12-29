package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.util.Optional;

/** Resolves a Warehouse-owned work reference to its originating Fulfillment order. */
public interface FulfillmentWarehouseWorkReferenceRepository {
    Optional<FulfillmentOrderId> findFulfillmentOrderId(String tenantId, String warehouseWorkReference);
}
