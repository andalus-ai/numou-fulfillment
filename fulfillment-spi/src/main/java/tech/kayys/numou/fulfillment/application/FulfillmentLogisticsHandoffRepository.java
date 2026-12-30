package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import java.util.Optional;

/** Persists handoff coordination identity independently from Logistics shipment identity. */
public interface FulfillmentLogisticsHandoffRepository {
    Optional<FulfillmentLogisticsHandoff> find(String tenantId, String handoffRequestId);

    /**
     * Atomically creates the handoff projection and outbound Logistics request event.
     * Enforce a unique (tenant_id, handoff_request_id) and (tenant_id, command_key).
     * An exact command replay returns the original handoff; a changed fingerprint conflicts.
     */
    FulfillmentLogisticsHandoffCreateResult create(
            FulfillmentLogisticsHandoff handoff,
            FulfillmentCommandKey commandKey,
            String requestFingerprint,
            FulfillmentOutboxEvent outboxEvent);
}
