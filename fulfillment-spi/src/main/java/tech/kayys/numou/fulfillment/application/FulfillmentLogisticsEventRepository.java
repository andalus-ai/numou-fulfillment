package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.util.Optional;

/**
 * Atomic persistence boundary for Logistics events.
 *
 * <p>Implementations must commit the handoff projection, source-stream cursor,
 * tenant-scoped message deduplication, command receipt and outbox append in one
 * transaction. A cursor must never advance independently of the projection.</p>
 */
public interface FulfillmentLogisticsEventRepository {
    Optional<FulfillmentLogisticsHandoff> findHandoff(String tenantId, String handoffRequestId);

    Optional<FulfillmentExternalEventCursor> findCursor(
            String tenantId, FulfillmentEventSource source, String sourceAggregateId, String sourceStreamId);

    FulfillmentLogisticsEventCommitResult commitLogisticsEvent(
            String tenantId,
            FulfillmentLogisticsHandoff candidate,
            long expectedHandoffVersion,
            FulfillmentCommandKey commandKey,
            String eventFingerprint,
            FulfillmentIntegrationEnvelope envelope,
            long expectedSourceSequence);
}
