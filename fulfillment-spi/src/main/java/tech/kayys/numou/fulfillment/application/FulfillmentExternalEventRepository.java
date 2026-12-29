package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.util.Optional;

/**
 * Persistence port for external progress inbox/cursors.
 *
 * Implementations must make aggregate projection update, stream cursor advance,
 * message-id deduplication, command receipt and outbox append one atomic transaction.
 * A JVM lock or a separate cursor commit is not sufficient. The delivered stream sequence
 * must advance from expectedSourceSequence to envelope.sourceStreamSequence exactly once.
 */
public interface FulfillmentExternalEventRepository {
    Optional<FulfillmentExternalEventCursor> findCursor(
            String tenantId, FulfillmentEventSource source, String sourceAggregateId, String sourceStreamId);

    /**
     * Atomically applies the already-validated event and candidate aggregate.
     * expectedSourceSequence is zero for a new stream; otherwise it is the cursor
     * sequence observed before evaluation. Duplicate message IDs with matching content
     * return the original result; conflicting reuse is rejected.
     */
    FulfillmentCommitResult commitExternalEvent(
            String tenantId,
            FulfillmentOrderId orderId,
            long expectedAggregateVersion,
            FulfillmentOrder candidate,
            FulfillmentCommandKey commandKey,
            String requestFingerprint,
            FulfillmentIntegrationEnvelope envelope,
            long expectedSourceSequence);
}
