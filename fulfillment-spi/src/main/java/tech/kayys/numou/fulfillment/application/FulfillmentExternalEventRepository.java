package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.util.Optional;

/**
 * Persistence port for external progress inbox/cursors.
 *
 * Implementations must make aggregate projection update, source cursor advance,
 * message-id deduplication, command receipt and outbox append one atomic transaction.
 * A JVM lock or a separate cursor commit is not sufficient. The source version must
 * advance from expectedSourceVersion to envelope.sourceAggregateVersion exactly once.
 */
public interface FulfillmentExternalEventRepository {
    Optional<FulfillmentExternalEventCursor> findCursor(
            String tenantId, FulfillmentEventSource source, String sourceAggregateId);

    /**
     * Atomically applies the already-validated event and candidate aggregate.
     * expectedSourceVersion is zero for a new stream; otherwise it is the cursor
     * revision observed before evaluating the event. Duplicate message IDs with
     * matching content return the original result; conflicting reuse is rejected.
     */
    FulfillmentCommitResult commitExternalEvent(
            String tenantId,
            FulfillmentOrderId orderId,
            long expectedAggregateVersion,
            FulfillmentOrder candidate,
            FulfillmentCommandKey commandKey,
            String requestFingerprint,
            FulfillmentIntegrationEnvelope envelope,
            long expectedSourceVersion);
}
