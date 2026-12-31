package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.List;

/** Durable, tenant-scoped dead-letter inspection and audited replay port. */
public interface FulfillmentOutboxReconciliationRepository {
    List<FulfillmentOutboxDeadLetter> findDeadLetters(String tenantId, int limit);

    /** Atomically records the operator action and makes the original stable event ID dispatchable again. */
    void replayDeadLetter(String tenantId, String eventId, String operatorId, String reason, Instant replayedAt);
}
