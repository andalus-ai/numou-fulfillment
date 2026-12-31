package tech.kayys.numou.fulfillment.application;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Durable outbox delivery port. Claiming is lease-based and must be safe across
 * multiple dispatcher instances. State transitions must be conditional on the
 * current lease owner and an unexpired lease.
 */
public interface FulfillmentOutboxRepository {
    List<FulfillmentOutboxMessage> claimBatch(
            String workerId, int limit, Duration leaseDuration, Instant now);

    void markPublished(String eventId, String workerId, Instant publishedAt);

    void scheduleRetry(
            String eventId, String workerId, Instant failedAt, Instant nextAttemptAt, String error);

    void deadLetter(String eventId, String workerId, Instant failedAt, String reason);
}
