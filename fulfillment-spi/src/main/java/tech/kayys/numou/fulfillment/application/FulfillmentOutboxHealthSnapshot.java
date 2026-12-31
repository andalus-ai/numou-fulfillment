package tech.kayys.numou.fulfillment.application;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Point-in-time, tenant-scoped outbox health counters; no event payloads or tenant labels. */
public record FulfillmentOutboxHealthSnapshot(
        String tenantId,
        Instant observedAt,
        long pending,
        long readyToDispatch,
        long retryWaiting,
        long activelyLeased,
        long expiredLeases,
        long deadLettered,
        Duration oldestPendingAge,
        Duration oldestDeadLetterAge) {
    public FulfillmentOutboxHealthSnapshot {
        Objects.requireNonNull(tenantId, "tenantId is required");
        if (tenantId.isBlank()) throw new IllegalArgumentException("tenantId must not be blank");
        Objects.requireNonNull(observedAt, "observedAt is required");
        Objects.requireNonNull(oldestPendingAge, "oldestPendingAge is required");
        Objects.requireNonNull(oldestDeadLetterAge, "oldestDeadLetterAge is required");
        if (pending < 0 || readyToDispatch < 0 || retryWaiting < 0 || activelyLeased < 0
                || expiredLeases < 0 || deadLettered < 0
                || readyToDispatch + retryWaiting + activelyLeased + expiredLeases > pending)
            throw new IllegalArgumentException("outbox counters are inconsistent");
        if (oldestPendingAge.isNegative() || oldestDeadLetterAge.isNegative())
            throw new IllegalArgumentException("outbox ages cannot be negative");
    }
}
