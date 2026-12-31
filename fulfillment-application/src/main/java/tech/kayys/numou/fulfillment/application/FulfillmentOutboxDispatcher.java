package tech.kayys.numou.fulfillment.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * At-least-once outbox dispatcher. It never publishes inside a database transaction:
 * a crash after broker acceptance but before acknowledgement is handled by retrying
 * the same stable eventId.
 */
public final class FulfillmentOutboxDispatcher {
    private static final int MAX_ERROR_LENGTH = 4_000;

    private final FulfillmentOutboxRepository repository;
    private final FulfillmentOutboxPublisher publisher;
    private final Clock clock;
    private final String workerId;
    private final int batchSize;
    private final Duration leaseDuration;
    private final int maxAttempts;
    private final Duration baseBackoff;
    private final Duration maxBackoff;

    public FulfillmentOutboxDispatcher(
            FulfillmentOutboxRepository repository,
            FulfillmentOutboxPublisher publisher,
            Clock clock,
            String workerId,
            int batchSize,
            Duration leaseDuration,
            int maxAttempts,
            Duration baseBackoff,
            Duration maxBackoff) {
        this.repository = Objects.requireNonNull(repository, "repository is required");
        this.publisher = Objects.requireNonNull(publisher, "publisher is required");
        this.clock = Objects.requireNonNull(clock, "clock is required");
        this.workerId = requireText(workerId, "workerId");
        if (batchSize < 1 || batchSize > 1_000) throw new IllegalArgumentException("batchSize must be between 1 and 1000");
        this.batchSize = batchSize;
        this.leaseDuration = positive(leaseDuration, "leaseDuration");
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be positive");
        this.maxAttempts = maxAttempts;
        this.baseBackoff = positive(baseBackoff, "baseBackoff");
        this.maxBackoff = positive(maxBackoff, "maxBackoff");
        if (maxBackoff.compareTo(baseBackoff) < 0)
            throw new IllegalArgumentException("maxBackoff must be greater than or equal to baseBackoff");
    }

    public FulfillmentOutboxDispatchResult dispatchBatch() {
        Instant claimedAt = clock.instant();
        List<FulfillmentOutboxMessage> messages = repository.claimBatch(
                workerId, batchSize, leaseDuration, claimedAt);
        int published = 0;
        int retried = 0;
        int deadLettered = 0;

        for (FulfillmentOutboxMessage message : messages) {
            try {
                publisher.publish(message);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Outbox dispatch interrupted; the current lease will expire and be reclaimed", interrupted);
            } catch (Exception failure) {
                Instant failedAt = clock.instant();
                String reason = errorText(failure);
                if (message.deliveryAttempt() >= maxAttempts) {
                    repository.deadLetter(message.eventId(), workerId, failedAt, reason);
                    deadLettered++;
                } else {
                    repository.scheduleRetry(message.eventId(), workerId, failedAt,
                            failedAt.plus(backoffFor(message.deliveryAttempt())), reason);
                    retried++;
                }
                continue;
            }

            repository.markPublished(message.eventId(), workerId, clock.instant());
            published++;
        }

        return new FulfillmentOutboxDispatchResult(messages.size(), published, retried, deadLettered);
    }

    private Duration backoffFor(int attempt) {
        long multiplier = 1L << Math.min(Math.max(attempt - 1, 0), 30);
        long base;
        try {
            base = Math.multiplyExact(baseBackoff.toMillis(), multiplier);
        } catch (ArithmeticException overflow) {
            base = Long.MAX_VALUE;
        }
        return Duration.ofMillis(Math.min(base, maxBackoff.toMillis()));
    }

    private static String errorText(Exception failure) {
        String message = failure.getMessage();
        String text = failure.getClass().getName() + (message == null ? "" : ": " + message);
        return text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH);
    }

    private static Duration positive(Duration value, String label) {
        Objects.requireNonNull(value, label + " is required");
        if (value.isZero() || value.isNegative()) throw new IllegalArgumentException(label + " must be positive");
        if (value.toMillis() < 1) throw new IllegalArgumentException(label + " must be at least one millisecond");
        return value;
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        if (normalized.length() > 200) throw new IllegalArgumentException(label + " must not exceed 200 characters");
        return normalized;
    }
}
