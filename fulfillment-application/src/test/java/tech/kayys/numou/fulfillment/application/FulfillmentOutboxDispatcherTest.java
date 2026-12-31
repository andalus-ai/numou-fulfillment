package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentOutboxDispatcherTest {
    private static final Instant NOW = Instant.parse("2026-12-30T12:00:00Z");

    @Test
    void publishesSuccessAndSchedulesExponentialRetryForFailure() {
        InMemoryOutbox repository = new InMemoryOutbox(List.of(message("event-ok", 1), message("event-retry", 1)));
        List<String> published = new ArrayList<>();
        FulfillmentOutboxPublisher publisher = message -> {
            if (message.eventId().equals("event-retry")) throw new IllegalStateException("broker unavailable");
            published.add(message.eventId());
        };
        FulfillmentOutboxDispatcher dispatcher = dispatcher(repository, publisher, 4);

        FulfillmentOutboxDispatchResult result = dispatcher.dispatchBatch();

        assertEquals(new FulfillmentOutboxDispatchResult(2, 1, 1, 0), result);
        assertEquals(List.of("event-ok"), published);
        assertEquals(List.of("event-ok"), repository.published);
        assertEquals(NOW.plusSeconds(5), repository.nextAttemptAt.get("event-retry"));
        assertTrue(repository.lastError.get("event-retry").contains("broker unavailable"));
    }

    @Test
    void deadLettersAfterMaximumDeliveryAttempts() {
        InMemoryOutbox repository = new InMemoryOutbox(List.of(message("event-poison", 3)));
        FulfillmentOutboxDispatcher dispatcher = dispatcher(repository,
                message -> { throw new IllegalArgumentException("invalid destination"); }, 3);

        FulfillmentOutboxDispatchResult result = dispatcher.dispatchBatch();

        assertEquals(new FulfillmentOutboxDispatchResult(1, 0, 0, 1), result);
        assertEquals(List.of("event-poison"), repository.deadLettered);
        assertTrue(repository.deadLetterReason.get("event-poison").contains("invalid destination"));
    }

    @Test
    void validatesLeaseRetryAndBatchConfiguration() {
        InMemoryOutbox repository = new InMemoryOutbox(List.of());
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentOutboxDispatcher(
                repository, message -> { }, Clock.fixed(NOW, ZoneOffset.UTC), "worker", 0,
                Duration.ofSeconds(10), 3, Duration.ofSeconds(1), Duration.ofSeconds(10)));
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentOutboxDispatcher(
                repository, message -> { }, Clock.fixed(NOW, ZoneOffset.UTC), "worker", 10,
                Duration.ZERO, 3, Duration.ofSeconds(1), Duration.ofSeconds(10)));
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentOutboxDispatcher(
                repository, message -> { }, Clock.fixed(NOW, ZoneOffset.UTC), "worker", 10,
                Duration.ofSeconds(10), 3, Duration.ofSeconds(10), Duration.ofSeconds(1)));
    }

    private static FulfillmentOutboxDispatcher dispatcher(
            InMemoryOutbox repository, FulfillmentOutboxPublisher publisher, int maxAttempts) {
        return new FulfillmentOutboxDispatcher(repository, publisher, Clock.fixed(NOW, ZoneOffset.UTC),
                "worker-1", 20, Duration.ofSeconds(30), maxAttempts,
                Duration.ofSeconds(5), Duration.ofMinutes(2));
    }

    private static FulfillmentOutboxMessage message(String id, int attempt) {
        return new FulfillmentOutboxMessage(id, "tenant-a", "aggregate-a", 1,
                "fulfillment.changed.v1", "{}", NOW, attempt);
    }

    private static final class InMemoryOutbox implements FulfillmentOutboxRepository {
        private final List<FulfillmentOutboxMessage> claimed;
        private final List<String> published = new ArrayList<>();
        private final List<String> deadLettered = new ArrayList<>();
        private final java.util.Map<String, Instant> nextAttemptAt = new java.util.HashMap<>();
        private final java.util.Map<String, String> lastError = new java.util.HashMap<>();
        private final java.util.Map<String, String> deadLetterReason = new java.util.HashMap<>();

        private InMemoryOutbox(List<FulfillmentOutboxMessage> claimed) {
            this.claimed = claimed;
        }

        @Override
        public List<FulfillmentOutboxMessage> claimBatch(
                String workerId, int limit, Duration leaseDuration, Instant now) {
            return claimed.stream().limit(limit).toList();
        }

        @Override
        public void markPublished(String eventId, String workerId, Instant publishedAt) {
            published.add(eventId);
        }

        @Override
        public void scheduleRetry(String eventId, String workerId, Instant failedAt, Instant next, String error) {
            nextAttemptAt.put(eventId, next);
            lastError.put(eventId, error);
        }

        @Override
        public void deadLetter(String eventId, String workerId, Instant failedAt, String reason) {
            deadLettered.add(eventId);
            deadLetterReason.put(eventId, reason);
        }
    }
}
