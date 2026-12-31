package tech.kayys.numou.fulfillment.application;

import java.time.Clock;
import java.util.List;
import java.util.Objects;

/** Application use cases for reviewing and explicitly replaying dead-lettered events. */
public final class FulfillmentOutboxReconciliationService {
    private final FulfillmentOutboxReconciliationRepository repository;
    private final FulfillmentOutboxReconciliationAuthorizer authorizer;
    private final Clock clock;

    public FulfillmentOutboxReconciliationService(
            FulfillmentOutboxReconciliationRepository repository,
            FulfillmentOutboxReconciliationAuthorizer authorizer,
            Clock clock) {
        this.repository = Objects.requireNonNull(repository, "repository is required");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer is required");
        this.clock = Objects.requireNonNull(clock, "clock is required");
    }

    public List<FulfillmentOutboxDeadLetter> findDeadLetters(String tenantId, int limit) {
        String tenant = required(tenantId, "tenantId");
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be between 1 and 500");
        return repository.findDeadLetters(tenant, limit);
    }

    public void replay(String tenantId, String eventId, String operatorId, String reason) {
        String tenant = required(tenantId, "tenantId");
        String event = required(eventId, "eventId");
        String operator = required(operatorId, "operatorId");
        String explanation = required(reason, "reason");
        if (explanation.length() > 2_000) throw new IllegalArgumentException("reason must not exceed 2000 characters");
        authorizer.assertMayReplay(tenant, operator, event);
        repository.replayDeadLetter(tenant, event, operator, explanation, clock.instant());
    }

    private static String required(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
