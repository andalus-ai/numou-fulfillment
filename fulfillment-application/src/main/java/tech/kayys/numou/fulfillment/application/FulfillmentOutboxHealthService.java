package tech.kayys.numou.fulfillment.application;

import java.time.Clock;
import java.util.Objects;

/** Authorized tenant-scoped read use case for outbox operational health. */
public final class FulfillmentOutboxHealthService {
    private final FulfillmentOutboxHealthRepository repository;
    private final FulfillmentOutboxHealthAuthorizer authorizer;
    private final Clock clock;

    public FulfillmentOutboxHealthService(FulfillmentOutboxHealthRepository repository,
            FulfillmentOutboxHealthAuthorizer authorizer, Clock clock) {
        this.repository = Objects.requireNonNull(repository, "repository is required");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer is required");
        this.clock = Objects.requireNonNull(clock, "clock is required");
    }

    public FulfillmentOutboxHealthSnapshot snapshot(String tenantId, String principalId) {
        String tenant = required(tenantId, "tenantId");
        String principal = required(principalId, "principalId");
        authorizer.assertMayView(tenant, principal);
        return repository.snapshot(tenant, clock.instant());
    }

    private static String required(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}
