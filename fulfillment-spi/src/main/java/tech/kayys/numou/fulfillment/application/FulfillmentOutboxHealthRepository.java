package tech.kayys.numou.fulfillment.application;

import java.time.Instant;

/** Tenant-scoped operational query port for durable outbox state. */
@FunctionalInterface
public interface FulfillmentOutboxHealthRepository {
    FulfillmentOutboxHealthSnapshot snapshot(String tenantId, Instant observedAt);
}
