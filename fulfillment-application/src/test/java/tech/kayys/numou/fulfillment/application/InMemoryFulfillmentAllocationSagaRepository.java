package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.List;
import java.util.Comparator;

final class InMemoryFulfillmentAllocationSagaRepository implements FulfillmentAllocationSagaRepository {
    private final Map<String, FulfillmentAllocationSaga> sagas = new HashMap<>();

    @Override
    public synchronized FulfillmentAllocationSaga beginOrLoad(String tenantId, String workflowKey, String orderId, String warehouseReference, String requestFingerprint,
                                                               Instant expiresAt) {
        expiresAt = expiresAt.truncatedTo(ChronoUnit.MICROS);
        String key = key(tenantId, workflowKey);
        FulfillmentAllocationSaga existing = sagas.get(key);
        if (existing != null) {
            assertSameInputs(existing, orderId, warehouseReference, requestFingerprint, expiresAt);
            return existing;
        }
        boolean active = sagas.values().stream().anyMatch(s -> s.tenantId().equals(tenantId)
                && s.orderId().equals(orderId)
                && s.status() != AllocationSagaStatus.COMPLETED
                && s.status() != AllocationSagaStatus.COMPENSATED);
        if (active) throw new IllegalStateException("another allocation saga is active");
        FulfillmentAllocationSaga created = FulfillmentAllocationSaga.start(tenantId, workflowKey, orderId, warehouseReference, requestFingerprint, expiresAt);
        sagas.put(key, created);
        return created;
    }

    @Override
    public synchronized Optional<FulfillmentAllocationSaga> find(String tenantId, String workflowKey) {
        return Optional.ofNullable(sagas.get(key(tenantId, workflowKey)));
    }

    @Override
    public synchronized List<FulfillmentAllocationSaga> findRecoverable(String tenantId, Instant updatedBefore, int limit) {
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be between 1 and 500");
        return sagas.values().stream().filter(s -> s.tenantId().equals(tenantId))
                .filter(s -> !s.updatedAt().isAfter(updatedBefore))
                .filter(s -> s.status() != AllocationSagaStatus.COMPLETED && s.status() != AllocationSagaStatus.COMPENSATED)
                .sorted(Comparator.comparing(FulfillmentAllocationSaga::updatedAt).thenComparing(FulfillmentAllocationSaga::workflowKey))
                .limit(limit).toList();
    }

    private static void assertSameInputs(FulfillmentAllocationSaga existing, String orderId,
                                         String warehouseReference, String requestFingerprint, Instant expiresAt) {
        if (!existing.orderId().equals(orderId) || !existing.warehouseReference().equals(warehouseReference)
                || !existing.requestFingerprint().equals(requestFingerprint)
                || !existing.reservationExpiresAt().equals(expiresAt)) {
            throw new IllegalStateException("workflow key reused with different allocation inputs");
        }
    }

    @Override
    public synchronized FulfillmentAllocationSaga save(FulfillmentAllocationSaga candidate, long expectedVersion) {
        String key = key(candidate.tenantId(), candidate.workflowKey());
        FulfillmentAllocationSaga current = sagas.get(key);
        if (current == null || current.version() != expectedVersion) {
            throw new FulfillmentConcurrencyException("Stale saga version");
        }
        if (candidate.version() != expectedVersion + 1) throw new IllegalArgumentException("Invalid saga version");
        if (!current.orderId().equals(candidate.orderId())
                || !current.warehouseReference().equals(candidate.warehouseReference())
                || !current.requestFingerprint().equals(candidate.requestFingerprint())
                || !current.reservationExpiresAt().equals(candidate.reservationExpiresAt())
                || !current.createdAt().equals(candidate.createdAt())
                || candidate.updatedAt().isBefore(current.updatedAt())
                || !candidate.reservationIdsByLine().entrySet().containsAll(current.reservationIdsByLine().entrySet()))
            throw new IllegalArgumentException("Saga identity and recorded reservations are immutable");
        if (candidate.status() != current.status()) current.transition(candidate.status());
        boolean addsReservations = !candidate.reservationIdsByLine().keySet()
                .equals(current.reservationIdsByLine().keySet());
        if (addsReservations && current.status() != AllocationSagaStatus.RESERVING)
            throw new IllegalArgumentException("Reservations may only be appended while RESERVING");
        sagas.put(key, candidate);
        return candidate;
    }

    private static String key(String tenant, String workflow) {
        return tenant.length() + ":" + tenant + workflow;
    }
}
