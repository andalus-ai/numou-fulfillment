package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.fulfillment.domain.FulfillmentLine;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;
import tech.kayys.numou.fulfillment.domain.FulfillmentStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentWarehouseProgressEventHandlerTest {

    @Test
    void applies_authenticated_picked_event_and_advances_cursor_atomically() {
        Fixture fixture = new Fixture();
        FulfillmentOrder order = fixture.allocatedOrder();
        var envelope = fixture.event(1, "warehouse.work.picked.v1");
        var payload = new WarehouseWorkProgressPayload("work-1", WarehouseWorkProgressType.PICKED,
                "line-1", BigDecimal.valueOf(2));

        var result = fixture.handler.handle(fixture.producer(), envelope, payload);

        assertEquals(FulfillmentExternalEventDisposition.APPLY, result.disposition());
        assertEquals(FulfillmentStatus.PICKED, result.order().orElseThrow().status());
        assertEquals(0, result.order().orElseThrow().lines().get(0).allocatedQuantity()
                .compareTo(result.order().orElseThrow().lines().get(0).pickedQuantity()));
        assertEquals(1, fixture.externalEvents.cursor("work-1").orElseThrow().lastAppliedSequence());
        assertEquals(3, fixture.repository.outbox().size());
        assertEquals(1, fixture.authorizations.get());
        assertEquals(order.version() + 1, result.order().orElseThrow().version());
    }

    @Test
    void exact_redelivery_is_acknowledged_without_second_projection_or_outbox_write() {
        Fixture fixture = new Fixture();
        fixture.allocatedOrder();
        var envelope = fixture.event(1, "warehouse.work.picked.v1");
        var payload = new WarehouseWorkProgressPayload("work-1", WarehouseWorkProgressType.PICKED,
                "line-1", BigDecimal.valueOf(2));

        var first = fixture.handler.handle(fixture.producer(), envelope, payload);
        var replay = fixture.handler.handle(fixture.producer(), envelope, payload);

        assertEquals(FulfillmentExternalEventDisposition.APPLY, first.disposition());
        assertEquals(FulfillmentExternalEventDisposition.DUPLICATE, replay.disposition());
        assertTrue(replay.acknowledge());
        assertEquals(3, fixture.repository.outbox().size());
        assertEquals(1, fixture.externalEvents.cursor("work-1").orElseThrow().lastAppliedSequence());
    }

    @Test
    void event_gap_is_deferred_without_mutating_fulfillment() {
        Fixture fixture = new Fixture();
        FulfillmentOrder order = fixture.allocatedOrder();
        var result = fixture.handler.handle(fixture.producer(),
                fixture.event(2, "warehouse.work.picked.v1"),
                new WarehouseWorkProgressPayload("work-1", WarehouseWorkProgressType.PICKED,
                        "line-1", BigDecimal.valueOf(2)));

        assertEquals(FulfillmentExternalEventDisposition.GAP, result.disposition());
        assertTrue(result.retry());
        assertEquals(order, fixture.repository.find("tenant-a", order.id()).orElseThrow());
        assertTrue(fixture.externalEvents.cursor("work-1").isEmpty());
        assertEquals(2, fixture.repository.outbox().size());
    }

    @Test
    void rejects_event_when_authenticated_tenant_or_source_does_not_match_envelope() {
        Fixture fixture = new Fixture();
        fixture.allocatedOrder();
        var wrongTenant = new AuthenticatedFulfillmentProducer("tenant-b",
                FulfillmentEventSource.WAREHOUSE, "warehouse-service");

        assertThrows(SecurityException.class, () -> fixture.handler.handle(wrongTenant,
                fixture.event(1, "warehouse.work.picked.v1"),
                new WarehouseWorkProgressPayload("work-1", WarehouseWorkProgressType.PICKED,
                        "line-1", BigDecimal.valueOf(2))));
        assertEquals(0, fixture.authorizations.get());
    }

    @Test
    void rejects_payload_work_reference_that_differs_from_source_aggregate_identity() {
        Fixture fixture = new Fixture();
        fixture.allocatedOrder();
        assertThrows(IllegalArgumentException.class, () -> fixture.handler.handle(fixture.producer(),
                fixture.event(1, "warehouse.work.picked.v1"),
                new WarehouseWorkProgressPayload("different-work", WarehouseWorkProgressType.PICKED,
                        "line-1", BigDecimal.valueOf(2))));
        assertEquals(0, fixture.authorizations.get());
    }

    @Test
    void rejects_event_type_that_does_not_match_typed_progress_payload() {
        Fixture fixture = new Fixture();
        fixture.allocatedOrder();
        assertThrows(IllegalArgumentException.class, () -> fixture.handler.handle(fixture.producer(),
                fixture.event(1, "warehouse.work.packed.v1"),
                new WarehouseWorkProgressPayload("work-1", WarehouseWorkProgressType.PICKED,
                        "line-1", BigDecimal.valueOf(2))));
        assertEquals(0, fixture.authorizations.get());
    }

    private static final class Fixture {
        private final InMemoryFulfillmentRepository repository = new InMemoryFulfillmentRepository();
        private final AtomicInteger authorizations = new AtomicInteger();
        private final AtomicExternalEventRepository externalEvents = new AtomicExternalEventRepository(repository);
        private final FulfillmentWarehouseProgressEventHandler handler = new FulfillmentWarehouseProgressEventHandler(
                externalEvents, repository, (tenant, reference) -> "tenant-a".equals(tenant)
                        && "work-1".equals(reference) ? Optional.of(orderId) : Optional.empty(),
                (producer, aggregateId) -> {
                    assertEquals("warehouse-service", producer.principalId());
                    assertEquals("work-1", aggregateId);
                    authorizations.incrementAndGet();
                }, new FulfillmentExternalEventSequencer());
        private FulfillmentOrderId orderId;

        private FulfillmentOrder allocatedOrder() {
            FulfillmentOrder order = new FulfillmentApplicationService(repository).request(
                    "tenant-a", new FulfillmentCommandKey("request-warehouse-test"), "ORDER-1",
                    List.of(FulfillmentLine.requested("line-1", "SKU-1", BigDecimal.valueOf(2), "EA")));
            orderId = order.id();
            return new FulfillmentApplicationService(repository).confirmAllocation(
                    "tenant-a", order.id(), "line-1", BigDecimal.valueOf(2), "reservation-1",
                    new FulfillmentCommandKey("allocate-warehouse-test"));
        }

        private AuthenticatedFulfillmentProducer producer() {
            return new AuthenticatedFulfillmentProducer("tenant-a",
                    FulfillmentEventSource.WAREHOUSE, "warehouse-service");
        }

        private FulfillmentIntegrationEnvelope event(long sequence, String eventType) {
            return new FulfillmentIntegrationEnvelope("message-" + sequence, "tenant-a",
                    FulfillmentEventSource.WAREHOUSE, eventType, 1, "work-1", sequence,
                    "work-progress", sequence, "correlation-1", "cause-" + sequence,
                    Instant.parse("2026-12-29T00:00:00Z"), "{\"progress\":\"test\"}");
        }
    }

    private static final class AtomicExternalEventRepository implements FulfillmentExternalEventRepository {
        private final FulfillmentRepository orders;
        private final Map<String, FulfillmentExternalEventCursor> cursors = new HashMap<>();

        private AtomicExternalEventRepository(FulfillmentRepository orders) {
            this.orders = orders;
        }

        @Override
        public synchronized Optional<FulfillmentExternalEventCursor> findCursor(
                String tenantId, FulfillmentEventSource source, String aggregateId, String streamId) {
            return Optional.ofNullable(cursors.get(key(tenantId, source, aggregateId, streamId)));
        }

        @Override
        public synchronized FulfillmentCommitResult commitExternalEvent(
                String tenantId, FulfillmentOrderId orderId, long expectedAggregateVersion,
                FulfillmentOrder candidate, FulfillmentCommandKey commandKey, String fingerprint,
                FulfillmentIntegrationEnvelope envelope, long expectedSourceSequence) {
            String key = key(tenantId, envelope.source(), envelope.sourceAggregateId(), envelope.sourceStreamId());
            FulfillmentExternalEventCursor current = cursors.get(key);
            long actualSequence = current == null ? 0 : current.lastAppliedSequence();
            if (actualSequence != expectedSourceSequence) {
                throw new FulfillmentConcurrencyException("External event cursor changed");
            }
            FulfillmentCommitResult result = orders.commit(tenantId, expectedAggregateVersion, candidate,
                    commandKey, fingerprint, List.of(FulfillmentOutboxEvent.stateChanged(tenantId,
                            orderId.value(), candidate.version(), "ALLOCATED", candidate.status().name())));
            cursors.put(key, new FulfillmentExternalEventCursor(tenantId, envelope.source(),
                    envelope.sourceAggregateId(), envelope.sourceStreamId(), envelope.sourceStreamSequence(),
                    envelope.messageId(), new FulfillmentExternalEventSequencer()
                    .evaluate(envelope, current == null ? Optional.empty() : Optional.of(current))
                    .eventFingerprint()));
            return result;
        }

        private Optional<FulfillmentExternalEventCursor> cursor(String aggregateId) {
            return findCursor("tenant-a", FulfillmentEventSource.WAREHOUSE, aggregateId, "work-progress");
        }

        private static String key(String tenant, FulfillmentEventSource source, String aggregate, String stream) {
            return tenant + ":" + source + ":" + aggregate + ":" + stream;
        }
    }
}
