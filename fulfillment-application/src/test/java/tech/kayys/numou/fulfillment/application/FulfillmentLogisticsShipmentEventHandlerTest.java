package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoffStatus;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentLogisticsShipmentEventHandlerTest {
    @Test
    void accepts_logistics_assigned_shipment_identity_and_projects_delivery_events() {
        Fixture f = new Fixture();
        var accepted = f.handler.handle(f.producer(), f.event(1, "logistics.shipment.accepted.v1"),
                f.payload(LogisticsShipmentEventType.ACCEPTED, "shipment-1", null));
        assertEquals(FulfillmentExternalEventDisposition.APPLY, accepted.disposition());
        assertEquals("shipment-1", accepted.handoff().orElseThrow().logisticsShipmentId());

        var transit = f.handler.handle(f.producer(), f.event(2, "logistics.shipment.in-transit.v1"),
                f.payload(LogisticsShipmentEventType.IN_TRANSIT, "shipment-1", null));
        assertEquals(FulfillmentLogisticsHandoffStatus.IN_TRANSIT, transit.handoff().orElseThrow().status());

        var delivered = f.handler.handle(f.producer(), f.event(3, "logistics.shipment.delivered.v1"),
                f.payload(LogisticsShipmentEventType.DELIVERED, "shipment-1", null));
        assertEquals(FulfillmentLogisticsHandoffStatus.DELIVERED, delivered.handoff().orElseThrow().status());
    }

    @Test
    void duplicate_delivery_does_not_advance_handoff_twice() {
        Fixture f = new Fixture();
        var event = f.event(1, "logistics.shipment.accepted.v1");
        var payload = f.payload(LogisticsShipmentEventType.ACCEPTED, "shipment-1", null);

        f.handler.handle(f.producer(), event, payload);
        var replay = f.handler.handle(f.producer(), event, payload);

        assertEquals(FulfillmentExternalEventDisposition.DUPLICATE, replay.disposition());
        assertTrue(replay.acknowledge());
        assertEquals(2, f.repository.findHandoff("tenant-a", "handoff-1").orElseThrow().version());
    }

    @Test
    void sequence_gap_requests_retry_without_projection_change() {
        Fixture f = new Fixture();
        var result = f.handler.handle(f.producer(), f.event(2, "logistics.shipment.accepted.v1"),
                f.payload(LogisticsShipmentEventType.ACCEPTED, "shipment-1", null));

        assertEquals(FulfillmentExternalEventDisposition.GAP, result.disposition());
        assertTrue(result.retry());
        assertEquals(FulfillmentLogisticsHandoffStatus.REQUESTED,
                f.repository.findHandoff("tenant-a", "handoff-1").orElseThrow().status());
    }

    @Test
    void rejects_authenticated_tenant_mismatch_and_untrusted_shipment_source() {
        Fixture f = new Fixture();
        var wrongTenant = new AuthenticatedFulfillmentProducer("tenant-b",
                FulfillmentEventSource.LOGISTICS, "logistics-service");
        assertThrows(SecurityException.class, () -> f.handler.handle(wrongTenant,
                f.event(1, "logistics.shipment.accepted.v1"),
                f.payload(LogisticsShipmentEventType.ACCEPTED, "shipment-1", null)));
        assertEquals(0, f.authorizations);
    }

    @Test
    void rejects_event_type_payload_mismatch() {
        Fixture f = new Fixture();
        assertThrows(IllegalArgumentException.class, () -> f.handler.handle(f.producer(),
                f.event(1, "logistics.shipment.delivered.v1"),
                f.payload(LogisticsShipmentEventType.ACCEPTED, "shipment-1", null)));
    }

    private static final class Fixture {
        private final MemoryRepository repository = new MemoryRepository();
        private int authorizations;
        private final FulfillmentLogisticsShipmentEventHandler handler = new FulfillmentLogisticsShipmentEventHandler(
                repository, (producer, aggregate) -> {
                    assertEquals("logistics-service", producer.principalId());
                    assertEquals("handoff-1", aggregate);
                    authorizations++;
                }, new FulfillmentExternalEventSequencer());

        private Fixture() {
            repository.handoffs.put("tenant-a:handoff-1", FulfillmentLogisticsHandoff.request(
                    "tenant-a", "handoff-1", new FulfillmentOrderId("fulfillment-1"), "warehouse-work-1"));
        }

        private AuthenticatedFulfillmentProducer producer() {
            return new AuthenticatedFulfillmentProducer("tenant-a",
                    FulfillmentEventSource.LOGISTICS, "logistics-service");
        }

        private FulfillmentIntegrationEnvelope event(long sequence, String type) {
            return new FulfillmentIntegrationEnvelope("logistics-message-" + sequence, "tenant-a",
                    FulfillmentEventSource.LOGISTICS, type, 1, "handoff-1", sequence,
                    "handoff-events", sequence, "correlation-1", "cause-" + sequence,
                    Instant.parse("2026-12-30T10:00:00Z"), "{\"shipment\":\"opaque\"}");
        }

        private LogisticsShipmentEventPayload payload(LogisticsShipmentEventType type, String shipment, String failure) {
            return new LogisticsShipmentEventPayload("handoff-1", type, shipment, failure,
                    Instant.parse("2026-12-30T10:00:00Z"));
        }
    }

    private static final class MemoryRepository implements FulfillmentLogisticsEventRepository {
        private final Map<String, FulfillmentLogisticsHandoff> handoffs = new HashMap<>();
        private final Map<String, FulfillmentExternalEventCursor> cursors = new HashMap<>();

        @Override
        public Optional<FulfillmentLogisticsHandoff> findHandoff(String tenant, String id) {
            return Optional.ofNullable(handoffs.get(tenant + ":" + id));
        }

        @Override
        public Optional<FulfillmentExternalEventCursor> findCursor(
                String tenant, FulfillmentEventSource source, String aggregate, String stream) {
            return Optional.ofNullable(cursors.get(key(tenant, source, aggregate, stream)));
        }

        @Override
        public synchronized FulfillmentLogisticsEventCommitResult commitLogisticsEvent(
                String tenant, FulfillmentLogisticsHandoff candidate, long expectedVersion,
                FulfillmentCommandKey commandKey, String fingerprint,
                FulfillmentIntegrationEnvelope envelope, long expectedSequence) {
            String handoffKey = tenant + ":" + candidate.handoffRequestId();
            FulfillmentLogisticsHandoff current = handoffs.get(handoffKey);
            if (current == null || current.version() != expectedVersion
                    || candidate.version() != expectedVersion + 1) {
                throw new FulfillmentConcurrencyException("Handoff version changed");
            }
            String cursorKey = key(tenant, envelope.source(), envelope.sourceAggregateId(), envelope.sourceStreamId());
            FulfillmentExternalEventCursor cursor = cursors.get(cursorKey);
            long actual = cursor == null ? 0 : cursor.lastAppliedSequence();
            if (actual != expectedSequence) throw new FulfillmentConcurrencyException("Cursor changed");
            handoffs.put(handoffKey, candidate);
            cursors.put(cursorKey, new FulfillmentExternalEventCursor(tenant, envelope.source(),
                    envelope.sourceAggregateId(), envelope.sourceStreamId(), envelope.sourceStreamSequence(),
                    envelope.messageId(), fingerprint));
            return new FulfillmentLogisticsEventCommitResult(candidate, false);
        }

        private static String key(String tenant, FulfillmentEventSource source, String aggregate, String stream) {
            return tenant + ":" + source + ":" + aggregate + ":" + stream;
        }
    }
}
