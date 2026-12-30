package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.fulfillment.domain.FulfillmentLine;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentLogisticsHandoffServiceTest {
    @Test
    void creates_handoff_request_and_outbox_without_assigning_shipment_identity() {
        var orderRepository = new InMemoryFulfillmentRepository();
        var orderService = new FulfillmentApplicationService(orderRepository);
        FulfillmentOrder order = orderService.request("tenant-a", new FulfillmentCommandKey("request-order"),
                "ORDER-1", List.of(FulfillmentLine.requested("line-1", "SKU-1", BigDecimal.ONE, "EA")));
        order = orderService.confirmAllocation("tenant-a", order.id(), "line-1", BigDecimal.ONE,
                "inventory-reservation-1", new FulfillmentCommandKey("allocate"));
        order = orderService.confirmPick("tenant-a", order.id(), "line-1", BigDecimal.ONE,
                new FulfillmentCommandKey("pick"));
        order = orderService.confirmPack("tenant-a", order.id(), "line-1", BigDecimal.ONE,
                new FulfillmentCommandKey("pack"));
        order = orderService.stage("tenant-a", order.id(), new FulfillmentCommandKey("stage"));

        var handoffRepository = new InMemoryHandoffRepository();
        var service = new FulfillmentLogisticsHandoffService(orderRepository, handoffRepository);
        var handoff = service.request("tenant-a", order.id(), "handoff-1", "warehouse-work-1",
                "correlation-1", new FulfillmentCommandKey("handoff-request"));

        assertEquals("handoff-1", handoff.handoffRequestId());
        assertNull(handoff.logisticsShipmentId());
        assertEquals("warehouse-work-1", handoff.warehouseWorkReference());
        assertEquals(1, handoffRepository.outbox.size());
        var event = handoffRepository.outbox.get(0);
        assertEquals("fulfillment.logistics-handoff-requested.v1", event.eventType());
        assertTrue(event.payload().contains("\"handoffRequestId\":\"handoff-1\""));
        assertFalse(event.payload().contains("shipmentReference"));
        assertFalse(event.payload().contains("logisticsShipmentId"));
    }

    @Test
    void refuses_to_request_logistics_before_warehouse_staging() {
        var orderRepository = new InMemoryFulfillmentRepository();
        var orderService = new FulfillmentApplicationService(orderRepository);
        var order = orderService.request("tenant-a", new FulfillmentCommandKey("request-unready"),
                "ORDER-UNREADY", List.of(FulfillmentLine.requested("line-1", "SKU-1", BigDecimal.ONE, "EA")));
        var service = new FulfillmentLogisticsHandoffService(orderRepository, new InMemoryHandoffRepository());

        assertThrows(IllegalStateException.class, () -> service.request("tenant-a", order.id(),
                "handoff-unready", "warehouse-work-unready", "correlation-1",
                new FulfillmentCommandKey("handoff-unready")));
    }

    private static final class InMemoryHandoffRepository implements FulfillmentLogisticsHandoffRepository {
        private final Map<String, FulfillmentLogisticsHandoff> handoffs = new HashMap<>();
        private final Map<String, String> fingerprints = new HashMap<>();
        private final List<FulfillmentOutboxEvent> outbox = new java.util.ArrayList<>();

        @Override
        public Optional<FulfillmentLogisticsHandoff> find(String tenant, String id) {
            return Optional.ofNullable(handoffs.get(tenant + ":" + id));
        }

        @Override
        public synchronized FulfillmentLogisticsHandoffCreateResult create(
                FulfillmentLogisticsHandoff handoff, FulfillmentCommandKey key,
                String fingerprint, FulfillmentOutboxEvent event) {
            String receiptKey = handoff.tenantId() + ":" + key.value();
            String existingFingerprint = fingerprints.get(receiptKey);
            if (existingFingerprint != null) {
                if (!existingFingerprint.equals(fingerprint)) {
                    throw new FulfillmentIdempotencyConflictException("Handoff command key conflict");
                }
                return new FulfillmentLogisticsHandoffCreateResult(
                        handoffs.get(handoff.tenantId() + ":" + handoff.handoffRequestId()), true);
            }
            String handoffKey = handoff.tenantId() + ":" + handoff.handoffRequestId();
            if (handoffs.containsKey(handoffKey)) throw new FulfillmentIdempotencyConflictException("Handoff ID already exists");
            if (!event.tenantId().equals(handoff.tenantId())
                    || !event.aggregateId().equals(handoff.fulfillmentOrderId().value())) {
                throw new IllegalArgumentException("Outbox event does not match handoff");
            }
            handoffs.put(handoffKey, handoff);
            fingerprints.put(receiptKey, fingerprint);
            outbox.add(event);
            return new FulfillmentLogisticsHandoffCreateResult(handoff, false);
        }
    }
}
