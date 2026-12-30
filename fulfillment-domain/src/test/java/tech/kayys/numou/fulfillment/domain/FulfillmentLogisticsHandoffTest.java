package tech.kayys.numou.fulfillment.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentLogisticsHandoffTest {
    @Test
    void logistics_assigns_shipment_identity_after_fulfillment_creates_handoff_request() {
        var orderId = new FulfillmentOrderId("fulfillment-1");
        var handoff = FulfillmentLogisticsHandoff.request("tenant-a", "handoff-1", orderId, "warehouse-work-1");

        assertNull(handoff.logisticsShipmentId());
        assertEquals(FulfillmentLogisticsHandoffStatus.REQUESTED, handoff.status());

        handoff = handoff.accept("logistics-shipment-9001");
        assertEquals("logistics-shipment-9001", handoff.logisticsShipmentId());
        assertEquals(FulfillmentLogisticsHandoffStatus.ACCEPTED, handoff.status());

        handoff = handoff.markInTransit("logistics-shipment-9001");
        handoff = handoff.markDelivered("logistics-shipment-9001", Instant.parse("2026-12-30T10:00:00Z"));
        assertEquals(FulfillmentLogisticsHandoffStatus.DELIVERED, handoff.status());
        assertNotNull(handoff.deliveredAt());
        assertEquals(4, handoff.version());
    }

    @Test
    void rejects_shipment_identity_changes_and_invalid_lifecycle_transitions() {
        var handoff = FulfillmentLogisticsHandoff.request("tenant-a", "handoff-2",
                new FulfillmentOrderId("fulfillment-2"), "warehouse-work-2").accept("shipment-a");

        assertThrows(IllegalArgumentException.class, () -> handoff.markInTransit("shipment-b"));
        assertThrows(IllegalStateException.class, () -> handoff.markDelivered("shipment-a", Instant.now()));
        assertThrows(IllegalStateException.class, handoff::cancel);
    }

    @Test
    void failed_handoff_retains_logistics_assigned_identity_if_already_accepted() {
        var handoff = FulfillmentLogisticsHandoff.request("tenant-a", "handoff-3",
                new FulfillmentOrderId("fulfillment-3"), "warehouse-work-3")
                .accept("shipment-c").fail("CARRIER_REJECTED");

        assertEquals(FulfillmentLogisticsHandoffStatus.FAILED, handoff.status());
        assertEquals("shipment-c", handoff.logisticsShipmentId());
        assertEquals("CARRIER_REJECTED", handoff.failureCode());
    }

    @Test
    void requested_handoff_does_not_accept_a_caller_supplied_shipment_identity() {
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentLogisticsHandoff(
                "tenant-a", "handoff-4", new FulfillmentOrderId("fulfillment-4"),
                "warehouse-work-4", FulfillmentLogisticsHandoffStatus.REQUESTED,
                "invented-shipment", Instant.now(), Instant.now(), null, null, 1));
    }
}
