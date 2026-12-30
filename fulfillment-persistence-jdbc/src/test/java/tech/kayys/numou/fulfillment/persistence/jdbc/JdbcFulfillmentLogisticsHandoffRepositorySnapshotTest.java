package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.fulfillment.domain.*;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class JdbcFulfillmentLogisticsHandoffRepositorySnapshotTest {
    @Test
    void roundTripsRequestedHandoffWithoutInventingShipmentIdentity() {
        Instant requested = Instant.parse("2026-12-30T10:15:30Z");
        FulfillmentLogisticsHandoff handoff = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-α-01", FulfillmentOrderId.of("fulfillment-01"),
                "warehouse-work-42", requested);

        FulfillmentLogisticsHandoff restored = JdbcFulfillmentLogisticsHandoffRepository.decode(
                JdbcFulfillmentLogisticsHandoffRepository.encode(handoff));

        assertEquals(handoff, restored);
        assertNull(restored.logisticsShipmentId());
        assertEquals(FulfillmentLogisticsHandoffStatus.REQUESTED, restored.status());
    }

    @Test
    void roundTripsAcceptedAndDeliveredHandoffWithLogisticsOwnedIdentity() {
        Instant requested = Instant.parse("2026-12-30T10:15:30Z");
        Instant delivered = Instant.parse("2026-12-30T12:45:00Z");
        FulfillmentLogisticsHandoff accepted = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-02", FulfillmentOrderId.of("fulfillment-02"),
                "warehouse-work-43", requested).accept("logistics-shipment-99");
        FulfillmentLogisticsHandoff inTransit = accepted.markInTransit("logistics-shipment-99");
        FulfillmentLogisticsHandoff completed = inTransit.markDelivered("logistics-shipment-99", delivered);

        FulfillmentLogisticsHandoff restored = JdbcFulfillmentLogisticsHandoffRepository.decode(
                JdbcFulfillmentLogisticsHandoffRepository.encode(completed));

        assertEquals(completed, restored);
        assertEquals("logistics-shipment-99", restored.logisticsShipmentId());
        assertEquals(delivered, restored.deliveredAt());
        assertEquals(FulfillmentLogisticsHandoffStatus.DELIVERED, restored.status());
    }

    @Test
    void rejectsCorruptSnapshot() {
        assertThrows(IllegalStateException.class,
                () -> JdbcFulfillmentLogisticsHandoffRepository.decode("invalid"));
    }
}
