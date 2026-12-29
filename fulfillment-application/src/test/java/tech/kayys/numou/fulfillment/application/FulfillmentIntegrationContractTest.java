package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentIntegrationContractTest {
    @Test
    void warehouse_work_request_is_versioned_and_rejects_duplicate_lines() {
        var line = new WarehouseWorkLine("line-1", "ITEM-1", new BigDecimal("3"), "EA");
        var request = new WarehouseWorkRequest(1, "tenant-a", "fulfillment-1", 4,
                "work-request-1", "ORDER-1", List.of(line), "correlation-1",
                Instant.parse("2026-12-29T00:00:00Z"));

        assertEquals(1, request.contractVersion());
        assertEquals(3, request.lines().get(0).quantity().intValueExact());
        assertThrows(IllegalArgumentException.class, () -> new WarehouseWorkRequest(1,
                "tenant-a", "fulfillment-1", 4, "work-request-2", "ORDER-1",
                List.of(line, line), "correlation-1", Instant.parse("2026-12-29T00:00:00Z")));
        assertThrows(IllegalArgumentException.class, () -> new WarehouseWorkRequest(2,
                "tenant-a", "fulfillment-1", 4, "work-request-3", "ORDER-1",
                List.of(line), "correlation-1", Instant.parse("2026-12-29T00:00:00Z")));
    }

    @Test
    void logistics_handoff_requires_a_warehouse_work_reference() {
        var request = new LogisticsHandoffRequest(1, "tenant-a", "fulfillment-1", 5,
                "handoff-1", "ORDER-1", "warehouse-work-1", "correlation-1",
                Instant.parse("2026-12-29T00:00:00Z"));
        assertEquals("warehouse-work-1", request.warehouseWorkReference());
        assertThrows(IllegalArgumentException.class, () -> new LogisticsHandoffRequest(1,
                "tenant-a", "fulfillment-1", 5, "handoff-2", "ORDER-1", " ",
                "correlation-1", Instant.parse("2026-12-29T00:00:00Z")));
    }

    @Test
    void integration_envelope_requires_positive_schema_and_source_revisions() {
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentIntegrationEnvelope(
                "message-1", "tenant-a", FulfillmentEventSource.LOGISTICS,
                "logistics.shipment-progress.v1", 0, "shipment-1", 1, "shipment-progress", 1,
                "correlation-1", "cause-1", Instant.now(), "{}"));
        assertThrows(IllegalArgumentException.class, () -> new FulfillmentIntegrationEnvelope(
                "message-1", "tenant-a", FulfillmentEventSource.LOGISTICS,
                "logistics.shipment-progress.v1", 1, "shipment-1", 0, "shipment-progress", 1,
                "correlation-1", "cause-1", Instant.now(), "{}"));
    }
}
