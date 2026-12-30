package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.fulfillment.domain.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class JdbcFulfillmentRepositorySnapshotTest {
    @Test
    void roundTripsOrderAndAllQuantityProgressWithoutLosingLegacyReference() {
        Instant created = Instant.parse("2026-12-30T10:15:30Z");
        Instant updated = Instant.parse("2026-12-30T10:20:30Z");
        FulfillmentOrder order = new FulfillmentOrder(
                FulfillmentOrderId.of("fulfillment-α-01"),
                "tenant-a",
                "external|reference:42",
                FulfillmentStatus.SHIPPED,
                List.of(
                        new FulfillmentLine("line-1", "sku-1",
                                new BigDecimal("12.500"), new BigDecimal("10.000"),
                                new BigDecimal("8.000"), new BigDecimal("6.000"), "kg"),
                        new FulfillmentLine("line-2", "sku-2",
                                new BigDecimal("2"), new BigDecimal("2"),
                                new BigDecimal("2"), new BigDecimal("2"), "each")),
                "legacy-shipment-ref",
                created,
                updated,
                7);

        FulfillmentOrder restored = JdbcFulfillmentRepository.decode(
                JdbcFulfillmentRepository.encode(order));

        assertEquals(order, restored);
        assertEquals(order.lines(), restored.lines());
        assertEquals("legacy-shipment-ref", restored.shipmentReference());
        assertEquals(7, restored.version());
    }

    @Test
    void rejectsCorruptSnapshotInsteadOfReturningPartialAggregate() {
        assertThrows(IllegalStateException.class, () -> JdbcFulfillmentRepository.decode("not-a-valid-snapshot"));
    }
}
