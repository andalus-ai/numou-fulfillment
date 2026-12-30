package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.postgresql.ds.PGSimpleDataSource;
import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.*;

import javax.sql.DataSource;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class JdbcFulfillmentExternalEventRepositoriesPostgresTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static DataSource dataSource;
    private JdbcFulfillmentExternalEventRepository warehouseRepository;
    private JdbcFulfillmentLogisticsEventRepository logisticsRepository;
    private JdbcFulfillmentLogisticsHandoffRepository handoffRepository;

    @BeforeAll
    static void migrate() throws Exception {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        for (String migration : List.of(
                "/db/migration/V1__fulfillment_order_transactional_persistence.sql",
                "/db/migration/V2__fulfillment_logistics_handoff_persistence.sql",
                "/db/migration/V3__fulfillment_external_event_inbox_and_cursors.sql")) {
            applyMigration(ds, migration);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        warehouseRepository = new JdbcFulfillmentExternalEventRepository(dataSource);
        logisticsRepository = new JdbcFulfillmentLogisticsEventRepository(dataSource);
        handoffRepository = new JdbcFulfillmentLogisticsHandoffRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_external_event_inbox, fulfillment_external_event_cursor, "
                    + "fulfillment_logistics_event_receipt, fulfillment_handoff_command_receipt, "
                    + "fulfillment_logistics_handoff, fulfillment_outbox_event, "
                    + "fulfillment_command_receipt, fulfillment_order CASCADE");
        }
    }

    @Test
    void warehouseProjectionInboxCursorReceiptAndOutboxCommitAtomicallyAndReplay() throws Exception {
        FulfillmentOrder order = seedAllocatedOrder();
        FulfillmentOrder candidate = order.pick("line-1", BigDecimal.TEN);
        FulfillmentIntegrationEnvelope event = new FulfillmentIntegrationEnvelope(
                "warehouse-message-1", "tenant-a", FulfillmentEventSource.WAREHOUSE,
                "warehouse.work.picked.v1", 1, "warehouse-work-1", 5,
                "warehouse-stream-1", 1, "correlation-1", "causation-1",
                Instant.parse("2026-12-30T11:00:00Z"), "{}");
        FulfillmentCommandKey commandKey = new FulfillmentCommandKey(
                "external:warehouse:warehouse-work-1:warehouse-stream-1:1");

        FulfillmentCommitResult committed = warehouseRepository.commitExternalEvent(
                "tenant-a", order.id(), order.version(), candidate, commandKey,
                "c".repeat(64), event, 0);
        assertFalse(committed.replayed());
        assertEquals(candidate, new JdbcFulfillmentRepository(dataSource)
                .find("tenant-a", order.id()).orElseThrow());
        assertEquals(1, count("fulfillment_external_event_inbox"));
        assertEquals(1, count("fulfillment_external_event_cursor"));
        assertEquals(1, count("fulfillment_command_receipt"));
        assertEquals(1, count("fulfillment_outbox_event"));

        FulfillmentCommitResult replay = warehouseRepository.commitExternalEvent(
                "tenant-a", order.id(), order.version(), candidate, commandKey,
                "c".repeat(64), event, 0);
        assertTrue(replay.replayed());
        assertEquals(candidate, replay.order());
        assertEquals(1, count("fulfillment_external_event_inbox"));
        assertEquals(1, count("fulfillment_outbox_event"));
    }

    @Test
    void logisticsProjectionStoresLogisticsAssignedShipmentIdentityAndAdvancesCursorAtomically() throws Exception {
        FulfillmentOrder order = seedAllocatedOrder();
        FulfillmentLogisticsHandoff handoff = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-1", order.id(), "warehouse-work-1");
        handoffRepository.create(handoff, new FulfillmentCommandKey("handoff-create-1"),
                "d".repeat(64), new FulfillmentOutboxEvent("handoff-outbox-1", "tenant-a",
                        handoff.handoffRequestId(), 1, "fulfillment.logistics-handoff-requested.v1", "{}",
                        Instant.now()));

        FulfillmentLogisticsHandoff candidate = handoff.accept("logistics-shipment-1");
        FulfillmentIntegrationEnvelope event = new FulfillmentIntegrationEnvelope(
                "logistics-message-1", "tenant-a", FulfillmentEventSource.LOGISTICS,
                "logistics.shipment.accepted.v1", 1, "handoff-1", 1,
                "logistics-stream-1", 1, "correlation-2", "causation-2",
                Instant.parse("2026-12-30T11:05:00Z"), "{}");
        FulfillmentCommandKey commandKey = new FulfillmentCommandKey(
                "external:logistics:handoff-1:logistics-stream-1:1");

        FulfillmentLogisticsEventCommitResult committed = logisticsRepository.commitLogisticsEvent(
                "tenant-a", candidate, handoff.version(), commandKey,
                "e".repeat(64), event, 0);

        assertFalse(committed.replayed());
        assertEquals(candidate, logisticsRepository.findHandoff("tenant-a", "handoff-1").orElseThrow());
        assertEquals("logistics-shipment-1",
                logisticsRepository.findHandoff("tenant-a", "handoff-1").orElseThrow().logisticsShipmentId());
        assertEquals(1, count("fulfillment_external_event_inbox"));
        assertEquals(1, count("fulfillment_external_event_cursor"));
        assertEquals(1, count("fulfillment_logistics_event_receipt"));
        assertEquals(2, count("fulfillment_outbox_event"));
    }

    @Test
    void rejectsSameMessageIdWithDifferentFingerprintWithoutAdvancingProjection() throws Exception {
        FulfillmentOrder order = seedAllocatedOrder();
        FulfillmentOrder candidate = order.pick("line-1", BigDecimal.TEN);
        FulfillmentIntegrationEnvelope event = new FulfillmentIntegrationEnvelope(
                "warehouse-message-conflict", "tenant-a", FulfillmentEventSource.WAREHOUSE,
                "warehouse.work.picked.v1", 1, "warehouse-work-1", 5,
                "warehouse-stream-1", 1, "correlation-1", "causation-1", Instant.now(), "{}");
        FulfillmentCommandKey key = new FulfillmentCommandKey(
                "external:warehouse:warehouse-work-1:warehouse-stream-1:1");
        warehouseRepository.commitExternalEvent("tenant-a", order.id(), order.version(), candidate,
                key, "f".repeat(64), event, 0);

        assertThrows(FulfillmentIdempotencyConflictException.class,
                () -> warehouseRepository.commitExternalEvent("tenant-a", order.id(), order.version(),
                        candidate, key, "0".repeat(64), event, 0));
        assertEquals(1, count("fulfillment_external_event_inbox"));
        assertEquals(1, count("fulfillment_external_event_cursor"));
    }

    private static FulfillmentOrder seedAllocatedOrder() throws Exception {
        FulfillmentOrder requested = FulfillmentOrder.request("tenant-a", "order-event-test", List.of(
                new FulfillmentLine("line-1", "sku-1", BigDecimal.TEN,
                        BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, "each")));
        FulfillmentOrder allocated = requested.allocate("line-1", BigDecimal.TEN);
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_order(tenant_id,fulfillment_order_id,aggregate_version,snapshot_payload,created_at,updated_at) "
                        + "VALUES(?,?,?,?,?,?)")) {
            p.setString(1, allocated.tenantId());
            p.setString(2, allocated.id().value());
            p.setLong(3, allocated.version());
            p.setString(4, JdbcFulfillmentRepository.encode(allocated));
            p.setTimestamp(5, Timestamp.from(allocated.createdAt()));
            p.setTimestamp(6, Timestamp.from(allocated.updatedAt()));
            p.executeUpdate();
        }
        return allocated;
    }

    private static int count(String table) throws Exception {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static void applyMigration(DataSource ds, String resource) throws Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentExternalEventRepositoriesPostgresTest.class.getResourceAsStream(resource)) {
            if (in == null) throw new IllegalStateException("Missing migration resource " + resource);
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            for (String statement : sql.split(";")) {
                if (!statement.isBlank()) s.execute(statement);
            }
        }
    }
}
