package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.postgresql.ds.PGSimpleDataSource;
import tech.kayys.numou.fulfillment.application.FulfillmentCommandKey;
import tech.kayys.numou.fulfillment.application.FulfillmentLogisticsHandoffCreateResult;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxEvent;
import tech.kayys.numou.fulfillment.domain.FulfillmentLine;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class JdbcFulfillmentLogisticsHandoffRepositoryPostgresTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static DataSource dataSource;
    private JdbcFulfillmentLogisticsHandoffRepository repository;

    @BeforeAll
    static void migrate() throws Exception {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        applyMigration(ds, "/db/migration/V1__fulfillment_order_transactional_persistence.sql");
        applyMigration(ds, "/db/migration/V2__fulfillment_logistics_handoff_persistence.sql");
        applyMigration(ds, "/db/migration/V3__fulfillment_external_event_inbox_and_cursors.sql");
    }

    @BeforeEach
    void setUp() throws Exception {
        repository = new JdbcFulfillmentLogisticsHandoffRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_external_event_inbox, fulfillment_external_event_cursor, "
                    + "fulfillment_logistics_event_receipt, fulfillment_handoff_command_receipt, "
                    + "fulfillment_logistics_handoff, fulfillment_outbox_event, "
                    + "fulfillment_command_receipt, fulfillment_order CASCADE");
        }
    }

    @Test
    void createsHandoffOutboxAndReceiptAtomicallyAndReturnsOriginalOnRetry() throws Exception {
        FulfillmentOrder order = seedOrder("tenant-a", "order-a");
        Instant requestedAt = Instant.parse("2026-12-30T10:00:00Z");
        FulfillmentLogisticsHandoff first = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-original", order.id(), "warehouse-work-a", requestedAt);
        FulfillmentOutboxEvent firstEvent = outbox("event-original", first);
        FulfillmentCommandKey key = new FulfillmentCommandKey("request-logistics-1");

        FulfillmentLogisticsHandoffCreateResult created = repository.create(
                first, key, "a".repeat(64), firstEvent);
        assertFalse(created.replayed());
        assertEquals(first, repository.find("tenant-a", first.handoffRequestId()).orElseThrow());
        assertTrue(repository.find("tenant-b", first.handoffRequestId()).isEmpty());

        FulfillmentLogisticsHandoff retryCandidate = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-new-random-id", order.id(), "warehouse-work-a", requestedAt.plusSeconds(10));
        FulfillmentLogisticsHandoffCreateResult replay = repository.create(
                retryCandidate, key, "a".repeat(64), outbox("event-retry-not-used", retryCandidate));

        assertTrue(replay.replayed());
        assertEquals(first, replay.handoff());
        assertEquals(1, count("fulfillment_logistics_handoff"));
        assertEquals(1, count("fulfillment_handoff_command_receipt"));
        assertEquals(1, count("fulfillment_outbox_event"));
    }

    @Test
    void rollsBackHandoffAndReceiptWhenOutboxAppendFails() throws Exception {
        FulfillmentOrder order = seedOrder("tenant-a", "order-b");
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at) "
                        + "VALUES(?,?,?,?,?,?,?)")) {
            p.setString(1, "event-conflict");
            p.setString(2, "tenant-a");
            p.setString(3, "unrelated-aggregate");
            p.setLong(4, 1);
            p.setString(5, "test.existing.v1");
            p.setString(6, "{}");
            p.setTimestamp(7, java.sql.Timestamp.from(Instant.now()));
            p.executeUpdate();
        }

        FulfillmentLogisticsHandoff handoff = FulfillmentLogisticsHandoff.request(
                "tenant-a", "handoff-rollback", order.id(), "warehouse-work-b");
        assertThrows(IllegalStateException.class, () -> repository.create(
                handoff, new FulfillmentCommandKey("request-logistics-rollback"),
                "b".repeat(64), outbox("event-conflict", handoff)));

        assertTrue(repository.find("tenant-a", handoff.handoffRequestId()).isEmpty());
        assertEquals(0, count("fulfillment_handoff_command_receipt"));
        assertEquals(1, count("fulfillment_outbox_event"));
    }

    private static FulfillmentOrder seedOrder(String tenant, String reference) throws Exception {
        FulfillmentOrder order = FulfillmentOrder.request(tenant, reference, List.of(
                new FulfillmentLine("line-1", "sku-1", BigDecimal.TEN,
                        BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, "each")));
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_order(tenant_id,fulfillment_order_id,aggregate_version,snapshot_payload,created_at,updated_at) "
                        + "VALUES(?,?,?,?,?,?)")) {
            p.setString(1, tenant);
            p.setString(2, order.id().value());
            p.setLong(3, order.version());
            p.setString(4, JdbcFulfillmentRepository.encode(order));
            p.setTimestamp(5, java.sql.Timestamp.from(order.createdAt()));
            p.setTimestamp(6, java.sql.Timestamp.from(order.updatedAt()));
            p.executeUpdate();
        }
        return order;
    }

    private static FulfillmentOutboxEvent outbox(String eventId, FulfillmentLogisticsHandoff handoff) {
        return new FulfillmentOutboxEvent(eventId, handoff.tenantId(), handoff.handoffRequestId(),
                handoff.version(), "fulfillment.logistics-handoff-requested.v1", "{}", Instant.now());
    }

    private static int count(String table) throws Exception {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static void applyMigration(DataSource ds, String resource) throws IOException, Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentLogisticsHandoffRepositoryPostgresTest.class.getResourceAsStream(resource)) {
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
