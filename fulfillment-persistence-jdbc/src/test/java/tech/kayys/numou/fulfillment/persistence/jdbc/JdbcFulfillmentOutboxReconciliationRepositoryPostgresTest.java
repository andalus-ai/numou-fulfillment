package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxDeadLetter;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxMessage;

import javax.sql.DataSource;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class JdbcFulfillmentOutboxReconciliationRepositoryPostgresTest {
    private static final Instant NOW = Instant.parse("2027-01-01T12:00:00Z");
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    private static DataSource dataSource;
    private JdbcFulfillmentOutboxReconciliationRepository reconciliation;
    private JdbcFulfillmentOutboxRepository outbox;

    @BeforeAll
    static void migrate() throws Exception {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        applyMigration(ds, "/db/migration/V1__fulfillment_order_transactional_persistence.sql");
        applyMigration(ds, "/db/migration/V4__fulfillment_outbox_delivery_state.sql");
        applyMigration(ds, "/db/migration/V5__fulfillment_outbox_reconciliation_audit.sql");
    }

    @BeforeEach
    void setUp() throws Exception {
        reconciliation = new JdbcFulfillmentOutboxReconciliationRepository(dataSource);
        outbox = new JdbcFulfillmentOutboxRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_outbox_replay_audit,fulfillment_outbox_event RESTART IDENTITY");
        }
    }

    @Test
    void listsOnlyTenantDeadLettersAndReplaysWithOriginalStableEventId() throws Exception {
        insert("dead-a", "tenant-a");
        insert("dead-b", "tenant-b");
        deadLetter("dead-a");
        deadLetter("dead-b");

        List<FulfillmentOutboxDeadLetter> visible = reconciliation.findDeadLetters("tenant-a", 10);
        assertEquals(1, visible.size());
        assertEquals("dead-a", visible.getFirst().eventId());
        assertEquals("broker unavailable", visible.getFirst().reason());

        reconciliation.replayDeadLetter("tenant-a", "dead-a", "operator-1",
                "Broker recovered; replay approved", NOW.plusSeconds(10));

        assertTrue(reconciliation.findDeadLetters("tenant-a", 10).isEmpty());
        assertEquals(1, auditCount("tenant-a", "dead-a"));
        assertEquals("operator-1", auditOperator("tenant-a", "dead-a"));
        List<FulfillmentOutboxMessage> claimed = outbox.claimBatch(
                "worker-replay", 10, Duration.ofSeconds(30), NOW.plusSeconds(10));
        assertEquals(1, claimed.size());
        assertEquals("dead-a", claimed.getFirst().eventId());
        assertEquals(1, claimed.getFirst().deliveryAttempt());
        assertEquals(1, reconciliation.findDeadLetters("tenant-b", 10).size());
    }

    @Test
    void replayRequiresAnExistingUnpublishedDeadLetterAndIsAtomic() throws Exception {
        insert("not-dead", "tenant-a");
        assertThrows(IllegalStateException.class, () -> reconciliation.replayDeadLetter(
                "tenant-a", "not-dead", "operator-1", "not eligible", NOW));
        assertEquals(0, auditCount("tenant-a", "not-dead"));
        assertEquals(0, outbox.claimBatch("worker", 10, Duration.ofSeconds(30), NOW).size());
    }

    private static void insert(String id, String tenant) throws Exception {
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at) VALUES(?,?,?,?,?,?,?)")) {
            p.setString(1, id); p.setString(2, tenant); p.setString(3, "aggregate");
            p.setLong(4, 1); p.setString(5, "fulfillment.test.v1"); p.setString(6, "{}");
            p.setTimestamp(7, Timestamp.from(NOW)); p.executeUpdate();
        }
    }

    private static void deadLetter(String id) throws Exception {
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "UPDATE fulfillment_outbox_event SET dead_lettered_at=?,dead_letter_reason=?,last_error=?,delivery_attempts=4 WHERE event_id=?")) {
            p.setTimestamp(1, Timestamp.from(NOW)); p.setString(2, "broker unavailable");
            p.setString(3, "broker unavailable"); p.setString(4, id); p.executeUpdate();
        }
    }

    private static int auditCount(String tenant, String event) throws Exception {
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "SELECT count(*) FROM fulfillment_outbox_replay_audit WHERE tenant_id=? AND event_id=?")) {
            p.setString(1, tenant); p.setString(2, event);
            try (ResultSet rs = p.executeQuery()) { rs.next(); return rs.getInt(1); }
        }
    }

    private static String auditOperator(String tenant, String event) throws Exception {
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "SELECT operator_id FROM fulfillment_outbox_replay_audit WHERE tenant_id=? AND event_id=?")) {
            p.setString(1, tenant); p.setString(2, event);
            try (ResultSet rs = p.executeQuery()) { rs.next(); return rs.getString(1); }
        }
    }

    private static void applyMigration(DataSource ds, String resource) throws Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentOutboxReconciliationRepositoryPostgresTest.class.getResourceAsStream(resource)) {
            if (in == null) throw new IllegalStateException("Missing migration resource " + resource);
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            for (String statement : sql.split(";")) if (!statement.isBlank()) s.execute(statement);
        }
    }
}
