package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxLeaseLostException;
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
class JdbcFulfillmentOutboxRepositoryPostgresTest {
    private static final Instant NOW = Instant.parse("2026-12-30T12:00:00Z");

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static DataSource dataSource;
    private JdbcFulfillmentOutboxRepository repository;

    @BeforeAll
    static void migrate() throws Exception {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        applyMigration(ds, "/db/migration/V1__fulfillment_order_transactional_persistence.sql");
        applyMigration(ds, "/db/migration/V4__fulfillment_outbox_delivery_state.sql");
    }

    @BeforeEach
    void setUp() throws Exception {
        repository = new JdbcFulfillmentOutboxRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_outbox_event");
        }
    }

    @Test
    void concurrentWorkersReceiveDisjointLeasedBatches() throws Exception {
        insert("event-1");
        insert("event-2");
        insert("event-3");

        List<FulfillmentOutboxMessage> first = repository.claimBatch(
                "worker-a", 2, Duration.ofSeconds(30), NOW);
        List<FulfillmentOutboxMessage> second = repository.claimBatch(
                "worker-b", 2, Duration.ofSeconds(30), NOW);

        assertEquals(2, first.size());
        assertEquals(1, second.size());
        assertTrue(first.stream().noneMatch(a -> second.stream()
                .anyMatch(b -> b.eventId().equals(a.eventId()))));
        assertTrue(first.stream().allMatch(m -> m.deliveryAttempt() == 1));
        assertEquals(0, repository.claimBatch("worker-c", 10, Duration.ofSeconds(30), NOW).size());
    }

    @Test
    void expiredLeaseCanBeReclaimedAndOldWorkerCannotAcknowledge() throws Exception {
        insert("event-lease");
        FulfillmentOutboxMessage first = repository.claimBatch(
                "worker-old", 1, Duration.ofSeconds(5), NOW).getFirst();
        Instant reclaimedAt = NOW.plusSeconds(6);
        FulfillmentOutboxMessage second = repository.claimBatch(
                "worker-new", 1, Duration.ofSeconds(5), reclaimedAt).getFirst();

        assertEquals(first.eventId(), second.eventId());
        assertEquals(2, second.deliveryAttempt());
        assertThrows(FulfillmentOutboxLeaseLostException.class,
                () -> repository.markPublished(first.eventId(), "worker-old", reclaimedAt));
        repository.markPublished(second.eventId(), "worker-new", reclaimedAt);
        assertEquals(1, count("published_at IS NOT NULL"));
    }

    @Test
    void retryDelayIsHonoredAndPoisonEventCanBeDeadLettered() throws Exception {
        insert("event-retry");
        FulfillmentOutboxMessage first = repository.claimBatch(
                "worker-a", 1, Duration.ofSeconds(30), NOW).getFirst();
        Instant retryAt = NOW.plusSeconds(10);
        repository.scheduleRetry(first.eventId(), "worker-a", NOW, retryAt, "temporary broker failure");

        assertTrue(repository.claimBatch("worker-b", 1, Duration.ofSeconds(30),
                retryAt.minusSeconds(1)).isEmpty());

        FulfillmentOutboxMessage second = repository.claimBatch(
                "worker-b", 1, Duration.ofSeconds(30), retryAt).getFirst();
        assertEquals(2, second.deliveryAttempt());
        repository.deadLetter(second.eventId(), "worker-b", retryAt.plusSeconds(1), "maximum attempts reached");

        assertTrue(repository.claimBatch("worker-c", 10, Duration.ofDays(1),
                retryAt.plus(Duration.ofDays(1))).isEmpty());
        assertEquals(1, count("dead_lettered_at IS NOT NULL"));
        assertEquals("maximum attempts reached", text("dead_letter_reason"));
    }

    private static void insert(String id) throws Exception {
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,"
                        + "event_type,payload,occurred_at) VALUES(?,?,?,?,?,?,?)")) {
            p.setString(1, id);
            p.setString(2, "tenant-a");
            p.setString(3, "aggregate-a");
            p.setLong(4, 1);
            p.setString(5, "fulfillment.test.v1");
            p.setString(6, "{}");
            p.setTimestamp(7, Timestamp.from(NOW));
            p.executeUpdate();
        }
    }

    private static int count(String predicate) throws Exception {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT count(*) FROM fulfillment_outbox_event WHERE " + predicate)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static String text(String column) throws Exception {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT " + column + " FROM fulfillment_outbox_event LIMIT 1")) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static void applyMigration(DataSource ds, String resource) throws Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentOutboxRepositoryPostgresTest.class.getResourceAsStream(resource)) {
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
