package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxHealthSnapshot;

import javax.sql.DataSource;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class JdbcFulfillmentOutboxHealthRepositoryPostgresTest {
    private static final Instant NOW = Instant.parse("2027-01-01T12:00:00Z");
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    private static DataSource dataSource;
    private JdbcFulfillmentOutboxHealthRepository repository;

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
        repository = new JdbcFulfillmentOutboxHealthRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_outbox_event");
        }
        insert("ready", "tenant-a", NOW.minusSeconds(300), NOW.minusSeconds(1), null, null, null);
        insert("retry", "tenant-a", NOW.minusSeconds(200), NOW.plusSeconds(60), null, null, null);
        insert("leased", "tenant-a", NOW.minusSeconds(150), NOW.minusSeconds(1), "worker", NOW.plusSeconds(30), null);
        insert("expired", "tenant-a", NOW.minusSeconds(100), NOW.minusSeconds(1), "worker-old", NOW.minusSeconds(10), null);
        insert("dead", "tenant-a", NOW.minusSeconds(500), NOW.minusSeconds(1), null, null, NOW.minusSeconds(20));
        insert("other", "tenant-b", NOW.minusSeconds(900), NOW.minusSeconds(1), null, null, null);
    }

    @Test
    void reportsTenantScopedCountsAndAges() {
        FulfillmentOutboxHealthSnapshot snapshot = repository.snapshot("tenant-a", NOW);
        assertEquals(4, snapshot.pending());
        assertEquals(1, snapshot.readyToDispatch());
        assertEquals(1, snapshot.retryWaiting());
        assertEquals(1, snapshot.activelyLeased());
        assertEquals(1, snapshot.expiredLeases());
        assertEquals(1, snapshot.deadLettered());
        assertEquals(300, snapshot.oldestPendingAge().toSeconds());
        assertEquals(20, snapshot.oldestDeadLetterAge().toSeconds());

        FulfillmentOutboxHealthSnapshot other = repository.snapshot("tenant-b", NOW);
        assertEquals(1, other.pending());
        assertEquals(0, other.deadLettered());
    }

    private static void insert(String id, String tenant, Instant occurred, Instant nextAttempt,
                               String owner, Instant leaseUntil, Instant deadAt) throws Exception {
        String sql = """
                INSERT INTO fulfillment_outbox_event
                    (event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at,
                     next_attempt_at,claim_owner,claim_until,dead_lettered_at,dead_letter_reason,delivery_attempts)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """;
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, id); p.setString(2, tenant); p.setString(3, "aggregate");
            p.setLong(4, 1); p.setString(5, "fulfillment.test.v1"); p.setString(6, "{}");
            p.setTimestamp(7, Timestamp.from(occurred)); p.setTimestamp(8, Timestamp.from(nextAttempt));
            p.setString(9, owner);
            p.setTimestamp(10, leaseUntil == null ? null : Timestamp.from(leaseUntil));
            p.setTimestamp(11, deadAt == null ? null : Timestamp.from(deadAt));
            p.setString(12, deadAt == null ? null : "poison event"); p.setInt(13, deadAt == null ? 0 : 5);
            p.executeUpdate();
        }
    }

    private static void applyMigration(DataSource ds, String resource) throws Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentOutboxHealthRepositoryPostgresTest.class.getResourceAsStream(resource)) {
            if (in == null) throw new IllegalStateException("Missing migration resource " + resource);
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            for (String statement : sql.split(";")) if (!statement.isBlank()) s.execute(statement);
        }
    }
}
