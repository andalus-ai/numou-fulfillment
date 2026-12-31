package tech.kayys.numou.fulfillment.persistence.jdbc;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.fulfillment.application.AllocationSagaStatus;
import tech.kayys.numou.fulfillment.application.FulfillmentAllocationSaga;
import tech.kayys.numou.fulfillment.application.FulfillmentConcurrencyException;

import javax.sql.DataSource;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class JdbcFulfillmentAllocationSagaRepositoryPostgresTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static DataSource dataSource;
    private JdbcFulfillmentAllocationSagaRepository repository;

    @BeforeAll
    static void migrate() throws Exception {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        applyMigration(ds, "/db/migration/V1__fulfillment_order_transactional_persistence.sql");
        applyMigration(ds, "/db/migration/V6__fulfillment_allocation_saga_recovery.sql");
    }

    @BeforeEach
    void setUp() throws Exception {
        repository = new JdbcFulfillmentAllocationSagaRepository(dataSource);
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE fulfillment_allocation_saga_reservation, fulfillment_allocation_saga, fulfillment_order CASCADE");
            s.execute("""
                    INSERT INTO fulfillment_order
                        (tenant_id,fulfillment_order_id,aggregate_version,snapshot_payload,created_at,updated_at)
                    VALUES ('tenant-a','order-a',1,'snapshot',now(),now())
                    """);
        }
    }

    @Test
    void persistsWorkflowInputsAndReservationsAcrossRepositoryInstances() {
        Instant expires = Instant.now().plusSeconds(3600);
        FulfillmentAllocationSaga started = repository.beginOrLoad(
                "tenant-a", "workflow-a", "order-a", "warehouse-a", "a".repeat(64), expires);
        FulfillmentAllocationSaga withReservation = started.withReservation("line-a", "reservation-a");
        repository.save(withReservation, started.version());

        JdbcFulfillmentAllocationSagaRepository restarted = new JdbcFulfillmentAllocationSagaRepository(dataSource);
        FulfillmentAllocationSaga recovered = restarted.find("tenant-a", "workflow-a").orElseThrow();

        assertEquals("warehouse-a", recovered.warehouseReference());
        assertEquals(expires.truncatedTo(ChronoUnit.MICROS), recovered.reservationExpiresAt());
        assertEquals(2, recovered.version());
        assertEquals(Map.of("line-a", "reservation-a"), recovered.reservationIdsByLine());
        assertEquals(1, restarted.findRecoverable("tenant-a", Instant.now().plusSeconds(1), 20).size());
    }

    @Test
    void workflowKeyCannotBeReusedWithDifferentImmutableInputs() {
        Instant expires = Instant.now().plusSeconds(3600);
        repository.beginOrLoad("tenant-a", "workflow-a", "order-a", "warehouse-a", "a".repeat(64), expires);

        assertThrows(IllegalStateException.class, () -> repository.beginOrLoad(
                "tenant-a", "workflow-a", "order-a", "warehouse-b", "a".repeat(64), expires));
        assertThrows(IllegalStateException.class, () -> repository.beginOrLoad(
                "tenant-a", "workflow-a", "order-a", "warehouse-a", "a".repeat(64), expires.plusSeconds(1)));
        assertThrows(IllegalStateException.class, () -> repository.beginOrLoad(
                "tenant-a", "workflow-a", "order-a", "warehouse-a", "b".repeat(64), expires));
    }

    @Test
    void tenantScopeAndActiveOrderUniquenessAreEnforced() {
        Instant expires = Instant.now().plusSeconds(3600);
        repository.beginOrLoad("tenant-a", "workflow-a", "order-a", "warehouse-a", "a".repeat(64), expires);

        assertTrue(repository.find("tenant-b", "workflow-a").isEmpty());
        assertThrows(IllegalStateException.class, () -> repository.beginOrLoad(
                "tenant-a", "workflow-b", "order-a", "warehouse-a", "a".repeat(64), expires));
    }

    @Test
    void optimisticVersionAndTerminalRecoveryFilteringAreEnforced() {
        Instant expires = Instant.now().plusSeconds(3600);
        FulfillmentAllocationSaga saga = repository.beginOrLoad(
                "tenant-a", "workflow-a", "order-a", "warehouse-a", "a".repeat(64), expires);
        FulfillmentAllocationSaga ready = saga.transition(AllocationSagaStatus.RESERVATIONS_READY);
        repository.save(ready, saga.version());

        assertThrows(FulfillmentConcurrencyException.class, () -> repository.save(ready, saga.version()));

        FulfillmentAllocationSaga confirming = ready.transition(AllocationSagaStatus.CONFIRMING);
        repository.save(confirming, ready.version());
        FulfillmentAllocationSaga completed = confirming.transition(AllocationSagaStatus.COMPLETED);
        repository.save(completed, confirming.version());

        assertTrue(repository.findRecoverable("tenant-a", Instant.now().plusSeconds(1), 20).isEmpty());
        assertEquals(AllocationSagaStatus.COMPLETED,
                repository.find("tenant-a", "workflow-a").orElseThrow().status());
    }

    private static void applyMigration(DataSource ds, String resource) throws Exception {
        String sql;
        try (InputStream in = JdbcFulfillmentAllocationSagaRepositoryPostgresTest.class.getResourceAsStream(resource)) {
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
