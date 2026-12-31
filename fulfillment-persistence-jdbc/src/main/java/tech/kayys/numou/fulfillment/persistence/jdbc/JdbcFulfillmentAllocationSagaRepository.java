package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.AllocationSagaStatus;
import tech.kayys.numou.fulfillment.application.FulfillmentAllocationSaga;
import tech.kayys.numou.fulfillment.application.FulfillmentAllocationSagaRepository;
import tech.kayys.numou.fulfillment.application.FulfillmentConcurrencyException;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** PostgreSQL persistence for tenant-scoped allocation saga progress and recovery scans. */
public final class JdbcFulfillmentAllocationSagaRepository implements FulfillmentAllocationSagaRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentAllocationSagaRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public FulfillmentAllocationSaga beginOrLoad(String tenantId, String workflowKey, String orderId,
                                                 String warehouseReference, String requestFingerprint, Instant reservationExpiresAt) {
        String tenant = required(tenantId, "tenantId", 160);
        String workflow = required(workflowKey, "workflowKey", 200);
        String order = required(orderId, "orderId", 160);
        String warehouse = required(warehouseReference, "warehouseReference", 200);
        String fingerprint = required(requestFingerprint, "requestFingerprint", 64);
        if (!fingerprint.matches("[0-9a-fA-F]{64}")) throw new IllegalArgumentException("requestFingerprint must be a SHA-256 hex digest");
        Objects.requireNonNull(reservationExpiresAt, "reservationExpiresAt is required");
        reservationExpiresAt = reservationExpiresAt.truncatedTo(ChronoUnit.MICROS);
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                advisoryLock(c, tenant + ":allocation-workflow:" + workflow);
                advisoryLock(c, tenant + ":allocation-order:" + order);
                FulfillmentAllocationSaga existing = readOne(c, tenant, workflow);
                if (existing != null) {
                    assertSameInputs(existing, order, warehouse, fingerprint, reservationExpiresAt);
                    c.commit();
                    return existing;
                }
                try (PreparedStatement p = c.prepareStatement("""
                        SELECT 1 FROM fulfillment_allocation_saga
                         WHERE tenant_id=? AND order_id=?
                           AND status NOT IN ('COMPLETED','COMPENSATED')
                         LIMIT 1
                        """)) {
                    p.setString(1, tenant);
                    p.setString(2, order);
                    try (ResultSet rs = p.executeQuery()) {
                        if (rs.next()) throw new IllegalStateException("another allocation saga is active");
                    }
                }
                FulfillmentAllocationSaga created = FulfillmentAllocationSaga.start(
                        tenant, workflow, order, warehouse, fingerprint, reservationExpiresAt);
                try (PreparedStatement p = c.prepareStatement("""
                        INSERT INTO fulfillment_allocation_saga
                            (tenant_id,workflow_key,order_id,warehouse_reference,request_fingerprint,reservation_expires_at,
                             status,aggregate_version,created_at,updated_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?)
                        """)) {
                    bindSaga(p, created);
                    p.executeUpdate();
                }
                c.commit();
                return created;
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState())) {
                    throw new FulfillmentConcurrencyException("Concurrent allocation saga creation conflicted");
                }
                if ("23503".equals(sql.getSQLState())) {
                    throw new IllegalArgumentException("Fulfillment order does not exist for tenant", sql);
                }
                throw failure("begin or load allocation saga", sql);
            } finally {
                resetAutoCommit(c);
            }
        } catch (SQLException e) {
            throw failure("open allocation saga transaction", e);
        }
    }

    @Override
    public Optional<FulfillmentAllocationSaga> find(String tenantId, String workflowKey) {
        String tenant = required(tenantId, "tenantId", 160);
        String workflow = required(workflowKey, "workflowKey", 200);
        try (Connection c = dataSource.getConnection()) {
            c.setReadOnly(true);
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            FulfillmentAllocationSaga saga = readOne(c, tenant, workflow);
            c.commit();
            return Optional.ofNullable(saga);
        } catch (SQLException e) {
            throw failure("find allocation saga", e);
        }
    }

    @Override
    public List<FulfillmentAllocationSaga> findRecoverable(String tenantId, Instant updatedBefore, int limit) {
        String tenant = required(tenantId, "tenantId", 160);
        Objects.requireNonNull(updatedBefore, "updatedBefore is required");
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be between 1 and 500");
        try (Connection c = dataSource.getConnection()) {
            c.setReadOnly(true);
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            List<String> keys = new ArrayList<>();
            try (PreparedStatement p = c.prepareStatement("""
                    SELECT workflow_key FROM fulfillment_allocation_saga
                     WHERE tenant_id=? AND updated_at<=?
                       AND status NOT IN ('COMPLETED','COMPENSATED')
                     ORDER BY updated_at,workflow_key
                     LIMIT ?
                    """)) {
                p.setString(1, tenant);
                p.setTimestamp(2, Timestamp.from(updatedBefore));
                p.setInt(3, limit);
                try (ResultSet rs = p.executeQuery()) {
                    while (rs.next()) keys.add(rs.getString(1));
                }
            }
            List<FulfillmentAllocationSaga> result = new ArrayList<>(keys.size());
            for (String key : keys) {
                FulfillmentAllocationSaga saga = readOne(c, tenant, key);
                if (saga != null) result.add(saga);
            }
            c.commit();
            return List.copyOf(result);
        } catch (SQLException e) {
            throw failure("find recoverable allocation sagas", e);
        }
    }

    @Override
    public FulfillmentAllocationSaga save(FulfillmentAllocationSaga candidate, long expectedVersion) {
        Objects.requireNonNull(candidate, "candidate is required");
        if (expectedVersion < 1 || candidate.version() != expectedVersion + 1) {
            throw new IllegalArgumentException("Candidate version must equal expectedVersion + 1");
        }
        String tenant = required(candidate.tenantId(), "tenantId", 160);
        String workflow = required(candidate.workflowKey(), "workflowKey", 200);
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                advisoryLock(c, tenant + ":allocation-workflow:" + workflow);
                FulfillmentAllocationSaga current = readOne(c, tenant, workflow);
                if (current == null || current.version() != expectedVersion) {
                    throw new FulfillmentConcurrencyException("Allocation saga version changed");
                }
                validateRevision(current, candidate);
                try (PreparedStatement p = c.prepareStatement("""
                        UPDATE fulfillment_allocation_saga
                           SET status=?,aggregate_version=?,updated_at=?
                         WHERE tenant_id=? AND workflow_key=? AND aggregate_version=?
                        """)) {
                    p.setString(1, candidate.status().name());
                    p.setLong(2, candidate.version());
                    p.setTimestamp(3, Timestamp.from(candidate.updatedAt()));
                    p.setString(4, tenant);
                    p.setString(5, workflow);
                    p.setLong(6, expectedVersion);
                    if (p.executeUpdate() != 1) throw new FulfillmentConcurrencyException("Allocation saga version changed");
                }
                try (PreparedStatement p = c.prepareStatement("""
                        INSERT INTO fulfillment_allocation_saga_reservation
                            (tenant_id,workflow_key,line_id,reservation_id,recorded_at)
                        VALUES (?,?,?,?,?)
                        """)) {
                    for (Map.Entry<String, String> entry : candidate.reservationIdsByLine().entrySet()) {
                        if (current.reservationIdsByLine().containsKey(entry.getKey())) continue;
                        p.setString(1, tenant);
                        p.setString(2, workflow);
                        p.setString(3, entry.getKey());
                        p.setString(4, entry.getValue());
                        p.setTimestamp(5, Timestamp.from(candidate.updatedAt()));
                        p.addBatch();
                    }
                    p.executeBatch();
                }
                c.commit();
                return candidate;
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState())) {
                    throw new FulfillmentConcurrencyException("Allocation reservation identity conflicts");
                }
                throw failure("save allocation saga", sql);
            } finally {
                resetAutoCommit(c);
            }
        } catch (SQLException e) {
            throw failure("open allocation saga save transaction", e);
        }
    }

    private static FulfillmentAllocationSaga readOne(Connection c, String tenant, String workflow) throws SQLException {
        String order;
        String warehouse;
        String fingerprint;
        Instant expires;
        AllocationSagaStatus status;
        Instant created;
        Instant updated;
        long version;
        try (PreparedStatement p = c.prepareStatement("""
                SELECT order_id,warehouse_reference,request_fingerprint,reservation_expires_at,status,
                       created_at,updated_at,aggregate_version
                  FROM fulfillment_allocation_saga
                 WHERE tenant_id=? AND workflow_key=?
                """)) {
            p.setString(1, tenant);
            p.setString(2, workflow);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) return null;
                order = rs.getString(1);
                warehouse = rs.getString(2);
                fingerprint = rs.getString(3);
                expires = rs.getTimestamp(4).toInstant();
                status = AllocationSagaStatus.valueOf(rs.getString(5));
                created = rs.getTimestamp(6).toInstant();
                updated = rs.getTimestamp(7).toInstant();
                version = rs.getLong(8);
            }
        }
        Map<String, String> reservations = new LinkedHashMap<>();
        try (PreparedStatement p = c.prepareStatement("""
                SELECT line_id,reservation_id FROM fulfillment_allocation_saga_reservation
                 WHERE tenant_id=? AND workflow_key=? ORDER BY line_id
                """)) {
            p.setString(1, tenant);
            p.setString(2, workflow);
            try (ResultSet rs = p.executeQuery()) {
                while (rs.next()) reservations.put(rs.getString(1), rs.getString(2));
            }
        }
        return new FulfillmentAllocationSaga(tenant, workflow, order, warehouse, fingerprint, expires,
                status, reservations, created, updated, version);
    }

    private static void validateRevision(FulfillmentAllocationSaga current, FulfillmentAllocationSaga candidate) {
        if (!current.orderId().equals(candidate.orderId())
                || !current.warehouseReference().equals(candidate.warehouseReference())
                || !current.requestFingerprint().equals(candidate.requestFingerprint())
                || !current.reservationExpiresAt().equals(candidate.reservationExpiresAt())
                || !current.createdAt().equals(candidate.createdAt())
                || candidate.updatedAt().isBefore(current.updatedAt())) {
            throw new IllegalArgumentException("Allocation saga identity and immutable inputs cannot change");
        }
        if (candidate.status() != current.status()) {
            current.transition(candidate.status());
        }
        boolean addsReservations = !candidate.reservationIdsByLine().keySet()
                .equals(current.reservationIdsByLine().keySet());
        if (addsReservations && current.status() != AllocationSagaStatus.RESERVING) {
            throw new IllegalArgumentException("Reservations may only be appended while RESERVING");
        }
        for (Map.Entry<String, String> entry : current.reservationIdsByLine().entrySet()) {
            if (!entry.getValue().equals(candidate.reservationIdsByLine().get(entry.getKey()))) {
                throw new IllegalArgumentException("Recorded reservation identities cannot change");
            }
        }
        if (!candidate.reservationIdsByLine().keySet().containsAll(current.reservationIdsByLine().keySet())) {
            throw new IllegalArgumentException("Recorded reservations cannot be removed");
        }
    }

    private static void assertSameInputs(FulfillmentAllocationSaga existing, String order,
                                         String warehouse, String fingerprint, Instant expires) {
        if (!existing.orderId().equals(order) || !existing.warehouseReference().equals(warehouse)
                || !existing.requestFingerprint().equals(fingerprint)
                || !existing.reservationExpiresAt().equals(expires)) {
            throw new IllegalStateException("workflow key reused with different allocation inputs");
        }
    }

    private static void bindSaga(PreparedStatement p, FulfillmentAllocationSaga saga) throws SQLException {
        p.setString(1, saga.tenantId());
        p.setString(2, saga.workflowKey());
        p.setString(3, saga.orderId());
        p.setString(4, saga.warehouseReference());
        p.setString(5, saga.requestFingerprint());
        p.setTimestamp(6, Timestamp.from(saga.reservationExpiresAt()));
        p.setString(7, saga.status().name());
        p.setLong(8, saga.version());
        p.setTimestamp(9, Timestamp.from(saga.createdAt()));
        p.setTimestamp(10, Timestamp.from(saga.updatedAt()));
    }

    private static void advisoryLock(Connection c, String key) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            p.setString(1, key);
            p.execute();
        }
    }

    private static String required(String value, String label, int max) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty() || normalized.length() > max) {
            throw new IllegalArgumentException(label + " must be non-blank and at most " + max + " characters");
        }
        return normalized;
    }

    private static void rollback(Connection c, Exception cause) {
        try { c.rollback(); } catch (SQLException rollback) { cause.addSuppressed(rollback); }
    }

    private static void resetAutoCommit(Connection c) {
        try { c.setAutoCommit(true); } catch (SQLException ignored) { }
    }

    private static RuntimeException failure(String operation, SQLException e) {
        return new IllegalStateException("Unable to " + operation + ": " + e.getMessage(), e);
    }
}
