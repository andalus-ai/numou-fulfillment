package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.*;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/**
 * PostgreSQL adapter for FulfillmentOrder, command receipts and the transactional outbox.
 * The adapter owns snapshot encoding; domain and application modules remain persistence-neutral.
 */
public final class JdbcFulfillmentRepository implements FulfillmentRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public Optional<FulfillmentOrder> find(String tenantId, FulfillmentOrderId orderId) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(orderId, "orderId is required");
        String sql = "SELECT snapshot_payload FROM fulfillment_order WHERE tenant_id=? AND fulfillment_order_id=?";
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant);
            p.setString(2, orderId.value());
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(decode(rs.getString(1))) : Optional.empty();
            }
        } catch (SQLException e) {
            throw failure("find fulfillment order", e);
        }
    }

    @Override
    public Optional<FulfillmentCommandReceipt> findReceipt(String tenantId, FulfillmentCommandKey commandKey) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(commandKey, "commandKey is required");
        String sql = "SELECT request_fingerprint,result_payload,recorded_at FROM fulfillment_command_receipt "
                + "WHERE tenant_id=? AND command_key=?";
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant);
            p.setString(2, commandKey.value());
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                return Optional.of(new FulfillmentCommandReceipt(tenant, commandKey, rs.getString(1),
                        decode(rs.getString(2)), rs.getTimestamp(3).toInstant()));
            }
        } catch (SQLException e) {
            throw failure("find fulfillment command receipt", e);
        }
    }

    @Override
    public FulfillmentCommitResult commit(String tenantId, long expectedVersion, FulfillmentOrder candidate,
                                          FulfillmentCommandKey commandKey, String requestFingerprint,
                                          List<FulfillmentOutboxEvent> outboxEvents) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(candidate, "candidate is required");
        Objects.requireNonNull(commandKey, "commandKey is required");
        String fingerprint = required(requestFingerprint, "requestFingerprint");
        Objects.requireNonNull(outboxEvents, "outboxEvents are required");
        if (fingerprint.length() != 64 || !fingerprint.matches("[0-9a-fA-F]{64}"))
            throw new IllegalArgumentException("requestFingerprint must be a SHA-256 hex digest");
        if (!tenant.equals(candidate.tenantId()))
            throw new IllegalArgumentException("Candidate tenant does not match transaction tenant");
        if (expectedVersion < 0 || candidate.version() != expectedVersion + 1)
            throw new IllegalArgumentException("Candidate version must equal expectedVersion + 1");
        for (FulfillmentOutboxEvent event : outboxEvents) {
            if (!tenant.equals(event.tenantId()) || !candidate.id().value().equals(event.aggregateId())
                    || event.aggregateVersion() != candidate.version())
                throw new IllegalArgumentException("Outbox event tenant/aggregate/version mismatch");
        }

        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                // Serialize retries of the same tenant-scoped command, including the first
                // insert where SELECT FOR UPDATE cannot lock a row that does not exist.
                try (PreparedStatement lock = c.prepareStatement(
                        "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                    lock.setString(1, tenant + ":" + commandKey.value());
                    lock.execute();
                }
                FulfillmentCommandReceipt existing = receipt(c, tenant, commandKey.value());
                if (existing != null) {
                    if (!existing.requestFingerprint().equals(fingerprint))
                        throw new FulfillmentIdempotencyConflictException("Command key reused with a different request");
                    c.rollback();
                    return new FulfillmentCommitResult(existing.result(), true);
                }

                String snapshot = encode(candidate);
                if (expectedVersion == 0) {
                    try (PreparedStatement p = c.prepareStatement(
                            "INSERT INTO fulfillment_order(tenant_id,fulfillment_order_id,aggregate_version,snapshot_payload,created_at,updated_at) VALUES(?,?,?,?,?,?)")) {
                        p.setString(1, tenant);
                        p.setString(2, candidate.id().value());
                        p.setLong(3, candidate.version());
                        p.setString(4, snapshot);
                        p.setTimestamp(5, Timestamp.from(candidate.createdAt()));
                        p.setTimestamp(6, Timestamp.from(candidate.updatedAt()));
                        p.executeUpdate();
                    }
                } else {
                    try (PreparedStatement p = c.prepareStatement(
                            "UPDATE fulfillment_order SET aggregate_version=?,snapshot_payload=?,updated_at=? "
                                    + "WHERE tenant_id=? AND fulfillment_order_id=? AND aggregate_version=?")) {
                        p.setLong(1, candidate.version());
                        p.setString(2, snapshot);
                        p.setTimestamp(3, Timestamp.from(candidate.updatedAt()));
                        p.setString(4, tenant);
                        p.setString(5, candidate.id().value());
                        p.setLong(6, expectedVersion);
                        if (p.executeUpdate() != 1)
                            throw new FulfillmentConcurrencyException("Fulfillment order version changed");
                    }
                }

                Instant recordedAt = Instant.now();
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_command_receipt(tenant_id,command_key,request_fingerprint,fulfillment_order_id,result_version,result_payload,recorded_at) VALUES(?,?,?,?,?,?,?)")) {
                    p.setString(1, tenant);
                    p.setString(2, commandKey.value());
                    p.setString(3, fingerprint);
                    p.setString(4, candidate.id().value());
                    p.setLong(5, candidate.version());
                    p.setString(6, snapshot);
                    p.setTimestamp(7, Timestamp.from(recordedAt));
                    p.executeUpdate();
                }

                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at) VALUES(?,?,?,?,?,?,?)")) {
                    for (FulfillmentOutboxEvent event : outboxEvents) {
                        p.setString(1, event.eventId());
                        p.setString(2, tenant);
                        p.setString(3, event.aggregateId());
                        p.setLong(4, event.aggregateVersion());
                        p.setString(5, event.eventType());
                        p.setString(6, event.payload());
                        p.setTimestamp(7, Timestamp.from(event.occurredAt()));
                        p.addBatch();
                    }
                    p.executeBatch();
                }
                c.commit();
                return new FulfillmentCommitResult(candidate, false);
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState()))
                    throw new FulfillmentConcurrencyException("Concurrent fulfillment command committed first");
                throw failure("commit fulfillment command", sql);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open fulfillment transaction", e);
        }
    }

    private FulfillmentCommandReceipt receipt(Connection c, String tenant, String key) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT request_fingerprint,result_payload,recorded_at FROM fulfillment_command_receipt "
                        + "WHERE tenant_id=? AND command_key=? FOR UPDATE")) {
            p.setString(1, tenant);
            p.setString(2, key);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) return null;
                return new FulfillmentCommandReceipt(tenant, new FulfillmentCommandKey(key),
                        rs.getString(1), decode(rs.getString(2)), rs.getTimestamp(3).toInstant());
            }
        }
    }

    static String encode(FulfillmentOrder order) {
        List<String> fields = new ArrayList<>(List.of(order.id().value(), order.tenantId(),
                order.externalReference(), order.status().name(), nullable(order.shipmentReference()),
                order.createdAt().toString(), order.updatedAt().toString(),
                Long.toString(order.version()), Integer.toString(order.lines().size())));
        for (FulfillmentLine line : order.lines()) {
            fields.addAll(List.of(line.lineId(), line.itemReference(),
                    line.requestedQuantity().toPlainString(), line.allocatedQuantity().toPlainString(),
                    line.pickedQuantity().toPlainString(), line.packedQuantity().toPlainString(), line.uom()));
        }
        return fields.stream().map(JdbcFulfillmentRepository::b64).reduce((a, b) -> a + "." + b).orElseThrow();
    }

    static FulfillmentOrder decode(String payload) {
        try {
            List<String> f = Arrays.stream(payload.split("\\.", -1))
                    .map(JdbcFulfillmentRepository::unb64).toList();
            if (f.size() < 9) throw new IllegalArgumentException("Snapshot header is incomplete");
            int count = Integer.parseInt(f.get(8));
            if (count < 1 || f.size() != 9 + count * 7)
                throw new IllegalArgumentException("Snapshot line count is invalid");
            List<FulfillmentLine> lines = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int n = 9 + i * 7;
                lines.add(new FulfillmentLine(f.get(n), f.get(n + 1),
                        new BigDecimal(f.get(n + 2)), new BigDecimal(f.get(n + 3)),
                        new BigDecimal(f.get(n + 4)), new BigDecimal(f.get(n + 5)), f.get(n + 6)));
            }
            return new FulfillmentOrder(FulfillmentOrderId.of(f.get(0)), f.get(1), f.get(2),
                    FulfillmentStatus.valueOf(f.get(3)), lines, emptyToNull(f.get(4)),
                    Instant.parse(f.get(5)), Instant.parse(f.get(6)), Long.parseLong(f.get(7)));
        } catch (RuntimeException e) {
            throw new IllegalStateException("Cannot decode fulfillment order snapshot", e);
        }
    }

    private static String b64(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
    private static String unb64(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }
    private static String nullable(String value) { return value == null ? "" : value; }
    private static String emptyToNull(String value) { return value.isEmpty() ? null : value; }
    private static String required(String value, String name) {
        Objects.requireNonNull(value, name + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(name + " must not be blank");
        return normalized;
    }
    private static void rollback(Connection c, Exception cause) {
        try { c.rollback(); } catch (SQLException rollback) { cause.addSuppressed(rollback); }
    }
    private static RuntimeException failure(String operation, SQLException e) {
        return new IllegalStateException("Unable to " + operation + ": " + e.getMessage(), e);
    }
}
