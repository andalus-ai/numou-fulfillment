package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** PostgreSQL inbox adapter for Warehouse progress projected onto Fulfillment orders. */
public final class JdbcFulfillmentExternalEventRepository implements FulfillmentExternalEventRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentExternalEventRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public Optional<FulfillmentExternalEventCursor> findCursor(
            String tenantId, FulfillmentEventSource source, String sourceAggregateId, String sourceStreamId) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(source, "source is required");
        String aggregate = required(sourceAggregateId, "sourceAggregateId");
        String stream = required(sourceStreamId, "sourceStreamId");
        try (Connection c = dataSource.getConnection()) {
            return JdbcFulfillmentEventStore.findCursor(c, tenant, source, aggregate, stream, false);
        } catch (SQLException e) {
            throw failure("find external event cursor", e);
        }
    }

    @Override
    public FulfillmentCommitResult commitExternalEvent(
            String tenantId,
            FulfillmentOrderId orderId,
            long expectedAggregateVersion,
            FulfillmentOrder candidate,
            FulfillmentCommandKey commandKey,
            String requestFingerprint,
            FulfillmentIntegrationEnvelope envelope,
            long expectedSourceSequence) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(orderId, "orderId is required");
        Objects.requireNonNull(candidate, "candidate is required");
        Objects.requireNonNull(commandKey, "commandKey is required");
        Objects.requireNonNull(envelope, "envelope is required");
        String fingerprint = fingerprint(requestFingerprint);
        JdbcFulfillmentEventStore.assertEnvelopeIdentity(envelope, FulfillmentEventSource.WAREHOUSE);
        if (!tenant.equals(envelope.tenantId()) || !tenant.equals(candidate.tenantId())
                || !orderId.equals(candidate.id()))
            throw new IllegalArgumentException("Event, candidate and transaction tenant/order must match");
        if (expectedAggregateVersion < 1 || candidate.version() != expectedAggregateVersion + 1)
            throw new IllegalArgumentException("Candidate order version must equal expected version + 1");
        if (expectedSourceSequence < 0 || envelope.sourceStreamSequence() != expectedSourceSequence + 1)
            throw new IllegalArgumentException("Event stream sequence must immediately follow expected cursor");

        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                JdbcFulfillmentEventStore.lockStream(c, envelope);
                Optional<String> priorMessage = JdbcFulfillmentEventStore.findMessageFingerprint(c, envelope);
                if (priorMessage.isPresent()) {
                    if (!priorMessage.get().equals(fingerprint))
                        throw new FulfillmentIdempotencyConflictException("External message ID reused with different content");
                    FulfillmentOrder replay = findReceipt(c, tenant, commandKey.value(), fingerprint);
                    c.rollback();
                    return new FulfillmentCommitResult(replay, true);
                }

                JdbcFulfillmentEventStore.assertExpectedSequence(c, envelope, expectedSourceSequence);
                String currentPayload;
                try (PreparedStatement p = c.prepareStatement(
                        "SELECT snapshot_payload FROM fulfillment_order WHERE tenant_id=? AND fulfillment_order_id=? FOR UPDATE")) {
                    p.setString(1, tenant);
                    p.setString(2, orderId.value());
                    try (ResultSet rs = p.executeQuery()) {
                        if (!rs.next()) throw new IllegalArgumentException("Fulfillment order not found for tenant");
                        currentPayload = rs.getString(1);
                    }
                }
                FulfillmentOrder current = JdbcFulfillmentRepository.decode(currentPayload);
                if (current.version() != expectedAggregateVersion)
                    throw new FulfillmentConcurrencyException("Fulfillment order version changed while applying Warehouse event");
                if (!current.id().equals(candidate.id()) || !current.tenantId().equals(candidate.tenantId()))
                    throw new IllegalArgumentException("Candidate aggregate identity does not match stored order");

                String candidatePayload = JdbcFulfillmentRepository.encode(candidate);
                try (PreparedStatement p = c.prepareStatement(
                        "UPDATE fulfillment_order SET aggregate_version=?,snapshot_payload=?,updated_at=? "
                                + "WHERE tenant_id=? AND fulfillment_order_id=? AND aggregate_version=?")) {
                    p.setLong(1, candidate.version());
                    p.setString(2, candidatePayload);
                    p.setTimestamp(3, Timestamp.from(candidate.updatedAt()));
                    p.setString(4, tenant);
                    p.setString(5, orderId.value());
                    p.setLong(6, expectedAggregateVersion);
                    if (p.executeUpdate() != 1)
                        throw new FulfillmentConcurrencyException("Fulfillment order version changed");
                }

                Instant now = Instant.now();
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_command_receipt(tenant_id,command_key,request_fingerprint,"
                                + "fulfillment_order_id,result_version,result_payload,recorded_at) VALUES(?,?,?,?,?,?,?)")) {
                    p.setString(1, tenant);
                    p.setString(2, commandKey.value());
                    p.setString(3, fingerprint);
                    p.setString(4, orderId.value());
                    p.setLong(5, candidate.version());
                    p.setString(6, candidatePayload);
                    p.setTimestamp(7, Timestamp.from(now));
                    p.executeUpdate();
                }

                JdbcFulfillmentEventStore.insertInboxAndAdvanceCursor(c, envelope, fingerprint);
                JdbcFulfillmentEventStore.insertOutbox(c, FulfillmentOutboxEvent.stateChanged(
                        tenant, orderId.value(), candidate.version(),
                        current.status().name(), candidate.status().name()));
                c.commit();
                return new FulfillmentCommitResult(candidate, false);
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState()))
                    throw new FulfillmentConcurrencyException("Concurrent Warehouse event or command committed first");
                throw failure("commit Warehouse external event", sql);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open Warehouse event transaction", e);
        }
    }

    private FulfillmentOrder findReceipt(Connection c, String tenant, String commandKey, String fingerprint)
            throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT request_fingerprint,result_payload FROM fulfillment_command_receipt "
                        + "WHERE tenant_id=? AND command_key=?")) {
            p.setString(1, tenant);
            p.setString(2, commandKey);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next() || !rs.getString(1).equals(fingerprint))
                    throw new IllegalStateException("Inbox message exists without its matching command receipt");
                return JdbcFulfillmentRepository.decode(rs.getString(2));
            }
        }
    }

    private static String fingerprint(String value) {
        String normalized = required(value, "requestFingerprint");
        if (!normalized.matches("[0-9a-fA-F]{64}"))
            throw new IllegalArgumentException("requestFingerprint must be a SHA-256 hex digest");
        return normalized;
    }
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
