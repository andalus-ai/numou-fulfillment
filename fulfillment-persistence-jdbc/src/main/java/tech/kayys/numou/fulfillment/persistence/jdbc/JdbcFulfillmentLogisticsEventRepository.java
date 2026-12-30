package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** PostgreSQL inbox adapter for Logistics-owned shipment lifecycle events. */
public final class JdbcFulfillmentLogisticsEventRepository implements FulfillmentLogisticsEventRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentLogisticsEventRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public Optional<FulfillmentLogisticsHandoff> findHandoff(String tenantId, String handoffRequestId) {
        String tenant = required(tenantId, "tenantId");
        String id = required(handoffRequestId, "handoffRequestId");
        try (Connection c = dataSource.getConnection();
             PreparedStatement p = c.prepareStatement(
                     "SELECT snapshot_payload FROM fulfillment_logistics_handoff WHERE tenant_id=? AND handoff_request_id=?")) {
            p.setString(1, tenant);
            p.setString(2, id);
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(JdbcFulfillmentLogisticsHandoffRepository.decode(rs.getString(1)))
                        : Optional.empty();
            }
        } catch (SQLException e) {
            throw failure("find Logistics handoff", e);
        }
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
            throw failure("find Logistics event cursor", e);
        }
    }

    @Override
    public FulfillmentLogisticsEventCommitResult commitLogisticsEvent(
            String tenantId,
            FulfillmentLogisticsHandoff candidate,
            long expectedHandoffVersion,
            FulfillmentCommandKey commandKey,
            String eventFingerprint,
            FulfillmentIntegrationEnvelope envelope,
            long expectedSourceSequence) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(candidate, "candidate is required");
        Objects.requireNonNull(commandKey, "commandKey is required");
        Objects.requireNonNull(envelope, "envelope is required");
        String fingerprint = fingerprint(eventFingerprint);
        JdbcFulfillmentEventStore.assertEnvelopeIdentity(envelope, FulfillmentEventSource.LOGISTICS);
        if (!tenant.equals(envelope.tenantId()) || !tenant.equals(candidate.tenantId())
                || !candidate.handoffRequestId().equals(envelope.sourceAggregateId()))
            throw new IllegalArgumentException("Event, candidate and transaction tenant/handoff must match");
        if (expectedHandoffVersion < 1 || candidate.version() != expectedHandoffVersion + 1)
            throw new IllegalArgumentException("Candidate handoff version must equal expected version + 1");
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
                    FulfillmentLogisticsHandoff replay = findReceipt(c, tenant, commandKey.value(), fingerprint);
                    c.rollback();
                    return new FulfillmentLogisticsEventCommitResult(replay, true);
                }

                JdbcFulfillmentEventStore.assertExpectedSequence(c, envelope, expectedSourceSequence);
                String currentPayload;
                try (PreparedStatement p = c.prepareStatement(
                        "SELECT snapshot_payload FROM fulfillment_logistics_handoff "
                                + "WHERE tenant_id=? AND handoff_request_id=? FOR UPDATE")) {
                    p.setString(1, tenant);
                    p.setString(2, candidate.handoffRequestId());
                    try (ResultSet rs = p.executeQuery()) {
                        if (!rs.next()) throw new IllegalArgumentException("Unknown Logistics handoff for tenant");
                        currentPayload = rs.getString(1);
                    }
                }
                FulfillmentLogisticsHandoff current = JdbcFulfillmentLogisticsHandoffRepository.decode(currentPayload);
                if (current.version() != expectedHandoffVersion)
                    throw new FulfillmentConcurrencyException("Logistics handoff version changed while applying event");
                if (!current.fulfillmentOrderId().equals(candidate.fulfillmentOrderId())
                        || !current.warehouseWorkReference().equals(candidate.warehouseWorkReference()))
                    throw new IllegalArgumentException("Candidate cannot change handoff ownership references");

                String candidatePayload = JdbcFulfillmentLogisticsHandoffRepository.encode(candidate);
                try (PreparedStatement p = c.prepareStatement(
                        "UPDATE fulfillment_logistics_handoff SET aggregate_version=?,status=?,logistics_shipment_id=?,"
                                + "snapshot_payload=?,updated_at=? WHERE tenant_id=? AND handoff_request_id=? AND aggregate_version=?")) {
                    p.setLong(1, candidate.version());
                    p.setString(2, candidate.status().name());
                    p.setString(3, candidate.logisticsShipmentId());
                    p.setString(4, candidatePayload);
                    p.setTimestamp(5, Timestamp.from(candidate.updatedAt()));
                    p.setString(6, tenant);
                    p.setString(7, candidate.handoffRequestId());
                    p.setLong(8, expectedHandoffVersion);
                    if (p.executeUpdate() != 1)
                        throw new FulfillmentConcurrencyException("Logistics handoff version changed");
                }

                Instant now = Instant.now();
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_logistics_event_receipt(tenant_id,command_key,request_fingerprint,"
                                + "handoff_request_id,result_version,result_payload,recorded_at) VALUES(?,?,?,?,?,?,?)")) {
                    p.setString(1, tenant);
                    p.setString(2, commandKey.value());
                    p.setString(3, fingerprint);
                    p.setString(4, candidate.handoffRequestId());
                    p.setLong(5, candidate.version());
                    p.setString(6, candidatePayload);
                    p.setTimestamp(7, Timestamp.from(now));
                    p.executeUpdate();
                }

                JdbcFulfillmentEventStore.insertInboxAndAdvanceCursor(c, envelope, fingerprint);
                JdbcFulfillmentEventStore.insertOutbox(c, FulfillmentOutboxEvent.stateChanged(
                        tenant, candidate.handoffRequestId(), candidate.version(),
                        current.status().name(), candidate.status().name()));
                c.commit();
                return new FulfillmentLogisticsEventCommitResult(candidate, false);
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState()))
                    throw new FulfillmentConcurrencyException("Concurrent Logistics event or command committed first");
                throw failure("commit Logistics external event", sql);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open Logistics event transaction", e);
        }
    }

    private FulfillmentLogisticsHandoff findReceipt(Connection c, String tenant, String commandKey, String fingerprint)
            throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT request_fingerprint,result_payload FROM fulfillment_logistics_event_receipt "
                        + "WHERE tenant_id=? AND command_key=?")) {
            p.setString(1, tenant);
            p.setString(2, commandKey);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next() || !rs.getString(1).equals(fingerprint))
                    throw new IllegalStateException("Inbox message exists without its matching Logistics event receipt");
                return JdbcFulfillmentLogisticsHandoffRepository.decode(rs.getString(2));
            }
        }
    }

    private static String fingerprint(String value) {
        String normalized = required(value, "eventFingerprint");
        if (!normalized.matches("[0-9a-fA-F]{64}"))
            throw new IllegalArgumentException("eventFingerprint must be a SHA-256 hex digest");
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
