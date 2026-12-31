package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/**
 * PostgreSQL implementation of the Logistics event projection boundary.
 *
 * <p>The handoff projection, immutable inbox record, source cursor, command receipt
 * and downstream outbox record are committed in one transaction. Producer
 * authentication/authorization must already have succeeded in the application layer.</p>
 */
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
        String sql = "SELECT last_applied_sequence,last_message_id,last_fingerprint "
                + "FROM fulfillment_external_event_cursor WHERE tenant_id=? AND source=? "
                + "AND source_aggregate_id=? AND source_stream_id=?";
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            bindStream(p, tenantId, source, sourceAggregateId, sourceStreamId);
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(new FulfillmentExternalEventCursor(
                        tenantId, source, sourceAggregateId, sourceStreamId,
                        rs.getLong(1), rs.getString(2), rs.getString(3))) : Optional.empty();
            }
        } catch (SQLException e) {
            throw failure("read Logistics event cursor", e);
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

    private static void validate(String tenant, FulfillmentLogisticsHandoff candidate, long expectedVersion,
                                 FulfillmentCommandKey commandKey, FulfillmentIntegrationEnvelope envelope,
                                 long expectedSequence) {
        if (!tenant.equals(candidate.tenantId()) || !tenant.equals(envelope.tenantId()))
            throw new IllegalArgumentException("Tenant mismatch in Logistics event commit");
        if (envelope.source() != FulfillmentEventSource.LOGISTICS)
            throw new IllegalArgumentException("Only Logistics events may update handoff projection");
        if (!candidate.handoffRequestId().equals(envelope.sourceAggregateId()))
            throw new IllegalArgumentException("Logistics event aggregate must match handoff request");
        if (expectedVersion < 1 || candidate.version() != expectedVersion + 1)
            throw new IllegalArgumentException("Invalid expected/candidate handoff version");
        if (expectedSequence < 0 || envelope.sourceStreamSequence() != expectedSequence + 1)
            throw new IllegalArgumentException("Logistics event must be the next contiguous stream sequence");
        if (commandKey.value().length() > 200) throw new IllegalArgumentException("Command key exceeds storage limit");
    }

    private FulfillmentLogisticsEventCommitResult findReceipt(
            Connection c, String tenant, String key, String fingerprint) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT request_fingerprint,result_payload FROM fulfillment_handoff_command_receipt "
                        + "WHERE tenant_id=? AND command_key=? FOR UPDATE")) {
            p.setString(1, tenant); p.setString(2, key);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) return null;
                if (!rs.getString(1).equals(fingerprint))
                    throw new FulfillmentIdempotencyConflictException("Logistics command key reused with different event content");
                return new FulfillmentLogisticsEventCommitResult(
                        JdbcFulfillmentLogisticsHandoffRepository.decode(rs.getString(2)), true);
            }
        }
    }

    private Optional<FulfillmentExternalEventCursor> cursor(
            Connection c, FulfillmentIntegrationEnvelope e, boolean lock) throws SQLException {
        String sql = "SELECT last_applied_sequence,last_message_id,last_fingerprint "
                + "FROM fulfillment_external_event_cursor WHERE tenant_id=? AND source=? "
                + "AND source_aggregate_id=? AND source_stream_id=?" + (lock ? " FOR UPDATE" : "");
        try (PreparedStatement p = c.prepareStatement(sql)) {
            bindStream(p, e.tenantId(), e.source(), e.sourceAggregateId(), e.sourceStreamId());
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(new FulfillmentExternalEventCursor(
                        e.tenantId(), e.source(), e.sourceAggregateId(), e.sourceStreamId(),
                        rs.getLong(1), rs.getString(2), rs.getString(3))) : Optional.empty();
            }
        }
    }

    private static String inboxFingerprint(Connection c, FulfillmentIntegrationEnvelope e) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT event_fingerprint FROM fulfillment_external_event_inbox "
                        + "WHERE tenant_id=? AND source=? AND message_id=?")) {
            p.setString(1, e.tenantId()); p.setString(2, e.source().name()); p.setString(3, e.messageId());
            try (ResultSet rs = p.executeQuery()) { return rs.next() ? rs.getString(1) : null; }
        }
    }

    private static void insertInbox(Connection c, FulfillmentIntegrationEnvelope e, String fingerprint) throws SQLException {
        String sql = "INSERT INTO fulfillment_external_event_inbox(tenant_id,source,message_id,source_aggregate_id,"
                + "source_stream_id,source_stream_sequence,source_aggregate_version,event_type,schema_version,"
                + "event_fingerprint,envelope_payload,disposition) VALUES(?,?,?,?,?,?,?,?,?,?,?,'APPLIED')";
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, e.tenantId()); p.setString(2, e.source().name()); p.setString(3, e.messageId());
            p.setString(4, e.sourceAggregateId()); p.setString(5, e.sourceStreamId());
            p.setLong(6, e.sourceStreamSequence()); p.setLong(7, e.sourceAggregateVersion());
            p.setString(8, e.eventType()); p.setInt(9, e.schemaVersion()); p.setString(10, fingerprint);
            p.setString(11, encodeEnvelope(e)); p.executeUpdate();
        }
    }

    private static void upsertCursor(Connection c, FulfillmentIntegrationEnvelope e, String fingerprint) throws SQLException {
        String sql = "INSERT INTO fulfillment_external_event_cursor(tenant_id,source,source_aggregate_id,source_stream_id,"
                + "last_applied_sequence,last_message_id,last_fingerprint,updated_at) VALUES(?,?,?,?,?,?,?,?) "
                + "ON CONFLICT(tenant_id,source,source_aggregate_id,source_stream_id) DO UPDATE SET "
                + "last_applied_sequence=EXCLUDED.last_applied_sequence,last_message_id=EXCLUDED.last_message_id,"
                + "last_fingerprint=EXCLUDED.last_fingerprint,updated_at=EXCLUDED.updated_at";
        try (PreparedStatement p = c.prepareStatement(sql)) {
            bindStream(p, e.tenantId(), e.source(), e.sourceAggregateId(), e.sourceStreamId());
            p.setLong(5, e.sourceStreamSequence()); p.setString(6, e.messageId());
            p.setString(7, fingerprint); p.setTimestamp(8, Timestamp.from(Instant.now())); p.executeUpdate();
        }
    }

    private static void insertReceipt(Connection c, String tenant, String key, String fingerprint,
                                      FulfillmentLogisticsHandoff candidate) throws SQLException {
        String sql = "INSERT INTO fulfillment_handoff_command_receipt(tenant_id,command_key,request_fingerprint,"
                + "handoff_request_id,result_payload,recorded_at) VALUES(?,?,?,?,?,?)";
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant); p.setString(2, key); p.setString(3, fingerprint);
            p.setString(4, candidate.handoffRequestId());
            p.setString(5, JdbcFulfillmentLogisticsHandoffRepository.encode(candidate));
            p.setTimestamp(6, Timestamp.from(Instant.now())); p.executeUpdate();
        }
    }

    private static void insertOutbox(Connection c, FulfillmentLogisticsHandoff handoff) throws SQLException {
        String payload = "{\"handoffRequestId\":\"" + json(handoff.handoffRequestId())
                + "\",\"status\":\"" + handoff.status().name() + "\",\"shipmentId\":"
                + (handoff.logisticsShipmentId() == null ? "null" : "\"" + json(handoff.logisticsShipmentId()) + "\"")
                + ",\"version\":" + handoff.version() + "}";
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at) "
                        + "VALUES(?,?,?,?,?,?,?)")) {
            p.setString(1, UUID.randomUUID().toString()); p.setString(2, handoff.tenantId());
            p.setString(3, handoff.handoffRequestId()); p.setLong(4, handoff.version());
            p.setString(5, "fulfillment.logistics-handoff-projection-changed.v1");
            p.setString(6, payload); p.setTimestamp(7, Timestamp.from(handoff.updatedAt())); p.executeUpdate();
        }
    }

    private static FulfillmentLogisticsHandoff handoff(Connection c, String tenant, String id) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT snapshot_payload FROM fulfillment_logistics_handoff WHERE tenant_id=? AND handoff_request_id=?")) {
            p.setString(1, tenant); p.setString(2, id);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) throw new IllegalStateException("Handoff disappeared during event commit");
                return JdbcFulfillmentLogisticsHandoffRepository.decode(rs.getString(1));
            }
        }
    }

    private static String encodeEnvelope(FulfillmentIntegrationEnvelope e) {
        List<String> fields = List.of(e.messageId(), e.tenantId(), e.source().name(), e.eventType(),
                Integer.toString(e.schemaVersion()), e.sourceAggregateId(), Long.toString(e.sourceAggregateVersion()),
                e.sourceStreamId(), Long.toString(e.sourceStreamSequence()), e.correlationId(), e.causationId(),
                e.occurredAt().toString(), e.payload());
        return fields.stream().map(JdbcFulfillmentLogisticsEventRepository::b64).reduce((a,b)->a+"."+b).orElseThrow();
    }

    private static void bindStream(PreparedStatement p, String tenant, FulfillmentEventSource source,
                                   String aggregate, String stream) throws SQLException {
        p.setString(1, required(tenant, "tenantId")); p.setString(2, Objects.requireNonNull(source).name());
        p.setString(3, required(aggregate, "sourceAggregateId")); p.setString(4, required(stream, "sourceStreamId"));
    }
    private static void advisoryLock(Connection c, String key) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            p.setString(1, key); p.execute();
        }
    }
    private static String streamLockKey(FulfillmentIntegrationEnvelope e) {
        return "stream:" + e.tenantId() + ":" + e.source().name() + ":" + e.sourceAggregateId() + ":" + e.sourceStreamId();
    }
    private static String sha256(String value) {
        String v = required(value, "eventFingerprint");
        if (!v.matches("[0-9a-fA-F]{64}")) throw new IllegalArgumentException("eventFingerprint must be SHA-256 hex");
        return v.toLowerCase(Locale.ROOT);
    }
    private static String b64(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
    private static String json(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r");
    }
    private static String required(String value, String name) {
        Objects.requireNonNull(value, name + " is required");
        String v = value.trim();
        if (v.isEmpty()) throw new IllegalArgumentException(name + " must not be blank");
        return v;
    }
    private static void rollback(Connection c, Exception e) {
        try { c.rollback(); } catch (SQLException rollback) { e.addSuppressed(rollback); }
    }
    private static RuntimeException failure(String operation, SQLException e) {
        return new IllegalStateException("Unable to " + operation + ": " + e.getMessage(), e);
    }
}
