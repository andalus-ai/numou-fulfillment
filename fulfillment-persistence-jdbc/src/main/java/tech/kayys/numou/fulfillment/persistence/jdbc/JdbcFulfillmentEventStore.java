package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.FulfillmentEventSource;
import tech.kayys.numou.fulfillment.application.FulfillmentExternalEventCursor;
import tech.kayys.numou.fulfillment.application.FulfillmentIntegrationEnvelope;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxEvent;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;

/** Shared transaction primitives for Warehouse and Logistics event repositories. */
final class JdbcFulfillmentEventStore {
    private JdbcFulfillmentEventStore() { }

    static void lockStream(Connection c, FulfillmentIntegrationEnvelope event) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            p.setString(1, streamKey(event));
            p.execute();
        }
    }

    static Optional<String> findMessageFingerprint(Connection c, FulfillmentIntegrationEnvelope event)
            throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT event_fingerprint FROM fulfillment_external_event_inbox "
                        + "WHERE tenant_id=? AND source=? AND message_id=?")) {
            bindSourceKey(p, event, 1);
            p.setString(3, event.messageId());
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    static Optional<FulfillmentExternalEventCursor> findCursor(
            Connection c, String tenantId, FulfillmentEventSource source,
            String sourceAggregateId, String sourceStreamId, boolean forUpdate) throws SQLException {
        String sql = "SELECT last_applied_sequence,last_message_id,last_fingerprint "
                + "FROM fulfillment_external_event_cursor WHERE tenant_id=? AND source=? "
                + "AND source_aggregate_id=? AND source_stream_id=?" + (forUpdate ? " FOR UPDATE" : "");
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenantId);
            p.setString(2, source.name());
            p.setString(3, sourceAggregateId);
            p.setString(4, sourceStreamId);
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(new FulfillmentExternalEventCursor(
                        tenantId, source, sourceAggregateId, sourceStreamId,
                        rs.getLong(1), rs.getString(2), rs.getString(3))) : Optional.empty();
            }
        }
    }

    static void assertExpectedSequence(Connection c, FulfillmentIntegrationEnvelope event,
                                       long expectedSequence) throws SQLException {
        Optional<FulfillmentExternalEventCursor> cursor = findCursor(c, event.tenantId(),
                event.source(), event.sourceAggregateId(), event.sourceStreamId(), true);
        long actual = cursor.map(FulfillmentExternalEventCursor::lastAppliedSequence).orElse(0L);
        if (actual != expectedSequence || event.sourceStreamSequence() != expectedSequence + 1) {
            throw new IllegalStateException("External event stream cursor changed or sequence is not contiguous; expected cursor "
                    + expectedSequence + " and next event " + (expectedSequence + 1) + " but cursor is "
                    + actual + " and event is " + event.sourceStreamSequence());
        }
    }

    static void insertInboxAndAdvanceCursor(Connection c, FulfillmentIntegrationEnvelope event,
                                             String fingerprint) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_external_event_inbox(tenant_id,source,message_id,source_aggregate_id,"
                        + "source_stream_id,source_stream_sequence,event_type,schema_version,source_aggregate_version,"
                        + "event_fingerprint,envelope_payload,occurred_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)")) {
            p.setString(1, event.tenantId());
            p.setString(2, event.source().name());
            p.setString(3, event.messageId());
            p.setString(4, event.sourceAggregateId());
            p.setString(5, event.sourceStreamId());
            p.setLong(6, event.sourceStreamSequence());
            p.setString(7, event.eventType());
            p.setInt(8, event.schemaVersion());
            p.setLong(9, event.sourceAggregateVersion());
            p.setString(10, fingerprint);
            p.setString(11, encodeEnvelope(event));
            p.setTimestamp(12, Timestamp.from(event.occurredAt()));
            p.executeUpdate();
        }
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_external_event_cursor(tenant_id,source,source_aggregate_id,source_stream_id,"
                        + "last_applied_sequence,last_message_id,last_fingerprint,updated_at) VALUES(?,?,?,?,?,?,?,?) "
                        + "ON CONFLICT(tenant_id,source,source_aggregate_id,source_stream_id) DO UPDATE SET "
                        + "last_applied_sequence=EXCLUDED.last_applied_sequence,last_message_id=EXCLUDED.last_message_id,"
                        + "last_fingerprint=EXCLUDED.last_fingerprint,updated_at=EXCLUDED.updated_at")) {
            p.setString(1, event.tenantId());
            p.setString(2, event.source().name());
            p.setString(3, event.sourceAggregateId());
            p.setString(4, event.sourceStreamId());
            p.setLong(5, event.sourceStreamSequence());
            p.setString(6, event.messageId());
            p.setString(7, fingerprint);
            p.setTimestamp(8, Timestamp.from(Instant.now()));
            p.executeUpdate();
        }
    }

    static void insertOutbox(Connection c, FulfillmentOutboxEvent event) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,"
                        + "event_type,payload,occurred_at) VALUES(?,?,?,?,?,?,?)")) {
            p.setString(1, event.eventId());
            p.setString(2, event.tenantId());
            p.setString(3, event.aggregateId());
            p.setLong(4, event.aggregateVersion());
            p.setString(5, event.eventType());
            p.setString(6, event.payload());
            p.setTimestamp(7, Timestamp.from(event.occurredAt()));
            p.executeUpdate();
        }
    }

    static void assertEnvelopeIdentity(FulfillmentIntegrationEnvelope event, FulfillmentEventSource expected) {
        if (event.source() != expected) throw new IllegalArgumentException("Unexpected external event source");
        if (event.sourceStreamSequence() < 1) throw new IllegalArgumentException("Invalid stream sequence");
    }

    private static String streamKey(FulfillmentIntegrationEnvelope event) {
        return "fulfillment-event:" + event.tenantId() + ":" + event.source().name() + ":"
                + event.sourceAggregateId() + ":" + event.sourceStreamId();
    }

    private static void bindSourceKey(PreparedStatement p, FulfillmentIntegrationEnvelope event, int start)
            throws SQLException {
        p.setString(start, event.tenantId());
        p.setString(start + 1, event.source().name());
    }

    private static String encodeEnvelope(FulfillmentIntegrationEnvelope e) {
        String[] values = {
                e.messageId(), e.tenantId(), e.source().name(), e.eventType(), Integer.toString(e.schemaVersion()),
                e.sourceAggregateId(), Long.toString(e.sourceAggregateVersion()), e.sourceStreamId(),
                Long.toString(e.sourceStreamSequence()), e.correlationId(), e.causationId(),
                e.occurredAt().toString(), e.payload()
        };
        StringBuilder out = new StringBuilder();
        for (String value : values) {
            if (!out.isEmpty()) out.append('.');
            out.append(Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(value.getBytes(StandardCharsets.UTF_8)));
        }
        return out.toString();
    }
}
