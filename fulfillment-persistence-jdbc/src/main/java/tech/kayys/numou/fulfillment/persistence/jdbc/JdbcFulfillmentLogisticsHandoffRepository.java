package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.*;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoffStatus;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/**
 * PostgreSQL adapter for Fulfillment-owned Logistics handoff coordination.
 * Handoff creation, its idempotency receipt and its outbound outbox event share one transaction.
 */
public final class JdbcFulfillmentLogisticsHandoffRepository implements FulfillmentLogisticsHandoffRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentLogisticsHandoffRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public Optional<FulfillmentLogisticsHandoff> find(String tenantId, String handoffRequestId) {
        String tenant = required(tenantId, "tenantId");
        String id = required(handoffRequestId, "handoffRequestId");
        try (Connection c = dataSource.getConnection();
             PreparedStatement p = c.prepareStatement(
                     "SELECT snapshot_payload FROM fulfillment_logistics_handoff WHERE tenant_id=? AND handoff_request_id=?")) {
            p.setString(1, tenant);
            p.setString(2, id);
            try (ResultSet rs = p.executeQuery()) {
                return rs.next() ? Optional.of(decode(rs.getString(1))) : Optional.empty();
            }
        } catch (SQLException e) {
            throw failure("find Logistics handoff", e);
        }
    }

    @Override
    public FulfillmentLogisticsHandoffCreateResult create(
            FulfillmentLogisticsHandoff handoff, FulfillmentCommandKey commandKey,
            String requestFingerprint, FulfillmentOutboxEvent outboxEvent) {
        Objects.requireNonNull(handoff, "handoff is required");
        Objects.requireNonNull(commandKey, "commandKey is required");
        String fingerprint = fingerprint(requestFingerprint);
        Objects.requireNonNull(outboxEvent, "outboxEvent is required");
        if (handoff.version() != 1 || handoff.status() != FulfillmentLogisticsHandoffStatus.REQUESTED)
            throw new IllegalArgumentException("A new handoff must be version 1 and REQUESTED");
        if (!handoff.tenantId().equals(outboxEvent.tenantId())
                || !handoff.handoffRequestId().equals(outboxEvent.aggregateId())
                || outboxEvent.aggregateVersion() != handoff.version()
                || !"fulfillment.logistics-handoff-requested.v1".equals(outboxEvent.eventType()))
            throw new IllegalArgumentException("Outbox event does not identify the requested handoff");

        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                lockCommand(c, handoff.tenantId(), commandKey.value());
                try (PreparedStatement p = c.prepareStatement(
                        "SELECT request_fingerprint,result_payload FROM fulfillment_handoff_command_receipt WHERE tenant_id=? AND command_key=? FOR UPDATE")) {
                    p.setString(1, handoff.tenantId());
                    p.setString(2, commandKey.value());
                    try (ResultSet rs = p.executeQuery()) {
                        if (rs.next()) {
                            if (!rs.getString(1).equals(fingerprint))
                                throw new FulfillmentIdempotencyConflictException("Handoff command key reused with different request");
                            FulfillmentLogisticsHandoff original = decode(rs.getString(2));
                            c.rollback();
                            return new FulfillmentLogisticsHandoffCreateResult(original, true);
                        }
                    }
                }

                String snapshot = encode(handoff);
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_logistics_handoff(tenant_id,handoff_request_id,fulfillment_order_id,aggregate_version,snapshot_payload,requested_at,updated_at) VALUES(?,?,?,?,?,?,?)")) {
                    p.setString(1, handoff.tenantId());
                    p.setString(2, handoff.handoffRequestId());
                    p.setString(3, handoff.fulfillmentOrderId().value());
                    p.setLong(4, handoff.version());
                    p.setString(5, snapshot);
                    p.setTimestamp(6, Timestamp.from(handoff.requestedAt()));
                    p.setTimestamp(7, Timestamp.from(handoff.updatedAt()));
                    p.executeUpdate();
                }
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_handoff_command_receipt(tenant_id,command_key,request_fingerprint,handoff_request_id,result_payload,recorded_at) VALUES(?,?,?,?,?,?)")) {
                    p.setString(1, handoff.tenantId());
                    p.setString(2, commandKey.value());
                    p.setString(3, fingerprint);
                    p.setString(4, handoff.handoffRequestId());
                    p.setString(5, snapshot);
                    p.setTimestamp(6, Timestamp.from(Instant.now()));
                    p.executeUpdate();
                }
                try (PreparedStatement p = c.prepareStatement(
                        "INSERT INTO fulfillment_outbox_event(event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,occurred_at) VALUES(?,?,?,?,?,?,?)")) {
                    p.setString(1, outboxEvent.eventId());
                    p.setString(2, outboxEvent.tenantId());
                    p.setString(3, outboxEvent.aggregateId());
                    p.setLong(4, outboxEvent.aggregateVersion());
                    p.setString(5, outboxEvent.eventType());
                    p.setString(6, outboxEvent.payload());
                    p.setTimestamp(7, Timestamp.from(outboxEvent.occurredAt()));
                    p.executeUpdate();
                }
                c.commit();
                return new FulfillmentLogisticsHandoffCreateResult(handoff, false);
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                SQLException sql = (SQLException) e;
                if ("23505".equals(sql.getSQLState()))
                    throw new FulfillmentConcurrencyException("Handoff or command was concurrently created");
                throw failure("create Logistics handoff", sql);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open Logistics handoff transaction", e);
        }
    }

    static String encode(FulfillmentLogisticsHandoff h) {
        List<String> f = Arrays.asList(h.tenantId(), h.handoffRequestId(), h.fulfillmentOrderId().value(),
                h.warehouseWorkReference(), h.status().name(), nullable(h.logisticsShipmentId()),
                h.requestedAt().toString(), h.updatedAt().toString(), nullable(h.deliveredAt() == null ? null : h.deliveredAt().toString()),
                nullable(h.failureCode()), Long.toString(h.version()));
        return f.stream().map(JdbcFulfillmentLogisticsHandoffRepository::b64).reduce((a,b)->a+"."+b).orElseThrow();
    }

    static FulfillmentLogisticsHandoff decode(String payload) {
        try {
            List<String> f = Arrays.stream(payload.split("\\.", -1)).map(JdbcFulfillmentLogisticsHandoffRepository::unb64).toList();
            if (f.size() != 11) throw new IllegalArgumentException("Handoff snapshot field count is invalid");
            return new FulfillmentLogisticsHandoff(f.get(0), f.get(1),
                    tech.kayys.numou.fulfillment.domain.FulfillmentOrderId.of(f.get(2)), f.get(3),
                    FulfillmentLogisticsHandoffStatus.valueOf(f.get(4)), emptyToNull(f.get(5)),
                    Instant.parse(f.get(6)), Instant.parse(f.get(7)),
                    f.get(8).isEmpty() ? null : Instant.parse(f.get(8)), emptyToNull(f.get(9)),
                    Long.parseLong(f.get(10)));
        } catch (RuntimeException e) {
            throw new IllegalStateException("Cannot decode Logistics handoff snapshot", e);
        }
    }

    private static void lockCommand(Connection c, String tenant, String key) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            p.setString(1, tenant + ":" + key);
            p.execute();
        }
    }
    private static String fingerprint(String value) {
        String v = required(value, "requestFingerprint");
        if (!v.matches("[0-9a-fA-F]{64}")) throw new IllegalArgumentException("requestFingerprint must be SHA-256 hex");
        return v;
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
