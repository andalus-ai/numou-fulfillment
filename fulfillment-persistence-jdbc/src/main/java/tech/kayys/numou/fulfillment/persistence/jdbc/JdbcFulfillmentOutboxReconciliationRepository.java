package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.FulfillmentOutboxDeadLetter;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxReconciliationRepository;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** PostgreSQL dead-letter inspection and audited replay adapter. */
public final class JdbcFulfillmentOutboxReconciliationRepository
        implements FulfillmentOutboxReconciliationRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentOutboxReconciliationRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public List<FulfillmentOutboxDeadLetter> findDeadLetters(String tenantId, int limit) {
        String tenant = required(tenantId, "tenantId", 160);
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be between 1 and 500");
        String sql = """
                SELECT event_id,tenant_id,aggregate_id,aggregate_version,event_type,payload,
                       occurred_at,dead_lettered_at,dead_letter_reason,delivery_attempts
                  FROM fulfillment_outbox_event
                 WHERE tenant_id=? AND dead_lettered_at IS NOT NULL AND published_at IS NULL
                 ORDER BY dead_lettered_at DESC,event_id
                 LIMIT ?
                """;
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant);
            p.setInt(2, limit);
            try (ResultSet rs = p.executeQuery()) {
                List<FulfillmentOutboxDeadLetter> result = new ArrayList<>();
                while (rs.next()) result.add(new FulfillmentOutboxDeadLetter(
                        rs.getString(1), rs.getString(2), rs.getString(3), rs.getLong(4),
                        rs.getString(5), rs.getString(6), rs.getTimestamp(7).toInstant(),
                        rs.getTimestamp(8).toInstant(), rs.getString(9), rs.getInt(10)));
                return List.copyOf(result);
            }
        } catch (SQLException e) {
            throw failure("list dead-lettered outbox events", e);
        }
    }

    @Override
    public void replayDeadLetter(String tenantId, String eventId, String operatorId,
                                 String reason, Instant replayedAt) {
        String tenant = required(tenantId, "tenantId", 160);
        String id = required(eventId, "eventId", 160);
        String operator = required(operatorId, "operatorId", 200);
        String explanation = required(reason, "reason", 2_000);
        Objects.requireNonNull(replayedAt, "replayedAt is required");
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                String lockKey = tenant + ":outbox-replay:" + id;
                try (PreparedStatement lock = c.prepareStatement(
                        "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                    lock.setString(1, lockKey);
                    lock.execute();
                }
                String select = """
                        SELECT dead_lettered_at,dead_letter_reason,delivery_attempts
                          FROM fulfillment_outbox_event
                         WHERE tenant_id=? AND event_id=? AND published_at IS NULL
                           AND dead_lettered_at IS NOT NULL
                         FOR UPDATE
                        """;
                Timestamp deadLetteredAt;
                String deadLetterReason;
                int attempts;
                try (PreparedStatement p = c.prepareStatement(select)) {
                    p.setString(1, tenant);
                    p.setString(2, id);
                    try (ResultSet rs = p.executeQuery()) {
                        if (!rs.next()) throw new IllegalStateException(
                                "Dead-lettered outbox event not found for tenant: " + id);
                        deadLetteredAt = rs.getTimestamp(1);
                        deadLetterReason = rs.getString(2);
                        attempts = rs.getInt(3);
                    }
                }
                try (PreparedStatement p = c.prepareStatement("""
                        INSERT INTO fulfillment_outbox_replay_audit
                            (tenant_id,event_id,operator_id,reason,previous_dead_lettered_at,
                             previous_dead_letter_reason,previous_delivery_attempts,replayed_at)
                        VALUES (?,?,?,?,?,?,?,?)
                        """)) {
                    p.setString(1, tenant);
                    p.setString(2, id);
                    p.setString(3, operator);
                    p.setString(4, explanation);
                    p.setTimestamp(5, deadLetteredAt);
                    p.setString(6, deadLetterReason == null ? "" : deadLetterReason);
                    p.setInt(7, attempts);
                    p.setTimestamp(8, Timestamp.from(replayedAt));
                    p.executeUpdate();
                }
                try (PreparedStatement p = c.prepareStatement("""
                        UPDATE fulfillment_outbox_event
                           SET dead_lettered_at=NULL,dead_letter_reason=NULL,last_error=NULL,
                               delivery_attempts=0,next_attempt_at=?,claim_owner=NULL,claim_until=NULL
                         WHERE tenant_id=? AND event_id=? AND published_at IS NULL
                           AND dead_lettered_at=?
                        """)) {
                    p.setTimestamp(1, Timestamp.from(replayedAt));
                    p.setString(2, tenant);
                    p.setString(3, id);
                    p.setTimestamp(4, deadLetteredAt);
                    if (p.executeUpdate() != 1)
                        throw new IllegalStateException("Dead-letter state changed during replay: " + id);
                }
                c.commit();
            } catch (RuntimeException | SQLException e) {
                try { c.rollback(); } catch (SQLException rollback) { e.addSuppressed(rollback); }
                if (e instanceof RuntimeException runtime) throw runtime;
                throw failure("replay dead-lettered outbox event", (SQLException) e);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open dead-letter replay transaction", e);
        }
    }

    private static String required(String value, String label, int max) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        if (normalized.length() > max) throw new IllegalArgumentException(label + " must not exceed " + max + " characters");
        return normalized;
    }
    private static RuntimeException failure(String operation, SQLException e) {
        return new IllegalStateException("Unable to " + operation + ": " + e.getMessage(), e);
    }
}
