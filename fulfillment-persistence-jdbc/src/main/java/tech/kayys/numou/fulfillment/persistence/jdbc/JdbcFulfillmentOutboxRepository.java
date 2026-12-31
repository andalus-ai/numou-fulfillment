package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.FulfillmentOutboxLeaseLostException;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxMessage;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxRepository;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/** PostgreSQL lease-based outbox store. Publishing is deliberately outside this adapter. */
public final class JdbcFulfillmentOutboxRepository implements FulfillmentOutboxRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentOutboxRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public List<FulfillmentOutboxMessage> claimBatch(
            String workerId, int limit, Duration leaseDuration, Instant now) {
        String worker = required(workerId, "workerId", 200);
        if (limit < 1 || limit > 1_000) throw new IllegalArgumentException("limit must be between 1 and 1000");
        Objects.requireNonNull(leaseDuration, "leaseDuration is required");
        Objects.requireNonNull(now, "now is required");
        if (leaseDuration.isZero() || leaseDuration.isNegative() || leaseDuration.toMillis() < 1)
            throw new IllegalArgumentException("leaseDuration must be at least one millisecond");
        Instant leaseUntil = now.plus(leaseDuration);
        String sql = """
                WITH candidates AS (
                    SELECT event_id
                    FROM fulfillment_outbox_event
                    WHERE published_at IS NULL
                      AND dead_lettered_at IS NULL
                      AND next_attempt_at <= ?
                      AND (claim_until IS NULL OR claim_until <= ?)
                    ORDER BY next_attempt_at, occurred_at, event_id
                    LIMIT ?
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE fulfillment_outbox_event AS outbox
                   SET claim_owner = ?,
                       claim_until = ?,
                       delivery_attempts = outbox.delivery_attempts + 1
                  FROM candidates
                 WHERE outbox.event_id = candidates.event_id
                RETURNING outbox.event_id, outbox.tenant_id, outbox.aggregate_id,
                          outbox.aggregate_version, outbox.event_type, outbox.payload,
                          outbox.occurred_at, outbox.delivery_attempts
                """;
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement p = c.prepareStatement(sql)) {
                p.setTimestamp(1, Timestamp.from(now));
                p.setTimestamp(2, Timestamp.from(now));
                p.setInt(3, limit);
                p.setString(4, worker);
                p.setTimestamp(5, Timestamp.from(leaseUntil));
                List<FulfillmentOutboxMessage> claimed = new ArrayList<>();
                try (ResultSet rs = p.executeQuery()) {
                    while (rs.next()) {
                        claimed.add(new FulfillmentOutboxMessage(
                                rs.getString(1), rs.getString(2), rs.getString(3), rs.getLong(4),
                                rs.getString(5), rs.getString(6), rs.getTimestamp(7).toInstant(),
                                rs.getInt(8)));
                    }
                }
                c.commit();
                claimed.sort(Comparator.comparing(FulfillmentOutboxMessage::occurredAt)
                        .thenComparing(FulfillmentOutboxMessage::eventId));
                return List.copyOf(claimed);
            } catch (SQLException | RuntimeException e) {
                rollback(c, e);
                if (e instanceof RuntimeException runtime) throw runtime;
                throw failure("claim outbox batch", (SQLException) e);
            } finally {
                try { c.setAutoCommit(true); } catch (SQLException ignored) { }
            }
        } catch (SQLException e) {
            throw failure("open outbox claim transaction", e);
        }
    }

    @Override
    public void markPublished(String eventId, String workerId, Instant publishedAt) {
        String id = required(eventId, "eventId", 160);
        String worker = required(workerId, "workerId", 200);
        Objects.requireNonNull(publishedAt, "publishedAt is required");
        String sql = "UPDATE fulfillment_outbox_event SET published_at=?,claim_owner=NULL,claim_until=NULL,"
                + "last_error=NULL WHERE event_id=? AND claim_owner=? AND claim_until>? "
                + "AND published_at IS NULL AND dead_lettered_at IS NULL";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setTimestamp(1, Timestamp.from(publishedAt));
            statement.setString(2, id);
            statement.setString(3, worker);
            statement.setTimestamp(4, Timestamp.from(publishedAt));
            if (statement.executeUpdate() != 1)
                throw new FulfillmentOutboxLeaseLostException(
                        "Cannot acknowledge publication without a current lease: " + id);
        } catch (SQLException e) {
            throw failure("acknowledge outbox publication", e);
        }
    }

    @Override
    public void scheduleRetry(
            String eventId, String workerId, Instant failedAt, Instant nextAttemptAt, String error) {
        String id = required(eventId, "eventId", 160);
        String worker = required(workerId, "workerId", 200);
        Objects.requireNonNull(failedAt, "failedAt is required");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt is required");
        if (nextAttemptAt.isBefore(failedAt))
            throw new IllegalArgumentException("nextAttemptAt cannot precede failedAt");
        String reason = bounded(error, 4_000);
        String sql = "UPDATE fulfillment_outbox_event SET claim_owner=NULL,claim_until=NULL,"
                + "next_attempt_at=?,last_error=? WHERE event_id=? AND claim_owner=? AND claim_until>? "
                + "AND published_at IS NULL AND dead_lettered_at IS NULL";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setTimestamp(1, Timestamp.from(nextAttemptAt));
            statement.setString(2, reason);
            statement.setString(3, id);
            statement.setString(4, worker);
            statement.setTimestamp(5, Timestamp.from(failedAt));
            if (statement.executeUpdate() != 1)
                throw new FulfillmentOutboxLeaseLostException(
                        "Cannot schedule retry without a current lease: " + id);
        } catch (SQLException e) {
            throw failure("schedule outbox retry", e);
        }
    }

    @Override
    public void deadLetter(String eventId, String workerId, Instant failedAt, String reason) {
        String id = required(eventId, "eventId", 160);
        String worker = required(workerId, "workerId", 200);
        Objects.requireNonNull(failedAt, "failedAt is required");
        String detail = bounded(reason, 4_000);
        String sql = "UPDATE fulfillment_outbox_event SET claim_owner=NULL,claim_until=NULL,"
                + "dead_lettered_at=?,dead_letter_reason=?,last_error=? "
                + "WHERE event_id=? AND claim_owner=? AND claim_until>? "
                + "AND published_at IS NULL AND dead_lettered_at IS NULL";
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setTimestamp(1, Timestamp.from(failedAt));
            p.setString(2, detail);
            p.setString(3, detail);
            p.setString(4, id);
            p.setString(5, worker);
            p.setTimestamp(6, Timestamp.from(failedAt));
            if (p.executeUpdate() != 1)
                throw new FulfillmentOutboxLeaseLostException("Cannot dead-letter event without a current lease: " + id);
        } catch (SQLException e) {
            throw failure("dead-letter outbox event", e);
        }
    }

    private static String bounded(String value, int max) {
        Objects.requireNonNull(value, "error/reason is required");
        return value.length() <= max ? value : value.substring(0, max);
    }
    private static String required(String value, String name, int max) {
        Objects.requireNonNull(value, name + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(name + " must not be blank");
        if (normalized.length() > max) throw new IllegalArgumentException(name + " must not exceed " + max + " characters");
        return normalized;
    }
    private static void rollback(Connection c, Exception cause) {
        try { c.rollback(); } catch (SQLException rollback) { cause.addSuppressed(rollback); }
    }
    private static RuntimeException failure(String operation, SQLException e) {
        return new IllegalStateException("Unable to " + operation + ": " + e.getMessage(), e);
    }
}
