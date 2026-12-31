package tech.kayys.numou.fulfillment.persistence.jdbc;

import tech.kayys.numou.fulfillment.application.FulfillmentOutboxHealthRepository;
import tech.kayys.numou.fulfillment.application.FulfillmentOutboxHealthSnapshot;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** PostgreSQL aggregate-only outbox health query, always constrained to one tenant. */
public final class JdbcFulfillmentOutboxHealthRepository implements FulfillmentOutboxHealthRepository {
    private final DataSource dataSource;

    public JdbcFulfillmentOutboxHealthRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource is required");
    }

    @Override
    public FulfillmentOutboxHealthSnapshot snapshot(String tenantId, Instant observedAt) {
        String tenant = required(tenantId);
        Objects.requireNonNull(observedAt, "observedAt is required");
        String sql = """
                SELECT
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL) AS pending,
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL
                        AND next_attempt_at <= ? AND (claim_until IS NULL OR claim_until <= ?)) AS ready,
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL
                        AND next_attempt_at > ? AND (claim_until IS NULL OR claim_until <= ?)) AS retry_waiting,
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL
                        AND claim_owner IS NOT NULL AND claim_until > ?) AS leased,
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL
                        AND claim_owner IS NOT NULL AND claim_until <= ?) AS expired_leases,
                    count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NOT NULL) AS dead_lettered,
                    coalesce(extract(epoch FROM (?::timestamptz -
                        min(occurred_at) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL))), 0) AS oldest_pending_seconds,
                    coalesce(extract(epoch FROM (?::timestamptz -
                        min(dead_lettered_at) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NOT NULL))), 0) AS oldest_dead_letter_seconds
                FROM fulfillment_outbox_event
                WHERE tenant_id = ?
                """;
        Timestamp now = Timestamp.from(observedAt);
        try (Connection c = dataSource.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setTimestamp(1, now);
            p.setTimestamp(2, now);
            p.setTimestamp(3, now);
            p.setTimestamp(4, now);
            p.setTimestamp(5, now);
            p.setTimestamp(6, now);
            p.setTimestamp(7, now);
            p.setTimestamp(8, now);
            p.setString(9, tenant);
            try (ResultSet rs = p.executeQuery()) {
                if (!rs.next()) throw new IllegalStateException("Outbox health aggregate returned no row");
                return new FulfillmentOutboxHealthSnapshot(tenant, observedAt,
                        rs.getLong("pending"), rs.getLong("ready"), rs.getLong("retry_waiting"),
                        rs.getLong("leased"), rs.getLong("expired_leases"), rs.getLong("dead_lettered"),
                        Duration.ofMillis(Math.max(0, (long) (rs.getDouble("oldest_pending_seconds") * 1_000))),
                        Duration.ofMillis(Math.max(0, (long) (rs.getDouble("oldest_dead_letter_seconds") * 1_000))));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Unable to query tenant outbox health: " + e.getMessage(), e);
        }
    }

    private static String required(String value) {
        Objects.requireNonNull(value, "tenantId is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException("tenantId must not be blank");
        if (normalized.length() > 160) throw new IllegalArgumentException("tenantId must not exceed 160 characters");
        return normalized;
    }
}
