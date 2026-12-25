package com.lyapunov.repository;

import com.lyapunov.metrics.ReliabilityMetricsSnapshot;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Reads retry, dead-letter, latency and recovery signals from durable state.
 */
public final class ReliabilityMetricsRepository {

    private final DataSource dataSource;

    /**
     * @param dataSource datasource for the LYAPUNOV schema
     */
    public ReliabilityMetricsRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(
            dataSource,
            "dataSource must not be null"
        );
    }

    /**
     * @return one consistent snapshot from the database clock
     * @throws SQLException when the snapshot query fails
     */
    public ReliabilityMetricsSnapshot snapshot() throws SQLException {
        String sql = """
                SELECT
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'PENDING') AS pending,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'CLAIMED') AS claimed,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'PUBLISHED') AS published,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'DEAD') AS dead_outbox,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'SKIPPED') AS skipped,
                    (SELECT COALESCE(SUM(retry_count), 0)
                       FROM outbox_events) AS retries_total,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'PENDING'
                        AND retry_count > 0
                        AND (next_attempt_at IS NULL
                             OR next_attempt_at <= clock_timestamp())
                    ) AS retries_due,
                    (SELECT COUNT(*) FROM outbox_events
                      WHERE status = 'CLAIMED'
                        AND lease_expires_at IS NOT NULL
                        AND lease_expires_at <= clock_timestamp()
                    ) AS expired_claims,
                    (SELECT COALESCE(MAX(retry_count), 0)
                       FROM outbox_events) AS max_retry_count,
                    (SELECT COUNT(*) FROM consumer_dead_letters
                      WHERE status = 'OPEN') AS consumer_dlq,
                    (SELECT COUNT(*) FROM consumer_inbox
                      WHERE processed_at IS NULL) AS consumer_inbox_unprocessed,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM
                        (clock_timestamp() - MIN(created_at))), 0)
                       FROM outbox_events WHERE status = 'PENDING'
                    ) AS oldest_pending_age,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM
                        (clock_timestamp() - MIN(updated_at))), 0)
                       FROM outbox_events WHERE status = 'CLAIMED'
                    ) AS oldest_claimed_age,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM
                        (clock_timestamp() - MIN(updated_at))), 0)
                       FROM outbox_events WHERE status = 'DEAD'
                    ) AS oldest_dead_age,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM
                        (clock_timestamp() - MAX(last_successful_publish_at))), 0)
                       FROM worker_heartbeats
                    ) AS last_publish_age,
                    clock_timestamp() AS snapshot_at
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new SQLException(
                    "Reliability metrics query returned no row"
                );
            }

            return new ReliabilityMetricsSnapshot(
                result.getLong("pending"),
                result.getLong("claimed"),
                result.getLong("published"),
                result.getLong("dead_outbox"),
                result.getLong("skipped"),
                result.getLong("retries_total"),
                result.getLong("retries_due"),
                result.getLong("expired_claims"),
                result.getLong("max_retry_count"),
                result.getLong("consumer_dlq"),
                result.getLong("consumer_inbox_unprocessed"),
                result.getDouble("oldest_pending_age"),
                result.getDouble("oldest_claimed_age"),
                result.getDouble("oldest_dead_age"),
                result.getDouble("last_publish_age"),
                result.getTimestamp("snapshot_at").toInstant()
            );
        }
    }
}
