package com.lyapunov.verifier;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public class ExpectedEventRepository {

    private final DataSource dataSource;

    public ExpectedEventRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public List<EventVerifier.ExpectedEvent> findAll() throws SQLException {
        return findByCorrelationId(null);
    }

    /**
     * Returns expected events, optionally scoped to a single correlation ID.
     * Rows are not filtered by status: PENDING and DEAD rows still count as
     * missing when they have no matching Kafka record.
     *
     * @throws IllegalStateException if a correlation ID is given and no outbox
     *         rows match it
     */
    public List<EventVerifier.ExpectedEvent> findByCorrelationId(
            String correlationId) throws SQLException {

        String scoped = correlationId == null || correlationId.isBlank()
                ? null : correlationId.trim();
        String sql = scoped == null ? """
                SELECT id, aggregate_type, aggregate_id, sequence_number
                FROM outbox_events
                ORDER BY aggregate_type, aggregate_id, sequence_number
                """ : """
                SELECT id, aggregate_type, aggregate_id, sequence_number
                FROM outbox_events
                WHERE correlation_id = ?
                ORDER BY aggregate_type, aggregate_id, sequence_number
                """;

        List<EventVerifier.ExpectedEvent> events = new ArrayList<>();

        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            if (scoped != null) {
                stmt.setString(1, scoped);
            }
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    events.add(
                        new EventVerifier.ExpectedEvent(
                            rs.getString("id"),
                            rs.getString("aggregate_type"),
                            rs.getString("aggregate_id"),
                            rs.getLong("sequence_number")
                        )
                    );
                }
            }
        }

        if (scoped != null && events.isEmpty()) {
            throw new IllegalStateException(
                    "No outbox events found with correlation_id: " + scoped
            );
        }

        return events;
    }

    public List<ExpectedOutboxEvent> findDetailedAll() throws SQLException {
        return findDetailedByCorrelationId(null);
    }

    /**
     * Returns outbox rows with status and lifecycle timestamps used by the
     * retention-aware verifier. {@code lastPublishedAt} is the latest
     * {@code event_history.occurred_at} with {@code action = 'EVENT_PUBLISHED'}
     * for the event, not {@code outbox_events.created_at}.
     *
     * @throws IllegalStateException if a correlation ID is given and no outbox
     *         rows match it
     */
    public List<ExpectedOutboxEvent> findDetailedByCorrelationId(
            String correlationId) throws SQLException {

        String scoped = correlationId == null || correlationId.isBlank()
                ? null : correlationId.trim();
        String sql = scoped == null ? """
                SELECT o.id, o.aggregate_type, o.aggregate_id, o.sequence_number,
                       o.status, o.created_at,
                       (SELECT MAX(h.occurred_at)
                          FROM event_history h
                         WHERE h.event_id = o.id
                           AND h.action = 'EVENT_PUBLISHED') AS last_published_at
                FROM outbox_events o
                ORDER BY o.aggregate_type, o.aggregate_id, o.sequence_number
                """ : """
                SELECT o.id, o.aggregate_type, o.aggregate_id, o.sequence_number,
                       o.status, o.created_at,
                       (SELECT MAX(h.occurred_at)
                          FROM event_history h
                         WHERE h.event_id = o.id
                           AND h.action = 'EVENT_PUBLISHED') AS last_published_at
                FROM outbox_events o
                WHERE o.correlation_id = ?
                ORDER BY o.aggregate_type, o.aggregate_id, o.sequence_number
                """;

        List<ExpectedOutboxEvent> rows = new ArrayList<>();

        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            if (scoped != null) {
                stmt.setString(1, scoped);
            }
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    java.sql.Timestamp created = rs.getTimestamp("created_at");
                    java.sql.Timestamp lastPublished =
                            rs.getTimestamp("last_published_at");
                    rows.add(new ExpectedOutboxEvent(
                        rs.getString("id"),
                        rs.getString("aggregate_type"),
                        rs.getString("aggregate_id"),
                        rs.getLong("sequence_number"),
                        rs.getString("status"),
                        created == null ? null : created.toInstant(),
                        lastPublished == null ? null : lastPublished.toInstant()
                    ));
                }
            }
        }

        if (scoped != null && rows.isEmpty()) {
            throw new IllegalStateException(
                    "No outbox events found with correlation_id: " + scoped
            );
        }

        return rows;
    }
}
