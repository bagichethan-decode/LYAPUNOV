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
}
