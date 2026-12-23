package com.lyapunov.repository;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.model.ConsumerDeadLetter;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Operator inspection and resolution store for consumer dead letters. */
public final class ConsumerDeadLetterRepository {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, String>> HEADER_MAP =
        new TypeReference<>() {};

    private static final String COLUMNS = """
            id, consumer_name, topic, partition_id, message_offset,
            record_key, record_value, record_headers, error_type, error_message,
            attempts, status, resolution_operator, resolution_reason,
            created_at, last_attempt_at, resolved_at
            """;

    private final DataSource dataSource;

    public ConsumerDeadLetterRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(
            dataSource,
            "dataSource must not be null"
        );
    }

    /** Lists dead letters newest first, optionally filtered by status. */
    public List<ConsumerDeadLetter> list(
        ConsumerDeadLetter.Status status,
        int limit,
        int offset
    ) throws SQLException {

        if (limit < 1 || limit > 500) {
            throw new IllegalArgumentException("limit must be 1-500");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must not be negative");
        }

        String sql = status == null
            ? """
                SELECT %s
                FROM consumer_dead_letters
                ORDER BY created_at DESC, id DESC
                LIMIT ? OFFSET ?
                """.formatted(COLUMNS)
            : """
                SELECT %s
                FROM consumer_dead_letters
                WHERE status = ?
                ORDER BY created_at DESC, id DESC
                LIMIT ? OFFSET ?
                """.formatted(COLUMNS);

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            int index = 1;
            if (status != null) {
                statement.setString(index++, status.name());
            }
            statement.setInt(index++, limit);
            statement.setInt(index, offset);

            List<ConsumerDeadLetter> rows = new ArrayList<>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    rows.add(read(result));
                }
            }
            return rows;
        }
    }

    /** Returns a dead letter by ID regardless of resolution status. */
    public Optional<ConsumerDeadLetter> findById(long id) throws SQLException {
        return findOne("""
                SELECT %s
                FROM consumer_dead_letters
                WHERE id = ?
                """.formatted(COLUMNS), id);
    }

    /** Returns an unresolved dead letter by ID, if it still exists. */
    public Optional<ConsumerDeadLetter> findOpenById(long id) throws SQLException {
        return findOne("""
                SELECT %s
                FROM consumer_dead_letters
                WHERE id = ? AND status = 'OPEN'
                """.formatted(COLUMNS), id);
    }

    private Optional<ConsumerDeadLetter> findOne(String sql, long id)
        throws SQLException {

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next()
                    ? Optional.of(read(result))
                    : Optional.empty();
            }
        }
    }

    /**
     * Atomically marks an OPEN dead letter as REPLAYED or SKIPPED.
     *
     * @return true when the row transitioned, false when missing or already resolved
     */
    public boolean resolve(
        long id,
        ConsumerDeadLetter.Status resolution,
        String operator,
        String reason
    ) throws SQLException {

        if (resolution != ConsumerDeadLetter.Status.REPLAYED
            && resolution != ConsumerDeadLetter.Status.SKIPPED) {
            throw new IllegalArgumentException(
                "resolution must be REPLAYED or SKIPPED"
            );
        }
        requireNonBlank(operator, "operator");
        requireNonBlank(reason, "reason");

        String sql = """
                UPDATE consumer_dead_letters
                SET status = ?,
                    resolution_operator = ?,
                    resolution_reason = ?,
                    resolved_at = CURRENT_TIMESTAMP
                WHERE id = ? AND status = 'OPEN'
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, resolution.name());
            statement.setString(2, operator.trim());
            statement.setString(3, reason.trim());
            statement.setLong(4, id);
            return statement.executeUpdate() == 1;
        }
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    private static ConsumerDeadLetter read(ResultSet result) throws SQLException {
        String headersJson = result.getString("record_headers");
        Map<String, String> headers;
        try {
            headers = headersJson == null || headersJson.isBlank()
                ? Map.of()
                : JSON.readValue(headersJson, HEADER_MAP);
        } catch (Exception failure) {
            throw new SQLException(
                "Invalid record_headers JSON for dead letter "
                    + result.getLong("id"),
                failure
            );
        }

        var resolvedAt = result.getTimestamp("resolved_at");

        return new ConsumerDeadLetter(
            result.getLong("id"),
            result.getString("consumer_name"),
            result.getString("topic"),
            result.getInt("partition_id"),
            result.getLong("message_offset"),
            result.getString("record_key"),
            result.getString("record_value"),
            headers,
            result.getString("error_type"),
            result.getString("error_message"),
            result.getInt("attempts"),
            ConsumerDeadLetter.Status.valueOf(result.getString("status")),
            result.getString("resolution_operator"),
            result.getString("resolution_reason"),
            result.getTimestamp("created_at").toInstant(),
            result.getTimestamp("last_attempt_at").toInstant(),
            resolvedAt == null ? null : resolvedAt.toInstant()
        );
    }
}
