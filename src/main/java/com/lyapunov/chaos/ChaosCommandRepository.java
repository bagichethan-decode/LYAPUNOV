package com.lyapunov.chaos;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * PostgreSQL-backed control channel for chaos commands.
 *
 * <p>The database is the source of truth so a command can be armed by an
 * operator process and observed by worker/consumer processes that were
 * already running.
 */
public final class ChaosCommandRepository {

    private final DataSource dataSource;

    /**
     * @param dataSource database used for the control channel
     */
    public ChaosCommandRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(
            dataSource,
            "dataSource must not be null"
        );
    }

    /**
     * Persists a fault command.
     *
     * @param fault fault to inject
     * @param duration how long the fault remains active
     * @param requestedBy operator identity recorded for evidence
     * @return persisted command
     * @throws SQLException when the command cannot be stored
     */
    public ChaosCommand arm(
        ChaosFault fault,
        Duration duration,
        String requestedBy
    ) throws SQLException {
        Objects.requireNonNull(fault, "fault must not be null");
        Objects.requireNonNull(duration, "duration must not be null");

        if (fault == ChaosFault.NONE || duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(
                "A chaos command needs a real fault and positive duration"
            );
        }

        String sql = """
                INSERT INTO chaos_commands
                    (fault, duration_ms, requested_by, expires_at)
                VALUES (?, ?, ?, ?)
                RETURNING id, fault, duration_ms, requested_by, created_at, expires_at
                """;

        Instant expiresAt = Instant.now().plus(duration);

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, fault.name());
            statement.setLong(2, duration.toMillis());
            statement.setString(
                3,
                requestedBy == null || requestedBy.isBlank()
                    ? "operator"
                    : requestedBy
            );
            statement.setTimestamp(4, Timestamp.from(expiresAt));

            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("Chaos command insert returned no row");
                }
                return read(result);
            }
        }
    }

    /**
     * @return newest unexpired, uncleared command, if any
     * @throws SQLException when the lookup fails
     */
    public Optional<ChaosCommand> active() throws SQLException {
        String sql = """
                SELECT id, fault, duration_ms, requested_by, created_at, expires_at
                FROM chaos_commands
                WHERE cleared_at IS NULL AND expires_at > clock_timestamp()
                ORDER BY id DESC
                LIMIT 1
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet result = statement.executeQuery()) {
            return result.next()
                ? Optional.of(read(result))
                : Optional.empty();
        }
    }

    /**
     * Clears all active commands immediately.
     *
     * @return number of commands cleared
     * @throws SQLException when the update fails
     */
    public int clear() throws SQLException {
        String sql = """
                UPDATE chaos_commands
                SET cleared_at = clock_timestamp(),
                    expires_at = clock_timestamp()
                WHERE cleared_at IS NULL AND expires_at > clock_timestamp()
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            return statement.executeUpdate();
        }
    }

    /**
     * @return recent commands, newest first, for evidence reports
     * @throws SQLException when the lookup fails
     */
    public java.util.List<ChaosCommand> recent(int limit) throws SQLException {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be positive");
        }

        String sql = """
                SELECT id, fault, duration_ms, requested_by, created_at, expires_at
                FROM chaos_commands
                ORDER BY id DESC
                LIMIT ?
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, limit);
            try (ResultSet result = statement.executeQuery()) {
                java.util.List<ChaosCommand> commands = new java.util.ArrayList<>();
                while (result.next()) {
                    commands.add(read(result));
                }
                return commands;
            }
        }
    }

    private static ChaosCommand read(ResultSet result) throws SQLException {
        return new ChaosCommand(
            result.getLong("id"),
            ChaosFault.parse(result.getString("fault")),
            result.getLong("duration_ms"),
            result.getString("requested_by"),
            result.getTimestamp("created_at").toInstant(),
            result.getTimestamp("expires_at").toInstant()
        );
    }
}
