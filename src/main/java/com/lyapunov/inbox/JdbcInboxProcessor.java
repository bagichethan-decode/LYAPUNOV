package com.lyapunov.inbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** PostgreSQL inbox: deduplication and business writes commit atomically. */
public final class JdbcInboxProcessor {
    private static final String INSERT_SQL = """
            INSERT INTO consumer_inbox (consumer_name, event_id, event_type, received_at, correlation_id)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP, ?)
            ON CONFLICT (consumer_name, event_id) DO NOTHING
            """;
    private static final String MARK_SQL = """
            UPDATE consumer_inbox SET processed_at = CURRENT_TIMESTAMP
             WHERE consumer_name = ? AND event_id = ? AND processed_at IS NULL
            """;
    private static final String DEAD_LETTER_UPSERT_SQL = """
            INSERT INTO consumer_dead_letters (
                consumer_name,
                topic,
                partition_id,
                message_offset,
                record_key,
                record_value,
                record_headers,
                error_type,
                error_message,
                attempts,
                created_at,
                last_attempt_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (
                consumer_name,
                topic,
                partition_id,
                message_offset
            ) DO UPDATE SET
                record_headers = EXCLUDED.record_headers,
                error_type = EXCLUDED.error_type,
                error_message = EXCLUDED.error_message,
                status = 'OPEN',
                resolution_operator = NULL,
                resolution_reason = NULL,
                resolved_at = NULL,
                attempts = consumer_dead_letters.attempts + 1,
                last_attempt_at = CURRENT_TIMESTAMP
            RETURNING attempts
            """;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final DataSource dataSource;

    public JdbcInboxProcessor(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /** Returns DUPLICATE without running work when this consumer already committed the event. */
    public InboxProcessingResult process(String consumerName, UUID eventId, String eventType, InboxWork work) throws SQLException {
        return process(consumerName, eventId, eventType, null, work);
    }

    /** Returns DUPLICATE without running work when this consumer already committed the event. */
    public InboxProcessingResult process(String consumerName, UUID eventId, String eventType, String correlationId, InboxWork work) throws SQLException {
        InboxKey key = new InboxKey(consumerName, eventId);
        if (eventType == null || eventType.isBlank()) throw new IllegalArgumentException("eventType must not be blank");
        Objects.requireNonNull(work, "work must not be null");

        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                int inserted;
                try (PreparedStatement statement = connection.prepareStatement(INSERT_SQL)) {
                    statement.setString(1, key.consumerName());
                    statement.setObject(2, key.eventId());
                    statement.setString(3, eventType);
                    statement.setString(4, correlationId);
                    inserted = statement.executeUpdate();
                }
                if (inserted == 0) {
                    try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 SELECT event_type
                                   FROM consumer_inbox
                                  WHERE consumer_name = ? AND event_id = ?
                                 """)) {
                        statement.setString(1, key.consumerName());
                        statement.setObject(2, key.eventId());

                        try (ResultSet result = statement.executeQuery()) {
                            if (!result.next()) {
                                throw new SQLException(
                                    "Conflicting inbox event disappeared"
                                );
                            }

                            String existingEventType = result.getString(1);

                            if (!eventType.equals(existingEventType)) {
                                throw new SQLException(
                                    "Event ID collision: existing event type is "
                                        + existingEventType
                                        + " but received "
                                        + eventType
                                );
                            }
                        }
                    }

                    try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 UPDATE consumer_inbox
                                    SET correlation_id = COALESCE(correlation_id, ?)
                                  WHERE consumer_name = ? AND event_id = ?
                                 """)) {
                        statement.setString(1, correlationId);
                        statement.setString(2, key.consumerName());
                        statement.setObject(3, key.eventId());
                        statement.executeUpdate();
                    }
                    connection.commit();
                    return InboxProcessingResult.DUPLICATE;
                }

                work.execute(connection);
                try (PreparedStatement statement = connection.prepareStatement(MARK_SQL)) {
                    statement.setString(1, key.consumerName());
                    statement.setObject(2, key.eventId());
                    int updated = statement.executeUpdate();
                    if (updated != 1) throw new SQLException("Inbox row was not marked processed; updated=" + updated);
                }
                connection.commit();
                return InboxProcessingResult.PROCESSED;
            } catch (SQLException | RuntimeException failure) {
                try { connection.rollback(); } catch (SQLException rollbackFailure) { failure.addSuppressed(rollbackFailure); }
                throw failure;
            } finally {
                try { connection.setAutoCommit(originalAutoCommit); } catch (SQLException ignored) { /* connection closes below */ }
            }
        }
    }

    /**
     * Durably records a permanently invalid Kafka message.
     * The unique topic/partition/offset key makes retries idempotent:
     * repeated calls update the same row instead of inserting a duplicate.
     */
    public void recordDeadLetter(
        String consumerName,
        ConsumerRecord<String, String> record,
        Exception failure
    ) throws SQLException {
        recordFailedAttempt(consumerName, record, failure);
    }

    /**
     * Records one failed delivery attempt for a Kafka record and returns the
     * durable attempt count for that {@code (consumer, topic, partition, offset)}.
     *
     * <p>The count survives consumer restarts, so poison-pill protection is
     * bounded by total attempts rather than attempts in one process lifetime.
     */
    public int recordFailedAttempt(
        String consumerName,
        ConsumerRecord<String, String> record,
        Exception failure
    ) throws SQLException {

        Objects.requireNonNull(consumerName, "consumerName must not be null");
        Objects.requireNonNull(record, "record must not be null");
        Objects.requireNonNull(failure, "failure must not be null");

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(DEAD_LETTER_UPSERT_SQL)) {

            statement.setString(1, consumerName);
            statement.setString(2, record.topic());
            statement.setInt(3, record.partition());
            statement.setLong(4, record.offset());
            statement.setString(5, record.key());
            statement.setString(6, record.value());
            statement.setString(7, serializeHeaders(record));
            statement.setString(8, failure.getClass().getName());
            statement.setString(9, failure.getMessage());

            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("Dead-letter upsert returned no attempt count");
                }
                return result.getInt(1);
            }
        }
    }

    /** Preserves Kafka headers (UTF-8 text) so an operator can replay the record faithfully. */
    private static String serializeHeaders(ConsumerRecord<String, String> record) {
        var headers = JSON.createObjectNode();
        for (Header header : record.headers()) {
            if (header.value() != null) {
                headers.put(
                    header.key(),
                    new String(header.value(), StandardCharsets.UTF_8)
                );
            }
        }
        return headers.toString();
    }
}

