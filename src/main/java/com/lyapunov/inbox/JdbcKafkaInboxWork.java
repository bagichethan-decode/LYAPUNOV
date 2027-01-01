package com.lyapunov.inbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Objects;
import java.util.UUID;

/**
 * Default business work for {@link KafkaInboxConsumer}: projects each event into
 * {@code consumer_processed_events} using the inbox transaction connection.
 *
 * <p>Because the projection insert shares the inbox transaction, both rows
 * commit or roll back together, and duplicate Kafka deliveries are filtered by
 * the inbox before this work runs.
 *
 * <p>Payloads explicitly flagged {@code "poison": true} are permanently
 * invalid business payloads for this sample work and are always rejected, so
 * the consumer's bounded-retry dead-letter path can be exercised end to end.
 * Every other payload (including non-JSON text) is projected unchanged.
 */
public final class JdbcKafkaInboxWork implements KafkaInboxWork {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String INSERT_SQL = """
        INSERT INTO consumer_processed_events (
            consumer_name,
            event_id,
            event_type,
            aggregate_type,
            aggregate_id,
            sequence_number,
            payload,
            correlation_id
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (consumer_name, event_id) DO NOTHING
        """;

    private final String consumerName;

    public JdbcKafkaInboxWork(String consumerName) {
        if (consumerName == null || consumerName.isBlank()) {
            throw new IllegalArgumentException("consumerName must not be blank");
        }
        this.consumerName = consumerName;
    }

    @Override
    public void execute(Connection connection, ConsumerRecord<String, String> record)
        throws SQLException {

        Objects.requireNonNull(connection, "connection must not be null");
        Objects.requireNonNull(record, "record must not be null");

        String eventIdHeader = header(record, "lyapunov-event-id");
        if (eventIdHeader == null || eventIdHeader.isBlank()) {
            throw new SQLException("Missing required Kafka header: lyapunov-event-id");
        }

        UUID eventId;
        try {
            eventId = UUID.fromString(eventIdHeader);
        } catch (IllegalArgumentException failure) {
            throw new SQLException(
                "Invalid lyapunov-event-id header: " + eventIdHeader,
                failure
            );
        }

        String eventType = header(record, "lyapunov-event-type");
        if (eventType == null || eventType.isBlank()) {
            throw new SQLException("Missing required Kafka header: lyapunov-event-type");
        }

        String aggregateType = header(record, "lyapunov-aggregate-type");
        String aggregateId = header(record, "lyapunov-aggregate-id");
        String sequenceHeader = header(record, "lyapunov-sequence");

        Long sequenceNumber = null;
        if (sequenceHeader != null && !sequenceHeader.isBlank()) {
            try {
                sequenceNumber = Long.parseLong(sequenceHeader);
            } catch (NumberFormatException failure) {
                throw new SQLException(
                    "Invalid lyapunov-sequence header: " + sequenceHeader,
                    failure
                );
            }
        }

        if (isPoisonPayload(record.value())) {
            throw new SQLException(
                "Poison payload rejected by business work (poison=true) for event " + eventId);
        }

        try (PreparedStatement statement = connection.prepareStatement(INSERT_SQL)) {
            statement.setString(1, consumerName);
            statement.setObject(2, eventId);
            statement.setString(3, eventType);
            if (aggregateType == null || aggregateType.isBlank()) {
                statement.setNull(4, Types.VARCHAR);
            } else {
                statement.setString(4, aggregateType);
            }
            if (aggregateId == null || aggregateId.isBlank()) {
                statement.setNull(5, Types.VARCHAR);
            } else {
                statement.setString(5, aggregateId);
            }
            if (sequenceNumber == null) {
                statement.setNull(6, Types.BIGINT);
            } else {
                statement.setLong(6, sequenceNumber);
            }
            statement.setString(7, record.value());
            statement.setString(8, header(record, "lyapunov-correlation-id"));
            statement.executeUpdate();
        }
    }

    static boolean isPoisonPayload(String payloadJson) {
        if (payloadJson == null || payloadJson.isBlank()) {
            return false;
        }
        try {
            var payload = JSON.readTree(payloadJson);
            return payload.isObject()
                && payload.path("poison").isBoolean()
                && payload.path("poison").booleanValue();
        } catch (Exception malformedJson) {
            return false;
        }
    }

    private static String header(
        ConsumerRecord<String, String> record,
        String name
    ) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8).trim();
    }
}
