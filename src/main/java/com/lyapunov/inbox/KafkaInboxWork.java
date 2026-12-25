package com.lyapunov.inbox;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Business processing for a Kafka record.
 *
 * <p>All database writes must use the supplied connection
 * so they participate in the inbox transaction. External side effects
 * (HTTP, email, payments, object storage) are <b>outside</b> that transaction:
 * delivery is at-least-once, so implementations must record a durable intent
 * in the supplied transaction and call providers with a deterministic
 * idempotency key derived from {@code consumerName} +
 * {@code lyapunov-event-id}. See {@code docs/INTEGRATING_YOUR_APPLICATION.md}.
 */
@FunctionalInterface
public interface KafkaInboxWork {

    void execute(
        Connection connection,
        ConsumerRecord<String, String> record
    ) throws SQLException;
}