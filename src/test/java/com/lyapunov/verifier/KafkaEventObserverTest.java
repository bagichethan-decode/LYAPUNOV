package com.lyapunov.verifier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KafkaEventObserverTest {

    @Test
    void readsEventMetadataFromHeadersNotFromPayload() {
        UUID eventId = UUID.randomUUID();
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "lyapunov.events", 0, 0L, "ORDER:order-1", "{\"orderId\":\"order-1\"}"
        );
        record.headers().add(
            "lyapunov-event-id",
            eventId.toString().getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-type",
            "ORDER".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-id",
            "order-1".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-sequence",
            "7".getBytes(StandardCharsets.UTF_8)
        );

        EventVerifier.ObservedEvent parsed = KafkaEventObserver.parse(record);

        assertEquals(eventId.toString(), parsed.eventId());
        assertEquals("ORDER", parsed.aggregateType());
        assertEquals("order-1", parsed.aggregateId());
        assertEquals(7L, parsed.sequenceNumber());
    }

    @Test
    void pollReturnsObservedEventsFromMockConsumer() {
        String topic = "lyapunov-observer-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID eventId = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> record = new ConsumerRecord<>(
                topic, 0, 0L, "key", "{\"amount\":1250}"
            );
            record.headers().add(
                "lyapunov-event-id",
                eventId.toString().getBytes(StandardCharsets.UTF_8)
            );
            record.headers().add(
                "lyapunov-aggregate-type",
                "ORDER".getBytes(StandardCharsets.UTF_8)
            );
            record.headers().add(
                "lyapunov-aggregate-id",
                "order-42".getBytes(StandardCharsets.UTF_8)
            );
            record.headers().add(
                "lyapunov-sequence",
                "1".getBytes(StandardCharsets.UTF_8)
            );
            mock.addRecord(record);

            List<EventVerifier.ObservedEvent> events =
                observer.poll(1, Duration.ofSeconds(2));

            assertEquals(1, events.size());
            assertEquals(eventId.toString(), events.get(0).eventId());
            assertEquals("order-42", events.get(0).aggregateId());
            assertEquals(1L, events.get(0).sequenceNumber());
        }
    }

    @Test
    void missingHeaderIsRejected() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "lyapunov.events", 0, 0L, "key",
            "{\"eventId\":\"payload-is-not-metadata\"}"
        );

        assertThrows(
            IllegalArgumentException.class,
            () -> KafkaEventObserver.parse(record)
        );
    }

    @Test
    void nonNumericSequenceHeaderIsRejected() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "lyapunov.events", 0, 0L, "key", "{}"
        );
        record.headers().add(
            "lyapunov-event-id",
            UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-type",
            "ORDER".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-id",
            "order-1".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-sequence",
            "not-a-number".getBytes(StandardCharsets.UTF_8)
        );

        assertThrows(
            IllegalArgumentException.class,
            () -> KafkaEventObserver.parse(record)
        );
    }
}
