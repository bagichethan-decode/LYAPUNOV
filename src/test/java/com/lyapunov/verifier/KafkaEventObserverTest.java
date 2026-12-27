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
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    void pollToEndSeesDuplicateBeyondTheExpectedCount() {
        String topic = "lyapunov-duplicate";
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 4L));

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(partition));
            mock.addRecord(event(topic, 0, a, 1));
            mock.addRecord(event(topic, 1, b, 2));
            mock.addRecord(event(topic, 2, c, 3));
            mock.addRecord(event(topic, 3, b, 2)); // redelivered

            List<EventVerifier.ObservedEvent> observed =
                observer.pollToEnd(Duration.ofSeconds(2));
            ReliabilityReport report = new EventVerifier().verify(
                List.of(expected(a, 1), expected(b, 2), expected(c, 3)), observed
            );

            assertEquals(4, observed.size());
            assertEquals(List.of(b.toString()), report.duplicateEventIds());
            assertFalse(report.isReliable());
        }
    }

    @Test
    void pollToEndFailsRatherThanReturningAPartialRead() {
        String topic = "lyapunov-partial";
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 2L));

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(partition));
            mock.addRecord(event(topic, 0, UUID.randomUUID(), 1));

            assertThrows(
                IllegalStateException.class,
                () -> observer.pollToEnd(Duration.ofMillis(300))
            );
        }
    }

    @Test
    void scopedPollToEndIgnoresRecordsOutsideCorrelationScope() {
        String topic = "lyapunov-scoped-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 4L));

        try (KafkaEventObserver observer =
                 new KafkaEventObserver(mock, topic, "corr-A")) {
            mock.rebalance(List.of(partition));
            mock.addRecord(event(topic, 0, a, 1, "corr-A"));
            mock.addRecord(event(topic, 1, b, 2, "corr-B"));
            mock.addRecord(event(topic, 2, c, 3, null));
            mock.addRecord(event(topic, 3, a, 1, "corr-A")); // redelivered

            List<EventVerifier.ObservedEvent> observed =
                observer.pollToEnd(Duration.ofSeconds(2));
            ReliabilityReport report = new EventVerifier().verify(
                List.of(expected(a, 1)), observed
            );

            assertEquals(2, observed.size());
            assertEquals(List.of(a.toString()), observed.stream()
                .map(EventVerifier.ObservedEvent::eventId)
                .distinct()
                .toList());
            assertEquals(List.of(a.toString()), report.duplicateEventIds());
            assertEquals(List.of(), report.unexpectedEventIds());
            assertFalse(report.isReliable());
        }
    }

    @Test
    void scopedPollReadsOnlyMatchingRecords() {
        String topic = "lyapunov-scoped-poll-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaEventObserver observer =
                 new KafkaEventObserver(mock, topic, "corr-A")) {
            mock.rebalance(List.of(partition));
            mock.addRecord(event(topic, 0, a, 1, "corr-B"));
            mock.addRecord(event(topic, 1, b, 2, "corr-A"));

            List<EventVerifier.ObservedEvent> events =
                observer.poll(1, Duration.ofSeconds(2));

            assertEquals(1, events.size());
            assertEquals(b.toString(), events.get(0).eventId());
        }
    }

    @Test
    void scopedPollToEndReturnsEmptyWhenNoCorrelationMatches() {
        String topic = "lyapunov-scoped-empty-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 2L));

        try (KafkaEventObserver observer =
                 new KafkaEventObserver(mock, topic, "corr-A")) {
            mock.rebalance(List.of(partition));
            mock.addRecord(event(topic, 0, UUID.randomUUID(), 1, "corr-B"));
            mock.addRecord(event(topic, 1, UUID.randomUUID(), 2, null));

            assertEquals(
                List.of(),
                observer.pollToEnd(Duration.ofSeconds(2))
            );
        }
    }

    private static ConsumerRecord<String, String> event(
        String topic, long offset, UUID id, long sequence
    ) {
        return event(topic, offset, id, sequence, null);
    }

    private static ConsumerRecord<String, String> event(
        String topic, long offset, UUID id, long sequence, String correlationId
    ) {
        ConsumerRecord<String, String> record =
            new ConsumerRecord<>(topic, 0, offset, "key", "{}");
        record.headers()
            .add("lyapunov-event-id", id.toString().getBytes(StandardCharsets.UTF_8))
            .add("lyapunov-aggregate-type", "ORDER".getBytes(StandardCharsets.UTF_8))
            .add("lyapunov-aggregate-id", "order-1".getBytes(StandardCharsets.UTF_8))
            .add("lyapunov-sequence",
                Long.toString(sequence).getBytes(StandardCharsets.UTF_8));
        if (correlationId != null) {
            record.headers().add(
                "lyapunov-correlation-id",
                correlationId.getBytes(StandardCharsets.UTF_8)
            );
        }
        return record;
    }

    private static EventVerifier.ExpectedEvent expected(UUID id, long sequence) {
        return new EventVerifier.ExpectedEvent(id.toString(), "ORDER", "order-1", sequence);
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
