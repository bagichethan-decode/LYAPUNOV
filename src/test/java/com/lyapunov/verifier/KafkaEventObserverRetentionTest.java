package com.lyapunov.verifier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaEventObserverRetentionTest {

    private static final long BASE = 1_798_400_000_000L;

    @Test
    void readsPerPartitionOffsetsRecordCountsAndTimestamps() {
        String topic = "lyapunov-retention-" + UUID.randomUUID();
        TopicPartition p0 = new TopicPartition(topic, 0);
        TopicPartition p1 = new TopicPartition(topic, 1);

        MockConsumer<String, String> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(p0, 5L, p1, 0L));
        mock.updateEndOffsets(Map.of(p0, 8L, p1, 2L));

        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();
        UUID d = UUID.randomUUID();
        UUID e = UUID.randomUUID();

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(p0, p1));
            // Non-monotonic timestamps inside p0: offset 5 has BASE+100, offset 6 has BASE+50.
            mock.addRecord(record(topic, 0, 5, BASE + 100, a, 1, "ORDER", "a"));
            mock.addRecord(record(topic, 0, 6, BASE + 50, b, 1, "ORDER", "b"));
            mock.addRecord(record(topic, 0, 7, BASE + 200, c, 1, "ORDER", "c"));
            mock.addRecord(record(topic, 1, 0, BASE + 10, d, 1, "ORDER", "d"));
            mock.addRecord(record(topic, 1, 1, BASE + 20, e, 1, "ORDER", "e"));

            KafkaEventObserver.RetainedRead read =
                observer.readRetainedHistory(Duration.ofSeconds(2));

            assertEquals(5, read.observedEvents().size());
            assertEquals(2, read.partitions().size());

            KafkaEventObserver.PartitionRetention pr0 = read.partitions().get(0);
            assertEquals(0, pr0.partition());
            assertEquals(5L, pr0.beginningOffset());
            assertEquals(8L, pr0.endOffset());
            assertEquals(3, pr0.retainedRecordCount());
            assertEquals(BASE + 100, pr0.firstRetainedTimestampMs(),
                "first retained timestamp is the timestamp of the earliest retained offset");
            assertEquals(BASE + 50, pr0.minRetainedTimestampMs(),
                "minimum retained timestamp covers non-monotonic timestamps too");
            assertTrue(pr0.timestampsValid());

            KafkaEventObserver.PartitionRetention pr1 = read.partitions().get(1);
            assertEquals(1, pr1.partition());
            assertEquals(0L, pr1.beginningOffset());
            assertEquals(2L, pr1.endOffset());
            assertEquals(2, pr1.retainedRecordCount());
            assertEquals(BASE + 10, pr1.minRetainedTimestampMs());
            assertTrue(pr1.timestampsValid());
        }
    }

    @Test
    void physicalRetentionTimestampsIncludeOtherCorrelationsButObservedEventsAreScoped() {
        String topic = "lyapunov-retention-corr-" + UUID.randomUUID();
        TopicPartition p0 = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 3L));

        UUID b = UUID.randomUUID();
        UUID a1 = UUID.randomUUID();
        UUID a2 = UUID.randomUUID();

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic, "corr-A")) {
            mock.rebalance(List.of(p0));
            mock.addRecord(record(topic, 0, 0, BASE - 50_000, b, 1, "ORDER", "b", "corr-B"));
            mock.addRecord(record(topic, 0, 1, BASE, a1, 1, "ORDER", "a", "corr-A"));
            mock.addRecord(record(topic, 0, 2, BASE + 1000, a2, 1, "ORDER", "a", "corr-A"));

            KafkaEventObserver.RetainedRead read =
                observer.readRetainedHistory(Duration.ofSeconds(2));

            assertEquals(2, read.observedEvents().size());
            KafkaEventObserver.PartitionRetention pr0 = read.partitions().get(0);
            assertEquals(3, pr0.retainedRecordCount(),
                "retention applies to the physical partition log, not one correlation header");
            assertEquals(BASE - 50_000, pr0.minRetainedTimestampMs());
        }
    }

    @Test
    void handlesNeverUsedAndFullyExpiredEmptyPartitions() {
        String topic = "lyapunov-retention-empty-" + UUID.randomUUID();
        TopicPartition p0 = new TopicPartition(topic, 0);
        TopicPartition p1 = new TopicPartition(topic, 1);

        MockConsumer<String, String> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(p0, 0L, p1, 4L));
        mock.updateEndOffsets(Map.of(p0, 0L, p1, 4L));

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(p0, p1));

            KafkaEventObserver.RetainedRead read =
                observer.readRetainedHistory(Duration.ofSeconds(2));

            assertEquals(List.of(), read.observedEvents());
            assertEquals(2, read.partitions().size());

            KafkaEventObserver.PartitionRetention pr0 = read.partitions().get(0);
            assertEquals(0L, pr0.beginningOffset());
            assertEquals(0L, pr0.endOffset());
            assertEquals(0, pr0.retainedRecordCount());
            assertNull(pr0.minRetainedTimestampMs());
            assertNull(pr0.firstRetainedTimestampMs());
            assertTrue(pr0.timestampsValid());

            KafkaEventObserver.PartitionRetention pr1 = read.partitions().get(1);
            assertEquals(4L, pr1.beginningOffset());
            assertEquals(4L, pr1.endOffset());
            assertEquals(0, pr1.retainedRecordCount());
            assertNull(pr1.minRetainedTimestampMs());
        }
    }

    @Test
    void unavailableRecordTimestampMarksTimestampsInvalidWithoutBreakingPolling() {
        String topic = "lyapunov-retention-nots-" + UUID.randomUUID();
        TopicPartition p0 = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 2L));

        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(p0));
            mock.addRecord(record(topic, 0, 0, BASE, a, 1, "ORDER", "a"));
            // Legacy / no-timestamp record (ConsumerRecord.NO_TIMESTAMP = -1).
            ConsumerRecord<String, String> noTimestamp =
                new ConsumerRecord<>(topic, 0, 1L, "k", "{}");
            noTimestamp.headers().add("lyapunov-event-id", b.toString().getBytes(StandardCharsets.UTF_8));
            noTimestamp.headers().add("lyapunov-aggregate-type", "ORDER".getBytes(StandardCharsets.UTF_8));
            noTimestamp.headers().add("lyapunov-aggregate-id", "b".getBytes(StandardCharsets.UTF_8));
            noTimestamp.headers().add("lyapunov-sequence", "1".getBytes(StandardCharsets.UTF_8));
            mock.addRecord(noTimestamp);

            KafkaEventObserver.RetainedRead read =
                observer.readRetainedHistory(Duration.ofSeconds(2));

            assertEquals(2, read.observedEvents().size());
            assertFalse(read.partitions().get(0).timestampsValid());
            assertEquals(BASE, read.partitions().get(0).minRetainedTimestampMs());
        }
    }

    @Test
    void readRetainedHistoryStillThrowsOnPartialReadRatherThanReturningPartialScope() {
        String topic = "lyapunov-retention-partial-" + UUID.randomUUID();
        TopicPartition p0 = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 3L));

        try (KafkaEventObserver observer = new KafkaEventObserver(mock, topic)) {
            mock.rebalance(List.of(p0));
            mock.addRecord(record(topic, 0, 0, BASE, UUID.randomUUID(), 1, "ORDER", "a"));
            mock.addRecord(record(topic, 0, 1, BASE, UUID.randomUUID(), 1, "ORDER", "b"));

            assertThrows(IllegalStateException.class,
                () -> observer.readRetainedHistory(Duration.ofMillis(300)));
        }
    }

    private static ConsumerRecord<String, String> record(
        String topic, int partition, long offset, long timestampMs,
        UUID eventId, long sequence, String aggregateType, String aggregateId
    ) {
        return record(topic, partition, offset, timestampMs, eventId, sequence, aggregateType, aggregateId, null);
    }

    private static ConsumerRecord<String, String> record(
        String topic, int partition, long offset, long timestampMs,
        UUID eventId, long sequence, String aggregateType, String aggregateId,
        String correlationId
    ) {
        RecordHeaders headers = new RecordHeaders();
        headers.add("lyapunov-event-id", eventId.toString().getBytes(StandardCharsets.UTF_8));
        headers.add("lyapunov-aggregate-type", aggregateType.getBytes(StandardCharsets.UTF_8));
        headers.add("lyapunov-aggregate-id", aggregateId.getBytes(StandardCharsets.UTF_8));
        headers.add("lyapunov-sequence", Long.toString(sequence).getBytes(StandardCharsets.UTF_8));
        if (correlationId != null) {
            headers.add("lyapunov-correlation-id", correlationId.getBytes(StandardCharsets.UTF_8));
        }
        return new ConsumerRecord<>(
            topic, partition, offset, timestampMs, TimestampType.CREATE_TIME,
            -1, -1, aggregateType + ":" + aggregateId, "{}", headers, Optional.empty()
        );
    }
}
