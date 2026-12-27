package com.lyapunov.verifier;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * Observes live LYAPUNOV events from Kafka.
 *
 * <p>{@code KafkaEventPublisher} writes event metadata into Kafka record
 * headers ({@code lyapunov-event-id}, {@code lyapunov-aggregate-type},
 * {@code lyapunov-aggregate-id}, {@code lyapunov-sequence}, and optionally
 * {@code lyapunov-correlation-id}) and sends the business payload as the record
 * value. This observer reads that metadata from the headers; the record value
 * is an arbitrary application payload and is not expected to contain an event
 * envelope.
 *
 * <p>When a correlation ID is supplied, only records carrying the matching
 * {@code lyapunov-correlation-id} header are observed; other records are
 * ignored while the topic is still read to its end.
 */
public class KafkaEventObserver implements AutoCloseable {

    public static final String EVENT_ID_HEADER = "lyapunov-event-id";
    public static final String AGGREGATE_TYPE_HEADER = "lyapunov-aggregate-type";
    public static final String AGGREGATE_ID_HEADER = "lyapunov-aggregate-id";
    public static final String SEQUENCE_HEADER = "lyapunov-sequence";
    public static final String CORRELATION_ID_HEADER = "lyapunov-correlation-id";

    private final Consumer<String, String> consumer;
    private final String correlationId;

    public KafkaEventObserver(
            String bootstrapServers,
            String groupId,
            String topic) {
        this(bootstrapServers, groupId, topic, null);
    }

    public KafkaEventObserver(
            String bootstrapServers,
            String groupId,
            String topic,
            String correlationId) {
        this(createConsumer(bootstrapServers, groupId), topic, correlationId);
    }

    KafkaEventObserver(Consumer<String, String> consumer, String topic) {
        this(consumer, topic, null);
    }

    KafkaEventObserver(
            Consumer<String, String> consumer,
            String topic,
            String correlationId) {
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        this.correlationId = correlationId == null || correlationId.isBlank()
                ? null : correlationId.trim();
        this.consumer.subscribe(List.of(topic));
    }

    private static Consumer<String, String> createConsumer(
            String bootstrapServers,
            String groupId) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("bootstrapServers must not be blank");
        }
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }

        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );
        properties.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        com.lyapunov.kafka.KafkaClientConfig.applySecurity(properties);
        return new KafkaConsumer<>(properties);
    }

    public List<EventVerifier.ObservedEvent> poll(
            int expectedCount,
            Duration timeout) {

        if (expectedCount < 0) {
            throw new IllegalArgumentException("expectedCount must not be negative");
        }
        if (timeout == null || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }

        List<EventVerifier.ObservedEvent> events = new ArrayList<>();
        if (expectedCount == 0) {
            return events;
        }

        long deadline = System.nanoTime() + timeout.toNanos();

        while (events.size() < expectedCount
                && System.nanoTime() < deadline) {

            Duration remaining = Duration.ofNanos(
                    Math.max(1, deadline - System.nanoTime())
            );

            Duration pollTimeout =
                    remaining.compareTo(Duration.ofSeconds(1)) > 0
                            ? Duration.ofSeconds(1)
                            : remaining;

            for (ConsumerRecord<String, String> record : consumer.poll(pollTimeout)) {
                if (!inScope(record)) {
                    continue;
                }
                events.add(parse(record));

                if (events.size() >= expectedCount) {
                    break;
                }
            }
        }

        return events;
    }

    /**
     * Reads every record up to the end offsets seen when partitions were
     * assigned. Unlike {@link #poll}, it does not stop at an expected count, so
     * extra and duplicate records are observed.
     *
     * @throws IllegalStateException if the end is not reached within the timeout
     */
    public List<EventVerifier.ObservedEvent> pollToEnd(Duration timeout) {
        if (timeout == null || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }

        List<EventVerifier.ObservedEvent> events = new ArrayList<>();
        Map<TopicPartition, Long> endOffsets = null;
        long deadline = System.nanoTime() + timeout.toNanos();

        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record
                    : consumer.poll(Duration.ofMillis(200))) {
                if (!inScope(record)) {
                    continue;
                }
                events.add(parse(record));
            }

            if (endOffsets == null && !consumer.assignment().isEmpty()) {
                endOffsets = consumer.endOffsets(consumer.assignment());
            }

            if (endOffsets != null && endOffsets.entrySet().stream()
                    .allMatch(end -> consumer.position(end.getKey()) >= end.getValue())) {
                return events;
            }
        }

        // A partial read could hide a duplicate, so never return one.
        throw new IllegalStateException(
                "Could not read the topic to its end within " + timeout
        );
    }

    private boolean inScope(ConsumerRecord<String, String> record) {
        if (correlationId == null) {
            return true;
        }
        Header header = record.headers().lastHeader(CORRELATION_ID_HEADER);
        return header != null && header.value() != null
                && correlationId.equals(
                        new String(header.value(), StandardCharsets.UTF_8).trim()
                );
    }

    static EventVerifier.ObservedEvent parse(ConsumerRecord<String, String> record) {
        Objects.requireNonNull(record, "record must not be null");

        String eventId = requiredHeader(record, EVENT_ID_HEADER);
        String aggregateType = requiredHeader(record, AGGREGATE_TYPE_HEADER);
        String aggregateId = requiredHeader(record, AGGREGATE_ID_HEADER);
        String sequenceRaw = requiredHeader(record, SEQUENCE_HEADER);

        long sequenceNumber;
        try {
            sequenceNumber = Long.parseLong(sequenceRaw);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(
                    "Invalid LYAPUNOV Kafka event: " + SEQUENCE_HEADER
                            + " is not a number: " + sequenceRaw,
                    failure
            );
        }

        try {
            java.util.UUID.fromString(eventId);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(
                    "Invalid LYAPUNOV Kafka event: " + EVENT_ID_HEADER
                            + " is not a UUID: " + eventId,
                    failure
            );
        }

        return new EventVerifier.ObservedEvent(
                eventId,
                aggregateType,
                aggregateId,
                sequenceNumber
        );
    }

    private static String requiredHeader(
            ConsumerRecord<String, String> record,
            String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new IllegalArgumentException(
                    "Invalid LYAPUNOV Kafka event: missing Kafka header " + name
            );
        }
        String value = new String(header.value(), StandardCharsets.UTF_8).trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException(
                    "Invalid LYAPUNOV Kafka event: blank Kafka header " + name
            );
        }
        return value;
    }

    @Override
    public void close() {
        consumer.close();
    }
}
