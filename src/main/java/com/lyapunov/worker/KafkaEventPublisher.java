package com.lyapunov.worker;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosCrashError;
import com.lyapunov.chaos.ChaosException;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.model.OutboxEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public final class KafkaEventPublisher implements EventPublisher {
    private final Producer<String, String> producer;
    private final String topic;
    private final ChaosController chaos;

    public KafkaEventPublisher(Properties properties, String topic) {
        this(new KafkaProducer<>(validated(properties)), topic, ChaosController.global());
    }

    /** Accepts an injected producer (e.g. for deterministic tests or custom Kafka clients). */
    public KafkaEventPublisher(Producer<String, String> producer, String topic) {
        this(producer, topic, ChaosController.global());
    }

    KafkaEventPublisher(
        Producer<String, String> producer,
        String topic,
        ChaosController chaos
    ) {
        if (producer == null) throw new IllegalArgumentException("producer must not be null");
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("topic must not be blank");
        this.producer = producer;
        this.topic = topic;
        this.chaos = java.util.Objects.requireNonNull(chaos, "chaos must not be null");
    }

    private static Properties validated(Properties source) {
        if (source == null) throw new IllegalArgumentException("properties must not be null");
        Properties copy = new Properties();
        copy.putAll(source);
        copy.putIfAbsent("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        copy.putIfAbsent("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        copy.putIfAbsent("acks", "all");
        copy.putIfAbsent("enable.idempotence", "true");
        copy.putIfAbsent("max.in.flight.requests.per.connection", "5");
        if (!"all".equals(copy.getProperty("acks"))) {
            throw new IllegalArgumentException("Kafka producer acks must be all");
        }
        if (!Boolean.parseBoolean(copy.getProperty("enable.idempotence"))) {
            throw new IllegalArgumentException("Kafka producer idempotence must be enabled");
        }
        com.lyapunov.kafka.KafkaClientConfig.applySecurity(copy);
        return copy;
    }

    @Override
    public void publish(OutboxEvent event) throws Exception {
        if (event == null) throw new IllegalArgumentException("event must not be null");

        if (chaos.inject(ChaosFault.BROKER_OUTAGE)) {
            throw new ChaosException(
                ChaosFault.BROKER_OUTAGE,
                "broker unavailable"
            );
        }
        if (chaos.inject(ChaosFault.SLOW_PUBLISH)) {
            Thread.sleep(750);
        }

        String key = event.aggregateType() + ":" + event.aggregateId();
        ProducerRecord<String, String> record =
            new ProducerRecord<>(topic, null, key, event.payload());
        addHeader(record, "lyapunov-event-id", event.id().toString());
        addHeader(record, "lyapunov-event-type", event.eventType());
        addHeader(record, "lyapunov-aggregate-type", event.aggregateType());
        addHeader(record, "lyapunov-aggregate-id", event.aggregateId());
        addHeader(record, "lyapunov-sequence", Long.toString(event.sequenceNumber()));
        if (event.correlationId() != null && !event.correlationId().isBlank()) {
            addHeader(record, "lyapunov-correlation-id", event.correlationId());
        }
        producer.send(record).get(30, TimeUnit.SECONDS);

        // This fault is armed after Kafka has acknowledged the record and
        // before OutboxRelayWorker can call store.published(...). It is fatal
        // so the event is not marked PUBLISHED and is not failed into a retry
        // state by the ordinary exception path.
        if (chaos.inject(ChaosFault.POST_PUBLISH_CRASH)) {
            throw new ChaosCrashError(
                ChaosFault.POST_PUBLISH_CRASH,
                "crashed after Kafka accepted event " + event.id()
            );
        }
    }

    private static void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}