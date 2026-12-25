package com.lyapunov.worker;

import com.lyapunov.model.OutboxEvent;
import com.lyapunov.model.OutboxEvent.EventStatus;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaEventPublisherTest {

    @Test
    void publishesEventWithAggregateKeyPayloadAndReliabilityHeaders()
        throws Exception {

        MockProducer<String, String> producer = mockProducer();
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "lyapunov.events");
        OutboxEvent event = event();

        publisher.publish(event);

        List<ProducerRecord<String, String>> history = producer.history();
        assertEquals(1, history.size());

        ProducerRecord<String, String> record = history.get(0);
        assertEquals("lyapunov.events", record.topic());
        assertEquals("Order:order-42", record.key());
        assertEquals(event.payload(), record.value());

        assertEquals(event.id().toString(), header(record, "lyapunov-event-id"));
        assertEquals("ORDER_CREATED", header(record, "lyapunov-event-type"));
        assertEquals("Order", header(record, "lyapunov-aggregate-type"));
        assertEquals("order-42", header(record, "lyapunov-aggregate-id"));
        assertEquals("7", header(record, "lyapunov-sequence"));
        assertNull(record.headers().lastHeader("lyapunov-correlation-id"));
    }

    @Test
    void publishesCorrelationHeaderWhenEventHasCorrelationId() throws Exception {
        MockProducer<String, String> producer = mockProducer();
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "lyapunov.events");
        Instant now = Instant.now();
        OutboxEvent event = new OutboxEvent(
            UUID.randomUUID(),
            "Order",
            "order-42",
            7,
            "ORDER_CREATED",
            "{\"orderId\":\"order-42\"}",
            EventStatus.CLAIMED,
            0,
            "test-worker",
            UUID.randomUUID(),
            now.plusSeconds(30),
            now,
            now,
            "order-42-trace-001"
        );

        publisher.publish(event);

        assertEquals(1, producer.history().size());
        assertEquals("order-42-trace-001",
            header(producer.history().get(0), "lyapunov-correlation-id"));
    }

    @Test
    void closeFlushesAndClosesProducer() throws Exception {
        MockProducer<String, String> producer = mockProducer();
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "lyapunov.events");

        publisher.close();

        assertTrue(producer.flushed(), "close must flush buffered records");
        assertTrue(producer.closed(), "close must release the producer");
    }

    @Test
    void propagatesProducerSendFailure() {
        MockProducer<String, String> producer = mockProducer();
        producer.sendException = new RuntimeException("broker unavailable");
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "lyapunov.events");

        RuntimeException failure = assertThrows(
            RuntimeException.class,
            () -> publisher.publish(event())
        );

        assertEquals("broker unavailable", failure.getMessage());
    }

    @Test
    void rejectsNullEvent() {
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(mockProducer(), "lyapunov.events");

        assertThrows(IllegalArgumentException.class, () -> publisher.publish(null));
    }

    @Test
    void rejectsMissingProducerOrBlankTopic() {
        assertThrows(
            IllegalArgumentException.class,
            () -> new KafkaEventPublisher((Producer<String, String>) null, "lyapunov.events")
        );

        MockProducer<String, String> producer = mockProducer();
        assertThrows(
            IllegalArgumentException.class,
            () -> new KafkaEventPublisher(producer, "  ")
        );
    }

    @Test
    void rejectsProducerConfigurationWithoutAcksAllOrIdempotence() {
        Properties nonDurable = new Properties();
        nonDurable.put("acks", "1");
        assertThrows(
            IllegalArgumentException.class,
            () -> new KafkaEventPublisher(nonDurable, "lyapunov.events")
        );

        Properties nonIdempotent = new Properties();
        nonIdempotent.put("enable.idempotence", "false");
        assertThrows(
            IllegalArgumentException.class,
            () -> new KafkaEventPublisher(nonIdempotent, "lyapunov.events")
        );

        assertThrows(
            IllegalArgumentException.class,
            () -> new KafkaEventPublisher((Properties) null, "lyapunov.events")
        );
    }

    private static MockProducer<String, String> mockProducer() {
        return new MockProducer<>(
            true,
            new StringSerializer(),
            new StringSerializer()
        );
    }

    private static String header(
        ProducerRecord<String, String> record,
        String name
    ) {
        Header header = record.headers().lastHeader(name);
        assertNotNull(header, "Missing header: " + name);
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private static OutboxEvent event() {
        Instant now = Instant.now();
        return new OutboxEvent(
            UUID.randomUUID(),
            "Order",
            "order-42",
            7,
            "ORDER_CREATED",
            "{\"orderId\":\"order-42\"}",
            EventStatus.CLAIMED,
            0,
            "test-worker",
            UUID.randomUUID(),
            now.plusSeconds(30),
            now,
            now
        );
    }
}
