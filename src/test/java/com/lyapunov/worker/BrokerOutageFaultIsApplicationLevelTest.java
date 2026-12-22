package com.lyapunov.worker;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosException;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.model.OutboxEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Proves that {@code BROKER_OUTAGE} is an application-level fault hook in
 * {@link KafkaEventPublisher}, not a stopped broker or a broken network.
 */
class BrokerOutageFaultIsApplicationLevelTest {

    private static final KafkaContainer KAFKA = new KafkaContainer(
        DockerImageName.parse("apache/kafka:3.7.0")
    );

    @BeforeAll
    static void startKafka() {
        KAFKA.start();
    }

    @AfterAll
    static void stopKafka() {
        KAFKA.stop();
    }

    @Test
    void brokerRemainsReachableWhilePublisherFaultIsArmed() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        String topic = "broker-outage-health-" + UUID.randomUUID();
        ChaosController chaos = new ChaosController(java.time.Clock.systemUTC());
        chaos.arm(ChaosFault.BROKER_OUTAGE, Duration.ofSeconds(60));

        OutboxEvent event = new OutboxEvent(
            UUID.randomUUID(),
            "Order",
            "order-fault",
            1L,
            "ORDER_CREATED",
            "{\"orderId\":\"order-fault\"}",
            OutboxEvent.EventStatus.CLAIMED,
            0,
            "test-worker",
            UUID.randomUUID(),
            Instant.now().plusSeconds(30),
            Instant.now(),
            Instant.now()
        );

        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(producerProperties(bootstrap));
             KafkaEventPublisher publisher =
                 new KafkaEventPublisher(producer, topic, chaos)) {

            ChaosException failure = assertThrows(
                ChaosException.class,
                () -> publisher.publish(event)
            );
            assertEquals(ChaosFault.BROKER_OUTAGE, failure.fault());
            assertEquals(
                1L,
                chaos.snapshot().injectionsByFault().get(ChaosFault.BROKER_OUTAGE)
            );
        }

        // An independent producer bypasses the application fault hook and still
        // reaches the same broker, proving the outage is injected in-process.
        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(producerProperties(bootstrap))) {
            producer.send(
                new ProducerRecord<>(topic, "probe-key", "broker-alive")
            ).get(30, TimeUnit.SECONDS);
        }

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "broker-health-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (KafkaConsumer<String, String> consumer =
                 new KafkaConsumer<>(consumerProperties)) {
            consumer.subscribe(List.of(topic));
            String value = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (value == null && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> record : records) {
                    if ("broker-alive".equals(record.value())) {
                        value = record.value();
                        break;
                    }
                }
            }
            assertEquals("broker-alive", value, "Kafka broker must remain reachable");
        }

        assertTrue(chaos.active() == ChaosFault.BROKER_OUTAGE);
        chaos.clear();
    }

    private static Properties producerProperties(String bootstrap) {
        Properties properties = new Properties();
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "all");
        return properties;
    }
}
