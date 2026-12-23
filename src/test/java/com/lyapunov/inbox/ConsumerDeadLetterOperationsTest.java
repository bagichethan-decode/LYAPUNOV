package com.lyapunov.inbox;

import com.lyapunov.model.ConsumerDeadLetter;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import com.lyapunov.schema.SchemaBootstrap;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ConsumerDeadLetterOperationsTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");

    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    private static DataSource dataSource;
    private static JdbcInboxProcessor processor;
    private static ConsumerDeadLetterRepository repository;
    private static KafkaProducer<String, String> producer;
    private static String bootstrapServers;
    private String topic;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        POSTGRES.start();
        KAFKA.start();

        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setURL(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        dataSource = source;

        SchemaBootstrap.apply(dataSource);
        processor = new JdbcInboxProcessor(dataSource);
        repository = new ConsumerDeadLetterRepository(dataSource);

        Properties producerProperties = new Properties();
        bootstrapServers = KAFKA.getBootstrapServers();
        producerProperties.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            bootstrapServers
        );
        producerProperties.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        producerProperties.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producer = new KafkaProducer<>(producerProperties);
    }

    @AfterAll
    static void stopInfrastructure() {
        if (producer != null) producer.close();
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                "TRUNCATE TABLE consumer_dead_letters, consumer_inbox, consumer_processed_events"
            );
        }

        topic = "lyapunov-consumer-dlq-" + UUID.randomUUID();
        Properties adminProperties = new Properties();
        adminProperties.put("bootstrap.servers", bootstrapServers);
        try (AdminClient admin = AdminClient.create(adminProperties)) {
            admin.createTopics(
                java.util.List.of(new NewTopic(topic, 1, (short) 1))
            ).all().get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void recordFailedAttemptCapturesHeadersAndStatus() throws Exception {
        String consumerName = "headers-" + UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        ConsumerRecord<String, String> record = validRecord(eventId, 0L);

        assertEquals(1, processor.recordFailedAttempt(
            consumerName, record, new SQLException("first failure")
        ));
        assertEquals(2, processor.recordFailedAttempt(
            consumerName, record, new SQLException("permanent failure")
        ));

        ConsumerDeadLetter row = repository.list(null, 10, 0).get(0);
        assertEquals(ConsumerDeadLetter.Status.OPEN, row.status());
        assertEquals(2, row.attempts());
        assertEquals(SQLException.class.getName(), row.errorType());
        assertEquals("permanent failure", row.errorMessage());
        assertEquals(eventId.toString(), row.recordHeaders().get("lyapunov-event-id"));
        assertEquals("ORDER_CREATED", row.recordHeaders().get("lyapunov-event-type"));
        assertEquals("ORDER", row.recordHeaders().get("lyapunov-aggregate-type"));
        assertEquals("order-1", row.recordHeaders().get("lyapunov-aggregate-id"));
        assertEquals("7", row.recordHeaders().get("lyapunov-sequence"));
        assertEquals(1, repository.list(ConsumerDeadLetter.Status.OPEN, 10, 0).size());
        assertEquals(0, repository.list(ConsumerDeadLetter.Status.REPLAYED, 10, 0).size());
    }

    @Test
    void replayRepublishesRecordAndConsumerProcessesIt() throws Exception {
        String consumerName = "replay-" + UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        ConsumerRecord<String, String> record = validRecord(eventId, 0L);

        processor.recordFailedAttempt(consumerName, record, new SQLException("poison"));
        processor.recordFailedAttempt(consumerName, record, new SQLException("poison"));

        long deadLetterId = repository.list(null, 10, 0).get(0).id();
        var service = new ConsumerDeadLetterService(repository, producer);
        var outcome = service.replay(deadLetterId, "operator-1", "Fixed downstream bug");

        assertTrue(outcome.resolved());
        assertTrue(outcome.publishedOffset() >= 0);
        assertEquals(topic, outcome.deadLetter().topic());
        assertEquals(0, outcome.deadLetter().partitionId());

        ConsumerDeadLetter updated = repository.findById(deadLetterId).orElseThrow();
        assertEquals(ConsumerDeadLetter.Status.REPLAYED, updated.status());
        assertEquals("operator-1", updated.resolutionOperator());
        assertEquals("Fixed downstream bug", updated.resolutionReason());
        assertNotNull(updated.resolvedAt());
        assertTrue(repository.findOpenById(deadLetterId).isEmpty());

        Properties consumerProperties = new Properties();
        consumerProperties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            bootstrapServers
        );
        consumerProperties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "replay-group-" + UUID.randomUUID()
        );
        consumerProperties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            consumerProperties,
            topic,
            consumerName,
            processor,
            new JdbcKafkaInboxWork(consumerName)
        )) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            int processed = 0;
            while (processed < 1 && System.nanoTime() < deadline) {
                processed += consumer.processAvailable(Duration.ofMillis(250));
            }
            assertEquals(1, processed, "Replayed record must be consumed");
        }

        assertEquals(1, processedEventCount(consumerName, eventId));
        assertEquals(1, repository.list(null, 10, 0).size());
        assertEquals(
            ConsumerDeadLetter.Status.REPLAYED,
            repository.findById(deadLetterId).orElseThrow().status()
        );

        assertThrows(
            IllegalStateException.class,
            () -> service.replay(deadLetterId, "operator-2", "Duplicate attempt")
        );
    }

    @Test
    void skipMarksResolvedWithoutPublishing() throws Exception {
        String consumerName = "skip-" + UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        processor.recordFailedAttempt(
            consumerName,
            validRecord(eventId, 0L),
            new SQLException("business failure")
        );

        long deadLetterId = repository.list(null, 10, 0).get(0).id();
        var service = new ConsumerDeadLetterService(repository, producer);
        ConsumerDeadLetter skipped = service.skip(
            deadLetterId,
            "operator-2",
            "Approved by incident review"
        );

        assertEquals(ConsumerDeadLetter.Status.SKIPPED, skipped.status());
        assertEquals("operator-2", skipped.resolutionOperator());
        assertEquals("Approved by incident review", skipped.resolutionReason());
        assertNotNull(skipped.resolvedAt());

        Properties consumerProperties = new Properties();
        consumerProperties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            bootstrapServers
        );
        consumerProperties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "skip-group-" + UUID.randomUUID()
        );
        consumerProperties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            consumerProperties,
            topic,
            consumerName,
            processor,
            new JdbcKafkaInboxWork(consumerName)
        )) {
            assertEquals(
                0,
                consumer.processAvailable(Duration.ofMillis(500)),
                "Skip must not republish to Kafka"
            );
        }

        assertEquals(0, processedEventCount(consumerName, eventId));
        assertThrows(
            IllegalStateException.class,
            () -> service.replay(deadLetterId, "operator-3", "Too late")
        );
    }

    @Test
    void replayRejectsPermanentlyInvalidHeadersButSkipAllowsIt() throws Exception {
        String consumerName = "invalid-" + UUID.randomUUID();
        ConsumerRecord<String, String> invalid =
            new ConsumerRecord<>(topic, 0, 0L, "key", "{}");

        processor.recordDeadLetter(
            consumerName,
            invalid,
            new IllegalArgumentException("Missing required Kafka header: lyapunov-event-id")
        );

        long deadLetterId = repository.list(null, 10, 0).get(0).id();
        var service = new ConsumerDeadLetterService(repository, producer);

        IllegalArgumentException rejection = assertThrows(
            IllegalArgumentException.class,
            () -> service.replay(deadLetterId, "operator-1", "Try anyway")
        );
        assertTrue(rejection.getMessage().contains("use skip"));

        ConsumerDeadLetter skipped = service.skip(
            deadLetterId,
            "operator-1",
            "Malformed record discarded"
        );
        assertEquals(ConsumerDeadLetter.Status.SKIPPED, skipped.status());
    }

    @Test
    void resolutionIsAtomicAndPreventsDoubleOperatorAction() throws Exception {
        ConsumerRecord<String, String> record = validRecord(UUID.randomUUID(), 0L);
        processor.recordFailedAttempt("race-" + UUID.randomUUID(), record, new SQLException("boom"));

        long deadLetterId = repository.list(null, 10, 0).get(0).id();

        assertTrue(repository.resolve(
            deadLetterId,
            ConsumerDeadLetter.Status.SKIPPED,
            "operator-1",
            "First decision"
        ));
        assertFalse(repository.resolve(
            deadLetterId,
            ConsumerDeadLetter.Status.REPLAYED,
            "operator-2",
            "Conflicting decision"
        ));

        ConsumerDeadLetter row = repository.findById(deadLetterId).orElseThrow();
        assertEquals(ConsumerDeadLetter.Status.SKIPPED, row.status());
        assertEquals("operator-1", row.resolutionOperator());
        assertEquals("First decision", row.resolutionReason());

        assertThrows(
            IllegalArgumentException.class,
            () -> repository.resolve(deadLetterId, ConsumerDeadLetter.Status.SKIPPED, "", "blank")
        );
    }

    private ConsumerRecord<String, String> validRecord(UUID eventId, long offset) {
        ConsumerRecord<String, String> record =
            new ConsumerRecord<>(topic, 0, offset, "ORDER:order-1", "{\"orderId\":\"order-1\"}");
        Map.of(
            "lyapunov-event-id", eventId.toString(),
            "lyapunov-event-type", "ORDER_CREATED",
            "lyapunov-aggregate-type", "ORDER",
            "lyapunov-aggregate-id", "order-1",
            "lyapunov-sequence", "7"
        ).forEach((name, value) -> record.headers().add(
            new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8))
        ));
        return record;
    }

    private static int processedEventCount(String consumerName, UUID eventId)
        throws SQLException {

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 SELECT COUNT(*)
                 FROM consumer_processed_events
                 WHERE consumer_name = ? AND event_id = ?
                 """)) {
            statement.setString(1, consumerName);
            statement.setObject(2, eventId);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }
}
