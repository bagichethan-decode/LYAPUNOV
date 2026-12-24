package com.lyapunov.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.repository.WorkerHeartbeat;
import com.lyapunov.repository.WorkerHeartbeatRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class RelayWorkerIntegrationTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");

    private static final KafkaContainer KAFKA =
        new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0")
        );

    private static HikariDataSource dataSource;
    private static OutboxRepository repository;

    private String topic;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        POSTGRES.start();
        KAFKA.start();

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);

        SchemaBootstrap.apply(dataSource);
        repository = new OutboxRepository(dataSource);
    }

    @AfterAll
    static void stopInfrastructure() {
        if (dataSource != null) {
            dataSource.close();
        }
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void resetState() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                "TRUNCATE api_idempotency_keys, event_history, outbox_events, worker_heartbeats"
            );
        }
        topic = createTopic();
    }

    @Test
    void publishesEnqueuedEventToKafkaAndRecordsPublishedStateAndHeartbeat()
        throws Exception {

        OutboxEvent enqueued = repository.enqueue(
            "Order",
            "order-42",
            "ORDER_CREATED",
            "{\"orderId\":\"order-42\"}"
        );
        assertEquals("PENDING", statusOf(enqueued.id()));

        WorkerHeartbeatRepository heartbeats =
            new WorkerHeartbeatRepository(dataSource);

        KafkaEventPublisher publisher =
            new KafkaEventPublisher(kafkaProducerProperties(), topic);

        OutboxRelayWorker worker = new OutboxRelayWorker(
            new JdbcOutboxStore(repository),
            publisher,
            "it-relay",
            10,
            3,
            Duration.ofSeconds(30),
            Duration.ofMillis(50),
            Duration.ofMillis(10),
            Duration.ofSeconds(1),
            heartbeats,
            "it-instance",
            Duration.ofMillis(100)
        );

        Thread runner = new Thread(worker, "it-relay-worker");

        try {
            runner.start();

            awaitStatus(enqueued.id(), "PUBLISHED", Duration.ofSeconds(30));

            ConsumerRecord<String, String> record =
                awaitKafkaRecord(enqueued.id());

            assertEquals("Order:order-42", record.key());
            assertEquals(enqueued.payload(), record.value());
            assertEquals(
                enqueued.id().toString(),
                header(record, "lyapunov-event-id")
            );
            assertEquals("ORDER_CREATED", header(record, "lyapunov-event-type"));
            assertEquals("Order", header(record, "lyapunov-aggregate-type"));
            assertEquals("order-42", header(record, "lyapunov-aggregate-id"));
            assertEquals("1", header(record, "lyapunov-sequence"));

            WorkerHeartbeat heartbeat = awaitHeartbeat(
                heartbeats,
                1,
                Duration.ofSeconds(30)
            );
            assertEquals("RUNNING", heartbeat.status());
            assertEquals("it-instance", heartbeat.instanceId());
            assertEquals(1, heartbeat.publishedCount());
            assertEquals(0, heartbeat.failedCount());
            assertEquals(0, heartbeat.staleClaimCount());
            assertNotNull(heartbeat.lastSuccessfulPublishAt());
            assertFalse(heartbeat.stale());
        } finally {
            worker.stop();
            runner.join(TimeUnit.SECONDS.toMillis(10));
            worker.close();
        }

        assertFalse(runner.isAlive(), "worker thread must stop promptly");
        assertEquals(1, worker.publishedCount());
        assertEquals(0, worker.failedCount());
        assertEquals(0, worker.staleClaimCount());

        Map<String, Object> row = eventRow(enqueued.id());
        assertEquals("PUBLISHED", row.get("status"));
        assertEquals(0, intValue(row, "retry_count"));
        assertNull(row.get("claimed_by"));
        assertNull(row.get("claim_token"));
        assertNull(row.get("lease_expires_at"));
        assertNull(row.get("next_attempt_at"));

        List<String> actions = actions(enqueued.id());
        assertEquals(3, actions.size(), "actions=" + actions);
        assertTrue(
            actions.containsAll(List.of(
                "EVENT_ENQUEUED",
                "EVENT_CLAIMED",
                "EVENT_PUBLISHED"
            )),
            "actions=" + actions
        );

        WorkerHeartbeat stopped = singleHeartbeat(heartbeats);
        assertEquals("STOPPED", stopped.status());
        assertEquals(1, stopped.publishedCount());
        assertEquals(0, stopped.failedCount());
    }

    @Test
    void recoversExpiredClaimAfterPreviousRelayWorkerCrash() throws Exception {
        OutboxEvent enqueued = repository.enqueue(
            "Order",
            "order-crash-recovery",
            "ORDER_CREATED",
            "{\"orderId\":\"order-crash-recovery\"}"
        );

        // Simulate Worker A crashing after claiming but before publishing.
        var abandonedClaims = repository.claimPendingEvents(
            "worker-A", 1, Duration.ofMillis(100)
        );

        assertEquals(1, abandonedClaims.size());
        assertEquals(enqueued.id(), abandonedClaims.get(0).id());

        Map<String, Object> claimedRow = eventRow(enqueued.id());
        assertEquals("CLAIMED", claimedRow.get("status"));
        assertEquals("worker-A", claimedRow.get("claimed_by"));

        // Allow Worker A's lease to expire.
        Thread.sleep(300);

        KafkaEventPublisher publisher =
            new KafkaEventPublisher(kafkaProducerProperties(), topic);

        OutboxRelayWorker workerB = new OutboxRelayWorker(
            new JdbcOutboxStore(repository),
            publisher,
            "worker-B",
            10,
            3,
            Duration.ofSeconds(5),
            Duration.ofMillis(50),
            Duration.ofMillis(10),
            Duration.ofSeconds(1)
        );

        try {
            assertEquals(1, workerB.runOneCycle());

            ConsumerRecord<String, String> record =
                awaitKafkaRecord(enqueued.id());

            assertEquals("Order:order-crash-recovery", record.key());
            assertEquals(enqueued.payload(), record.value());

            Map<String, Object> recoveredRow = eventRow(enqueued.id());
            assertEquals("PUBLISHED", recoveredRow.get("status"));
            assertEquals(0, intValue(recoveredRow, "retry_count"));
            assertNull(recoveredRow.get("claimed_by"));
            assertNull(recoveredRow.get("claim_token"));
            assertNull(recoveredRow.get("lease_expires_at"));
        } finally {
            workerB.close();
        }
    }
    @Test
    void publishFailureRetriesThenMovesEventToDead() throws Exception {
        OutboxEvent enqueued = repository.enqueue(
            "Order",
            "order-fail",
            "ORDER_CREATED",
            "{\"orderId\":\"order-fail\"}"
        );

        EventPublisher failingPublisher = new EventPublisher() {
            @Override
            public void publish(OutboxEvent event) throws Exception {
                throw new Exception("broker unavailable");
            }

            @Override
            public void close() {
                // Nothing to release.
            }
        };

        OutboxRelayWorker worker = new OutboxRelayWorker(
            new JdbcOutboxStore(repository),
            failingPublisher,
            "it-relay-fail",
            10,
            2,
            Duration.ofSeconds(30),
            Duration.ofMillis(10),
            Duration.ZERO,
            Duration.ZERO
        );

        try {
            assertEquals(1, worker.runOneCycle());
            assertEquals(1, worker.failedCount());

            Map<String, Object> afterFirstFailure = eventRow(enqueued.id());
            assertEquals("PENDING", afterFirstFailure.get("status"));
            assertEquals(1, intValue(afterFirstFailure, "retry_count"));
            assertNull(afterFirstFailure.get("claimed_by"));
            assertNull(afterFirstFailure.get("claim_token"));
            assertNull(afterFirstFailure.get("lease_expires_at"));
            assertNotNull(
                afterFirstFailure.get("next_attempt_at"),
                "retry must be scheduled"
            );
            assertEquals(1, countActions(enqueued.id(), "EVENT_FAILED"));
            assertEquals(
                1,
                countActions(enqueued.id(), "FAILURE_FINGERPRINTED")
            );

            JsonNode fingerprint = fingerprintDetails(enqueued.id());
            assertEquals("Exception", fingerprint.get("exceptionType").asText());
            assertEquals(
                "broker unavailable",
                fingerprint.get("normalizedMessage").asText()
            );

            assertEquals(1, worker.runOneCycle());
            assertEquals(2, worker.failedCount());

            Map<String, Object> afterSecondFailure = eventRow(enqueued.id());
            assertEquals("DEAD", afterSecondFailure.get("status"));
            assertEquals(2, intValue(afterSecondFailure, "retry_count"));
            assertNull(afterSecondFailure.get("claimed_by"));
            assertNull(afterSecondFailure.get("claim_token"));
            assertNull(afterSecondFailure.get("lease_expires_at"));
            assertNull(afterSecondFailure.get("next_attempt_at"));
            assertEquals(2, countActions(enqueued.id(), "EVENT_FAILED"));
            assertEquals(
                2,
                countActions(enqueued.id(), "FAILURE_FINGERPRINTED")
            );

            assertEquals(0, worker.runOneCycle());
            assertEquals(2, worker.failedCount());

            List<OutboxEvent> deadEvents = repository.listDeadEvents(10, 0);
            assertEquals(1, deadEvents.size());
            assertEquals(enqueued.id(), deadEvents.get(0).id());
            assertEquals(2, deadEvents.get(0).retryCount());
        } finally {
            worker.close();
        }
    }

    private static String createTopic() throws Exception {
        String name = "lyapunov-relay-" + UUID.randomUUID();

        Properties properties = new Properties();
        properties.put(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );

        try (AdminClient admin = AdminClient.create(properties)) {
            admin.createTopics(
                List.of(new NewTopic(name, 1, (short) 1))
            ).all().get(20, TimeUnit.SECONDS);
        }

        return name;
    }

    private static Properties kafkaProducerProperties() {
        Properties properties = new Properties();
        properties.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );
        properties.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        properties.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        return properties;
    }

    private ConsumerRecord<String, String> awaitKafkaRecord(UUID eventId)
        throws Exception {

        Properties properties = new Properties();
        properties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );
        properties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "it-consumer-" + UUID.randomUUID()
        );
        properties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );
        properties.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );
        properties.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );

        TopicPartition partition = new TopicPartition(topic, 0);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);

        try (KafkaConsumer<String, String> consumer =
                 new KafkaConsumer<>(properties)) {

            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));

            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record :
                    consumer.poll(Duration.ofMillis(500))) {

                    Header idHeader = record.headers()
                        .lastHeader("lyapunov-event-id");

                    if (idHeader != null
                        && eventId.toString().equals(
                            new String(
                                idHeader.value(),
                                StandardCharsets.UTF_8
                            )
                        )) {
                        return record;
                    }
                }
            }
        }

        return fail("Kafka record for event " + eventId + " was not observed");
    }

    private static String header(
        ConsumerRecord<String, String> record,
        String name
    ) {
        Header header = record.headers().lastHeader(name);
        assertNotNull(header, "Missing header: " + name);
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private void awaitStatus(UUID eventId, String expected, Duration timeout)
        throws Exception {

        long deadline = System.nanoTime() + timeout.toNanos();
        String lastStatus = null;

        while (System.nanoTime() < deadline) {
            lastStatus = statusOf(eventId);
            if (expected.equals(lastStatus)) {
                return;
            }
            Thread.sleep(50);
        }

        fail(
            "Event " + eventId + " did not reach " + expected
                + " (last status: " + lastStatus + ")"
        );
    }

    private static WorkerHeartbeat awaitHeartbeat(
        WorkerHeartbeatRepository heartbeats,
        long expectedPublished,
        Duration timeout
    ) throws Exception {

        long deadline = System.nanoTime() + timeout.toNanos();
        WorkerHeartbeat last = null;

        while (System.nanoTime() < deadline) {
            List<WorkerHeartbeat> workers =
                heartbeats.findAll(Duration.ofSeconds(30));

            if (workers.size() == 1) {
                last = workers.get(0);
                if (last.publishedCount() >= expectedPublished
                    && last.lastSuccessfulPublishAt() != null) {
                    return last;
                }
            }

            Thread.sleep(50);
        }

        return fail(
            "Worker heartbeat did not report " + expectedPublished
                + " published event(s): " + last
        );
    }

    private static WorkerHeartbeat singleHeartbeat(
        WorkerHeartbeatRepository heartbeats
    ) throws Exception {

        List<WorkerHeartbeat> workers =
            heartbeats.findAll(Duration.ofSeconds(30));
        assertEquals(1, workers.size(), "workers=" + workers);
        return workers.get(0);
    }

    private static String statusOf(UUID eventId) throws Exception {
        String sql = "SELECT status FROM outbox_events WHERE id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                return result.getString(1);
            }
        }
    }

    private static Map<String, Object> eventRow(UUID eventId)
        throws Exception {

        String sql = """
            SELECT status, retry_count, claimed_by, claim_token,
                   lease_expires_at, next_attempt_at
              FROM outbox_events
             WHERE id = ?
            """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setObject(1, eventId);

            try (ResultSet result = statement.executeQuery()) {
                assertTrue(result.next(), "event row must exist");

                Map<String, Object> row = new HashMap<>();
                row.put("status", result.getString("status"));
                row.put("retry_count", result.getInt("retry_count"));
                row.put("claimed_by", result.getString("claimed_by"));
                row.put("claim_token", result.getObject("claim_token"));
                row.put("lease_expires_at", result.getTimestamp("lease_expires_at"));
                row.put("next_attempt_at", result.getTimestamp("next_attempt_at"));
                return row;
            }
        }
    }

    private static List<String> actions(UUID eventId) throws Exception {
        String sql = """
            SELECT action
              FROM event_history
             WHERE event_id = ?
             ORDER BY occurred_at
            """;

        List<String> actions = new java.util.ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setObject(1, eventId);

            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    actions.add(result.getString(1));
                }
            }
        }
        return actions;
    }

    private static int countActions(UUID eventId, String action)
        throws Exception {

        String sql = """
            SELECT COUNT(*)
              FROM event_history
             WHERE event_id = ? AND action = ?
            """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setObject(1, eventId);
            statement.setString(2, action);

            try (ResultSet result = statement.executeQuery()) {
                assertTrue(result.next());
                return result.getInt(1);
            }
        }
    }

    private static JsonNode fingerprintDetails(UUID eventId)
        throws Exception {

        String sql = """
            SELECT details::text
              FROM event_history
             WHERE event_id = ? AND action = 'FAILURE_FINGERPRINTED'
            """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setObject(1, eventId);

            try (ResultSet result = statement.executeQuery()) {
                assertTrue(result.next(), "failure fingerprint must exist");
                return new ObjectMapper().readTree(result.getString(1));
            }
        }
    }

    private static int intValue(Map<String, Object> row, String key) {
        return ((Number) row.get(key)).intValue();
    }
}
