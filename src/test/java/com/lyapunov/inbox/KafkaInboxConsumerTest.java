package com.lyapunov.inbox;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.lang.reflect.InvocationTargetException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.StringSerializer;
import org.postgresql.ds.PGSimpleDataSource;
import com.lyapunov.schema.SchemaBootstrap;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class KafkaInboxConsumerTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");

    private static final KafkaContainer KAFKA =
        new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0")
        );

    private static DataSource dataSource;
    private static JdbcInboxProcessor processor;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        POSTGRES.start();
        KAFKA.start();

        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setURL(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());

        dataSource = source;
        processor = new JdbcInboxProcessor(dataSource);

        SchemaBootstrap.apply(dataSource);

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {

            try (ResultSet result = statement.executeQuery(
                "SELECT to_regclass('public.consumer_dead_letters')"
            )) {
                assertTrue(result.next());
                assertEquals(
                    "consumer_dead_letters",
                    result.getString(1),
                    "Flyway migrations must create consumer_dead_letters"
                );
            }

            statement.execute("""
                CREATE TABLE IF NOT EXISTS inbox_test_effects (
                    id BIGSERIAL PRIMARY KEY,
                    event_id UUID NOT NULL,
                    consumer_name VARCHAR(200) NOT NULL
                )
                """);
        }
    }

    @AfterAll
    static void stopInfrastructure() {
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void cleanDatabase() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                "TRUNCATE TABLE inbox_test_effects, consumer_inbox, consumer_dead_letters, consumer_processed_events"
            );
        }
    }

    @Test
    void wakeupInterruptsPollAndDoesNotEnterProcessing() throws Exception {
        String topic = "lyapunov-wakeup-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock,
            topic,
            "wakeup-" + UUID.randomUUID(),
            processor,
            (connection, record) -> fail("Wakeup must interrupt polling")
        )) {
            mock.rebalance(List.of(partition));
            consumer.wakeup();

            assertThrows(
                WakeupException.class,
                () -> consumer.processAvailable(Duration.ofMillis(100))
            );
        }
    }

    @Test
    void processesKafkaEventAndCommitsInboxRecord() throws Exception {
        String topic = createTopic();
        UUID eventId = UUID.randomUUID();

        sendEvent(topic, eventId);

        try (KafkaInboxConsumer consumer = newConsumer(
            topic,
            "orders",
            "group-" + UUID.randomUUID(),
            (connection, record) ->
                insertEffect(connection, "orders", eventId)
        )) {
            assertEquals(1, awaitProcessed(consumer, 1));

            assertEquals(1, effectCount(eventId));
            assertEquals(1, inboxCount("orders", eventId));
            assertTrue(isProcessed("orders", eventId));
        }
    }

    @Test
    void duplicateKafkaDeliveryExecutesBusinessWorkOnlyOnce()
        throws Exception {

        String topic = createTopic();
        UUID eventId = UUID.randomUUID();

        sendEvent(topic, eventId);
        sendEvent(topic, eventId);

        try (KafkaInboxConsumer consumer = newConsumer(
            topic,
            "orders",
            "group-" + UUID.randomUUID(),
            (connection, record) ->
                insertEffect(connection, "orders", eventId)
        )) {
            assertEquals(2, awaitProcessed(consumer, 2));

            assertEquals(1, effectCount(eventId));
            assertEquals(1, inboxCount("orders", eventId));
            assertTrue(isProcessed("orders", eventId));
        }
    }

    @Test
    void failedBusinessWorkRollsBackAndSameConsumerCanRetryRecord()
        throws Exception {

        String topic = createTopic();
        UUID eventId = UUID.randomUUID();
        String groupId = "retry-" + UUID.randomUUID();
        int[] attempts = {0};

        sendEvent(topic, eventId);

        try (KafkaInboxConsumer consumer = newConsumer(
            topic,
            "orders",
            groupId,
            (connection, record) -> {
                attempts[0]++;
                insertEffect(connection, "orders", eventId);

                if (attempts[0] == 1) {
                    throw new SQLException("Simulated business failure");
                }
            }
        )) {
            awaitFailure(consumer);

            assertEquals(1, attempts[0]);
            assertEquals(0, effectCount(eventId));
            assertEquals(0, inboxCount("orders", eventId));

            assertEquals(1, awaitProcessed(consumer, 1));

            assertEquals(2, attempts[0]);
            assertEquals(1, effectCount(eventId));
            assertEquals(1, inboxCount("orders", eventId));
            assertTrue(isProcessed("orders", eventId));
        }
    }

    @Test
    void independentConsumerGroupsCanProcessSameKafkaEvent()
        throws Exception {

        String topic = createTopic();
        UUID eventId = UUID.randomUUID();

        sendEvent(topic, eventId);

        try (KafkaInboxConsumer ordersConsumer = newConsumer(
                 topic,
                 "orders",
                 "orders-" + UUID.randomUUID(),
                 (connection, record) ->
                     insertEffect(connection, "orders", eventId)
             );
             KafkaInboxConsumer analyticsConsumer = newConsumer(
                 topic,
                 "analytics",
                 "analytics-" + UUID.randomUUID(),
                 (connection, record) ->
                     insertEffect(connection, "analytics", eventId)
             )) {

            assertEquals(1, awaitProcessed(ordersConsumer, 1));
            assertEquals(1, awaitProcessed(analyticsConsumer, 1));

            assertEquals(2, effectCount(eventId));
            assertEquals(1, inboxCount("orders", eventId));
            assertEquals(1, inboxCount("analytics", eventId));

            assertTrue(isProcessed("orders", eventId));
            assertTrue(isProcessed("analytics", eventId));
        }
    }

    @Test
    void missingEventIdHeaderIsDurablyDeadLettered() throws Exception {
        String topic = "lyapunov-dlq-missing-id-" + UUID.randomUUID();
        String consumerName = "dlq-missing-id-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            (connection, record) -> fail("Invalid record must not reach business work")
        )) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> record =
                new ConsumerRecord<>(topic, 0, 0L, "bad-key", "{}");
            record.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );
            mock.addRecord(record);

            assertEquals(1, consumer.processAvailable(Duration.ZERO));
            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(0, inboxCountForConsumer(consumerName));
            assertEquals(1L, mock.committed(partition).offset());
        }
    }

    @Test
    void invalidEventIdHeaderIsDurablyDeadLettered() throws Exception {
        String topic = "lyapunov-dlq-invalid-id-" + UUID.randomUUID();
        String consumerName = "dlq-invalid-id-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            (connection, record) -> fail("Invalid record must not reach business work")
        )) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> record =
                new ConsumerRecord<>(topic, 0, 0L, "bad-key", "{}");
            record.headers().add(
                "lyapunov-event-id",
                "not-a-uuid".getBytes(StandardCharsets.UTF_8)
            );
            record.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );
            mock.addRecord(record);

            assertEquals(1, consumer.processAvailable(Duration.ZERO));
            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(1L, mock.committed(partition).offset());
        }
    }

    @Test
    void blankEventTypeHeaderIsDurablyDeadLettered() throws Exception {
        String topic = "lyapunov-dlq-blank-type-" + UUID.randomUUID();
        String consumerName = "dlq-blank-type-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            (connection, record) -> fail("Invalid record must not reach business work")
        )) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> record =
                new ConsumerRecord<>(topic, 0, 0L, "bad-key", "{}");
            record.headers().add(
                "lyapunov-event-id",
                UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)
            );
            record.headers().add(
                "lyapunov-event-type",
                "   ".getBytes(StandardCharsets.UTF_8)
            );
            mock.addRecord(record);

            assertEquals(1, consumer.processAvailable(Duration.ZERO));
            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(1L, mock.committed(partition).offset());
        }
    }

    @Test
    void validEventAfterMalformedEventIsStillProcessed() throws Exception {
        String topic = "lyapunov-dlq-then-valid-" + UUID.randomUUID();
        String consumerName = "dlq-then-valid-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID validEventId = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            (connection, record) -> insertEffect(
                connection, consumerName, validEventId
            )
        )) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> malformed =
                new ConsumerRecord<>(topic, 0, 0L, "bad-key", "{}");
            malformed.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            ConsumerRecord<String, String> valid =
                new ConsumerRecord<>(topic, 0, 1L, "valid-key", "{}");
            valid.headers().add(
                "lyapunov-event-id",
                validEventId.toString().getBytes(StandardCharsets.UTF_8)
            );
            valid.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            mock.addRecord(malformed);
            mock.addRecord(valid);

            assertEquals(2, consumer.processAvailable(Duration.ZERO));
            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(1, inboxCount(consumerName, validEventId));
            assertEquals(1, effectCount(validEventId));
            assertEquals(2L, mock.committed(partition).offset());
        }
    }
    @Test
    void deadLetterPersistenceFailureDoesNotCommitOffset() throws Exception {
        String topic = "lyapunov-dlq-db-failure-" + UUID.randomUUID();
        String consumerName = "dlq-db-failure-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);

        DataSource failingDataSource = (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[]{DataSource.class},
            (proxy, method, args) -> {
                if ("getConnection".equals(method.getName())) {
                    throw new SQLException("Simulated database outage");
                }
                throw new UnsupportedOperationException(method.getName());
            }
        );

        JdbcInboxProcessor failingProcessor =
            new JdbcInboxProcessor(failingDataSource);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock,
            topic,
            consumerName,
            failingProcessor,
            (connection, record) ->
                fail("Malformed record must not reach business work")
        )) {
            mock.rebalance(List.of(partition));

            ConsumerRecord<String, String> malformed =
                new ConsumerRecord<>(topic, 0, 0L, "bad-key", "{}");
            malformed.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );
            mock.addRecord(malformed);

            SQLException failure = assertThrows(
                SQLException.class,
                () -> consumer.processAvailable(Duration.ZERO)
            );

            assertEquals("Simulated database outage", failure.getMessage());
            assertEquals(1, failure.getSuppressed().length,
                "Validation failure should be retained as suppressed context");

            assertEquals(
                0L,
                mock.position(partition),
                "Failed dead-letter persistence must rewind the record"
            );

            assertNull(
                mock.committed(partition),
                "Kafka offset must not be committed before DLQ persistence"
            );
        }
    }

    @Test
    void duplicateDeadLetterPersistenceIsIdempotent() throws Exception {
        String topic = "lyapunov-dlq-idempotent-" + UUID.randomUUID();
        String consumerName = "dlq-idempotent-" + UUID.randomUUID();

        ConsumerRecord<String, String> malformed =
            new ConsumerRecord<>(topic, 0, 42L, "bad-key", "{}");

        IllegalArgumentException failure =
            new IllegalArgumentException("Missing required Kafka header");

        processor.recordDeadLetter(consumerName, malformed, failure);
        processor.recordDeadLetter(consumerName, malformed, failure);

        assertEquals(
            1,
            deadLetterCount(consumerName, topic, 0, 42L),
            "Repeated persistence of the same Kafka record must create one DLQ row"
        );
    }
    @Test
    void rewindsEveryUncommittedPartitionWhenFirstRecordFails()
        throws Exception {

        String topic = "lyapunov-mock-" + UUID.randomUUID();

        TopicPartition partition0 = new TopicPartition(topic, 0);
        TopicPartition partition1 = new TopicPartition(topic, 1);

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);

        mock.updateBeginningOffsets(
            Map.of(
                partition0, 0L,
                partition1, 0L
            )
        );

        int[] attempts = {0};

        String consumerName = "multi-partition-" + UUID.randomUUID();

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock,
            topic,
            consumerName,
            processor,
            (connection, record) -> {
                attempts[0]++;

                if (attempts[0] == 1) {
                    throw new SQLException("Simulated first-record failure");
                }
            }
        )) {

            mock.rebalance(List.of(partition0, partition1));

            UUID event0 = UUID.randomUUID();
            UUID event1 = UUID.randomUUID();

            ConsumerRecord<String, String> record0 =
                new ConsumerRecord<>(topic, 0, 0L, "key-0", "{}");

            record0.headers().add(
                "lyapunov-event-id",
                event0.toString().getBytes(StandardCharsets.UTF_8)
            );

            record0.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            ConsumerRecord<String, String> record1 =
                new ConsumerRecord<>(topic, 1, 0L, "key-1", "{}");

            record1.headers().add(
                "lyapunov-event-id",
                event1.toString().getBytes(StandardCharsets.UTF_8)
            );

            record1.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            mock.addRecord(record0);
            mock.addRecord(record1);

            SQLException failure = assertThrows(
                SQLException.class,
                () -> consumer.processAvailable(Duration.ZERO)
            );

            assertEquals(
                "Simulated first-record failure",
                failure.getMessage()
            );

            assertEquals(1, attempts[0]);

            assertEquals(
                0L,
                mock.position(partition0),
                "Partition 0 must rewind to its uncommitted record"
            );

            assertEquals(
                0L,
                mock.position(partition1),
                "Partition 1 must rewind to its unprocessed record"
            );
        }
    }

    @Test
    void redeliveredEventAfterOffsetCommitFailureDoesNotRepeatBusinessWork()
        throws Exception {

        String topic = "lyapunov-commit-failure-" + UUID.randomUUID();
        String consumerName = "commit-recovery-" + UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        Properties adminProperties = new Properties();
        adminProperties.put(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );

        try (AdminClient admin = AdminClient.create(adminProperties)) {
            admin.createTopics(
                List.of(new NewTopic(topic, 1, (short) 1))
            ).all().get(30, TimeUnit.SECONDS);
        }

        Properties producerProperties = new Properties();
        producerProperties.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );
        producerProperties.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        producerProperties.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );

        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(producerProperties)) {

            ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, "key-1", "{}");

            record.headers().add(
                "lyapunov-event-id",
                eventId.toString().getBytes(StandardCharsets.UTF_8)
            );

            record.headers().add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            producer.send(record).get(30, TimeUnit.SECONDS);
        }

        Properties consumerProperties = new Properties();
        consumerProperties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );
        consumerProperties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            consumerName
        );
        consumerProperties.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            org.apache.kafka.common.serialization.StringDeserializer.class.getName()
        );
        consumerProperties.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            org.apache.kafka.common.serialization.StringDeserializer.class.getName()
        );
        consumerProperties.put(
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            "false"
        );
        consumerProperties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        KafkaConsumer<String, String> delegate =
            new KafkaConsumer<>(consumerProperties);

        AtomicBoolean failFirstCommit = new AtomicBoolean(true);

        @SuppressWarnings("unchecked")
        Consumer<String, String> failingConsumer =
            (Consumer<String, String>) java.lang.reflect.Proxy.newProxyInstance(
                Consumer.class.getClassLoader(),
                new Class<?>[] { Consumer.class },
                (proxy, method, args) -> {

                    if ("commitSync".equals(method.getName())
                        && failFirstCommit.compareAndSet(true, false)) {

                        throw new KafkaException(
                            "Simulated Kafka offset commit failure"
                        );
                    }

                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }
            );

        AtomicBoolean businessWorkExecuted = new AtomicBoolean(false);

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            failingConsumer,
            topic,
            consumerName,
            processor,
            (connection, kafkaRecord) -> {

                businessWorkExecuted.set(true);

                try (PreparedStatement statement =
                         connection.prepareStatement("""
                             INSERT INTO inbox_test_effects
                                 (event_id, consumer_name)
                             VALUES (?, ?)
                             """)) {

                    statement.setObject(1, eventId);
                    statement.setString(2, consumerName);
                    statement.executeUpdate();
                }
            }
        )) {

            long deadline =
                System.nanoTime() + TimeUnit.SECONDS.toNanos(20);

            boolean commitFailureObserved = false;

            while (System.nanoTime() < deadline) {
                try {
                    consumer.processAvailable(Duration.ofMillis(250));
                } catch (KafkaException failure) {

                    assertEquals(
                        "Simulated Kafka offset commit failure",
                        failure.getMessage()
                    );

                    commitFailureObserved = true;
                    break;
                }
            }

            assertTrue(
                commitFailureObserved,
                "Expected the injected offset commit failure"
            );

            assertTrue(
                businessWorkExecuted.get(),
                "Business work should have completed before offset commit"
            );

            assertEquals(
                1,
                effectCount(eventId),
                "The database transaction must have committed"
            );

            assertEquals(
                1,
                inboxCount(consumerName, eventId),
                "The inbox entry must have committed"
            );

            assertEquals(
                1,
                consumer.processAvailable(Duration.ofSeconds(10)),
                "The redelivered duplicate should be recognized and committed"
            );

            assertEquals(
                1,
                effectCount(eventId),
                "Redelivery must not repeat business work"
            );

            assertEquals(
                1,
                inboxCount(consumerName, eventId),
                "Redelivery must not create another inbox entry"
            );

            assertEquals(
                0,
                deadLetterCount(consumerName, topic, 0, 0L),
                "Offset commit failure must not record a false consumer dead letter"
            );
        }
    }

    @Test
    void repeatedOffsetCommitFailuresDoNotConsumeBusinessFailureBudgetOrDeadLetter()
        throws Exception {

        String topic = "lyapunov-repeated-commit-" + UUID.randomUUID();
        String consumerName = "commit-budget-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID eventId = UUID.randomUUID();
        int maxBusinessAttempts = 2;
        int commitFailures = maxBusinessAttempts + 3;

        MockConsumer<String, String> delegate =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        delegate.updateBeginningOffsets(Map.of(partition, 0L));

        AtomicInteger failedCommits = new AtomicInteger();
        AtomicInteger businessWorkCalls = new AtomicInteger();
        AtomicBoolean failBusinessWork = new AtomicBoolean(false);

        @SuppressWarnings("unchecked")
        Consumer<String, String> failingConsumer =
            (Consumer<String, String>) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(),
                new Class<?>[] { Consumer.class },
                (proxy, method, args) -> {

                    if ("commitSync".equals(method.getName())
                        && failedCommits.get() < commitFailures) {

                        failedCommits.incrementAndGet();
                        throw new KafkaException(
                            "Simulated Kafka offset commit failure"
                        );
                    }

                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }
            );

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            failingConsumer,
            topic,
            consumerName,
            processor,
            (connection, record) -> {
                if (failBusinessWork.get()) {
                    throw new SQLException("real business failure");
                }
                businessWorkCalls.incrementAndGet();
                insertEffect(connection, consumerName, eventId);
            },
            maxBusinessAttempts
        )) {

            delegate.rebalance(List.of(partition));

            for (int attempt = 1; attempt <= commitFailures; attempt++) {
                delegate.addRecord(recordWithHeaders(topic, 0L, eventId));

                KafkaException failure = assertThrows(
                    KafkaException.class,
                    () -> consumer.processAvailable(Duration.ZERO),
                    "Commit failure " + attempt + " must surface as a commit error"
                );

                assertEquals(
                    "Simulated Kafka offset commit failure",
                    failure.getMessage()
                );
                assertEquals(attempt, failedCommits.get());

                assertEquals(
                    0,
                    deadLetterCount(consumerName, topic, 0, 0L),
                    "Repeated commit failures must never record a false dead letter"
                );
                assertEquals(1, effectCount(eventId));
                assertEquals(1, inboxCount(consumerName, eventId));
            }

            assertEquals(
                1,
                businessWorkCalls.get(),
                "Inbox deduplication must absorb all redeliveries of committed work"
            );

            delegate.addRecord(recordWithHeaders(topic, 0L, eventId));
            assertEquals(1, consumer.processAvailable(Duration.ZERO));
            assertEquals(1L, delegate.committed(partition).offset());
            assertEquals(
                0,
                deadLetterCount(consumerName, topic, 0, 0L),
                "Successful commit after retries must leave no dead letter"
            );

            // A real business failure on a fresh event must start from a
            // full retry budget, proving commit failures did not consume it.
            UUID failingEventId = UUID.randomUUID();
            failBusinessWork.set(true);
            delegate.addRecord(recordWithHeaders(topic, 1L, failingEventId));

            SQLException businessFailure = assertThrows(
                SQLException.class,
                () -> consumer.processAvailable(Duration.ZERO)
            );

            assertEquals("real business failure", businessFailure.getMessage());
            assertEquals(
                1,
                deadLetterAttempts(consumerName, topic, 0, 1L),
                "Commit failures must not consume the business failure budget"
            );
            assertEquals(0, inboxCount(consumerName, failingEventId));
            assertEquals(1L, delegate.committed(partition).offset());
        }
    }

    @Test
    void consumerRestartAfterOffsetCommitFailureDoesNotRepeatBusinessWork()
        throws Exception {

        String topic = createTopic();
        String consumerName = "restart-recovery-" + UUID.randomUUID();
        String groupId = "restart-group-" + UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        sendEvent(topic, eventId);

        Properties properties = new Properties();
        properties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );
        properties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            groupId
        );
        properties.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            org.apache.kafka.common.serialization.StringDeserializer.class.getName()
        );
        properties.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            org.apache.kafka.common.serialization.StringDeserializer.class.getName()
        );
        properties.put(
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            "false"
        );
        properties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        KafkaConsumer<String, String> delegate =
            new KafkaConsumer<>(properties);

        AtomicBoolean failFirstCommit = new AtomicBoolean(true);
        AtomicBoolean businessExecuted = new AtomicBoolean(false);

        @SuppressWarnings("unchecked")
        Consumer<String, String> failingConsumer =
            (Consumer<String, String>) java.lang.reflect.Proxy.newProxyInstance(
                Consumer.class.getClassLoader(),
                new Class<?>[] { Consumer.class },
                (proxy, method, args) -> {

                    if ("commitSync".equals(method.getName())
                        && failFirstCommit.compareAndSet(true, false)) {

                        throw new KafkaException(
                            "Simulated Kafka offset commit failure"
                        );
                    }

                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }
            );

        KafkaInboxWork work = (connection, record) -> {
            businessExecuted.set(true);
            insertEffect(connection, consumerName, eventId);
        };

        boolean commitFailureObserved = false;

        try (KafkaInboxConsumer firstConsumer = new KafkaInboxConsumer(
            failingConsumer,
            topic,
            consumerName,
            processor,
            work
        )) {

            long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(30);

            while (System.nanoTime() < deadline) {
                try {
                    firstConsumer.processAvailable(Duration.ofMillis(250));
                } catch (KafkaException failure) {
                    assertEquals(
                        "Simulated Kafka offset commit failure",
                        failure.getMessage()
                    );
                    commitFailureObserved = true;
                    break;
                }
            }
        }

        assertTrue(
            commitFailureObserved,
            "First consumer did not experience offset commit failure"
        );

        assertTrue(businessExecuted.get());
        assertEquals(1, effectCount(eventId));
        assertEquals(1, inboxCount(consumerName, eventId));

        // Start a fresh consumer using the same group and consumer identity.
        try (KafkaInboxConsumer restartedConsumer = newConsumer(
            topic,
            consumerName,
            groupId,
            work
        )) {
            awaitProcessed(restartedConsumer, 1);
        }

        assertEquals(
            1,
            effectCount(eventId),
            "Business operation executed more than once after restart"
        );

        assertEquals(
            1,
            inboxCount(consumerName, eventId),
            "Expected exactly one inbox record after restart"
        );

        assertEquals(
            0,
            deadLetterCount(consumerName, topic, 0, 0L),
            "Offset commit failure must not record a false consumer dead letter"
        );
    }

    @Test
    void poisonPillIsDeadLetteredAfterBoundedAttemptsAndDoesNotBlockPartition()
        throws Exception {

        String topic = "lyapunov-poison-" + UUID.randomUUID();
        String consumerName = "poison-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID poisonId = UUID.randomUUID();
        UUID validId = UUID.randomUUID();
        int[] poisonAttempts = {0};

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            (connection, record) -> {
                String eventId = new String(
                    record.headers().lastHeader("lyapunov-event-id").value(),
                    StandardCharsets.UTF_8
                );
                if (poisonId.toString().equals(eventId)) {
                    poisonAttempts[0]++;
                    throw new SQLException("permanent business failure");
                }
                insertEffect(connection, consumerName, validId);
            },
            2
        )) {
            mock.rebalance(List.of(partition));

            mock.addRecord(recordWithHeaders(topic, 0L, poisonId));
            mock.addRecord(recordWithHeaders(topic, 1L, validId));

            assertThrows(
                SQLException.class,
                () -> consumer.processAvailable(Duration.ZERO)
            );

            assertEquals(1, poisonAttempts[0]);
            assertEquals(1, deadLetterAttempts(consumerName, topic, 0, 0L));
            assertEquals(0, inboxCount(consumerName, poisonId));
            assertNull(
                mock.committed(partition),
                "Offset must not advance while retry budget remains"
            );

            // MockConsumer does not re-serve records after seek(), so simulate
            // broker redelivery of the same two offsets.
            mock.addRecord(recordWithHeaders(topic, 0L, poisonId));
            mock.addRecord(recordWithHeaders(topic, 1L, validId));

            assertEquals(2, consumer.processAvailable(Duration.ZERO));

            assertEquals(2, poisonAttempts[0]);
            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(2, deadLetterAttempts(consumerName, topic, 0, 0L));
            assertEquals(0, inboxCount(consumerName, poisonId));
            assertEquals(1, effectCount(validId));
            assertEquals(1, inboxCount(consumerName, validId));
            assertEquals(2L, mock.committed(partition).offset());
        }
    }

    @Test
    void defaultJdbcKafkaInboxWorkProjectsEventExactlyOnce() throws Exception {
        String topic = "lyapunov-projection-" + UUID.randomUUID();
        String consumerName = "projection-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID eventId = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock,
            topic,
            consumerName,
            processor,
            new JdbcKafkaInboxWork(consumerName)
        )) {
            mock.rebalance(List.of(partition));

            mock.addRecord(projectionRecord(topic, 0L, eventId));
            mock.addRecord(projectionRecord(topic, 1L, eventId));

            // One batch contains the same event twice: first PROCESSED, second DUPLICATE.
            assertEquals(2, consumer.processAvailable(Duration.ZERO));

            assertEquals(1, processedEventCount(consumerName, eventId));
            assertEquals(1, inboxCount(consumerName, eventId));

            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement("""
                     SELECT event_type, aggregate_type, aggregate_id,
                            sequence_number, payload
                     FROM consumer_processed_events
                     WHERE consumer_name = ? AND event_id = ?
                     """)) {
                statement.setString(1, consumerName);
                statement.setObject(2, eventId);
                try (ResultSet result = statement.executeQuery()) {
                    assertTrue(result.next());
                    assertEquals("ORDER_CREATED", result.getString("event_type"));
                    assertEquals("ORDER", result.getString("aggregate_type"));
                    assertEquals("order-77", result.getString("aggregate_id"));
                    assertEquals(3L, result.getLong("sequence_number"));
                    assertEquals(
                        "{\"orderId\":\"order-77\"}",
                        result.getString("payload")
                    );
                }
            }
        }
    }

    @Test
    void jdbcWorkPoisonPayloadDeadLettersAfterBoundedAttempts() throws Exception {
        String topic = "lyapunov-poison-jdbc-" + UUID.randomUUID();
        String consumerName = "poison-jdbc-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID poisonId = UUID.randomUUID();
        UUID validId = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            new JdbcKafkaInboxWork(consumerName, true),
            2
        )) {
            mock.rebalance(List.of(partition));

            mock.addRecord(poisonProjectionRecord(topic, 0L, poisonId));
            mock.addRecord(projectionRecord(topic, 1L, validId));

            assertThrows(
                SQLException.class,
                () -> consumer.processAvailable(Duration.ZERO)
            );

            assertEquals(1, deadLetterAttempts(consumerName, topic, 0, 0L));
            assertEquals(0, inboxCount(consumerName, poisonId));
            assertNull(mock.committed(partition),
                "Offset must not advance while retry budget remains");

            // MockConsumer does not re-serve records after seek(), so simulate
            // broker redelivery of the same two offsets.
            mock.addRecord(poisonProjectionRecord(topic, 0L, poisonId));
            mock.addRecord(projectionRecord(topic, 1L, validId));

            assertEquals(2, consumer.processAvailable(Duration.ZERO));

            assertEquals(1, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(2, deadLetterAttempts(consumerName, topic, 0, 0L));
            assertEquals(0, inboxCount(consumerName, poisonId));
            assertEquals(1, processedEventCount(consumerName, validId));
            assertEquals(1, inboxCount(consumerName, validId));
            assertEquals(2L, mock.committed(partition).offset());
        }
    }

    @Test
    void jdbcWorkProcessesPoisonPayloadNormallyWhenGateOff() throws Exception {
        String topic = "lyapunov-poison-off-" + UUID.randomUUID();
        String consumerName = "poison-off-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        UUID poisonId = UUID.randomUUID();

        MockConsumer<String, String> mock =
            new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updateBeginningOffsets(Map.of(partition, 0L));

        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            mock, topic, consumerName, processor,
            new JdbcKafkaInboxWork(consumerName, false),
            2
        )) {
            mock.rebalance(List.of(partition));
            mock.addRecord(poisonProjectionRecord(topic, 0L, poisonId));

            assertEquals(1, consumer.processAvailable(Duration.ZERO));

            assertEquals(1, processedEventCount(consumerName, poisonId));
            assertEquals(1, inboxCount(consumerName, poisonId));
            assertEquals(0, deadLetterCount(consumerName, topic, 0, 0L));
            assertEquals(1L, mock.committed(partition).offset());
        }
    }

    private static ConsumerRecord<String, String> poisonProjectionRecord(
        String topic,
        long offset,
        UUID eventId
    ) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            topic, 0, offset, "ORDER:order-poison",
            "{\"orderId\":\"order-poison\",\"poison\":true}"
        );
        record.headers().add(
            "lyapunov-event-id",
            eventId.toString().getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-event-type",
            "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-type",
            "ORDER".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-id",
            "order-poison".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-sequence",
            "1".getBytes(StandardCharsets.UTF_8)
        );
        return record;
    }

    private static ConsumerRecord<String, String> recordWithHeaders(
        String topic,
        long offset,
        UUID eventId
    ) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            topic, 0, offset, "key-" + offset, "{}"
        );
        record.headers().add(
            "lyapunov-event-id",
            eventId.toString().getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-event-type",
            "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
        );
        return record;
    }

    private static ConsumerRecord<String, String> projectionRecord(
        String topic,
        long offset,
        UUID eventId
    ) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            topic, 0, offset, "ORDER:order-77", "{\"orderId\":\"order-77\"}"
        );
        record.headers().add(
            "lyapunov-event-id",
            eventId.toString().getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-event-type",
            "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-type",
            "ORDER".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-aggregate-id",
            "order-77".getBytes(StandardCharsets.UTF_8)
        );
        record.headers().add(
            "lyapunov-sequence",
            "3".getBytes(StandardCharsets.UTF_8)
        );
        return record;
    }

    private static int deadLetterAttempts(
        String consumerName,
        String topic,
        int partition,
        long offset
    ) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 SELECT attempts
                 FROM consumer_dead_letters
                 WHERE consumer_name = ?
                   AND topic = ?
                   AND partition_id = ?
                   AND message_offset = ?
                 """)) {
            statement.setString(1, consumerName);
            statement.setString(2, topic);
            statement.setInt(3, partition);
            statement.setLong(4, offset);
            try (ResultSet result = statement.executeQuery()) {
                assertTrue(result.next(), "Expected dead-letter row");
                return result.getInt(1);
            }
        }
    }

    private static int processedEventCount(
        String consumerName,
        UUID eventId
    ) throws SQLException {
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

    private static KafkaInboxConsumer newConsumer(
        String topic,
        String consumerName,
        String groupId,
        KafkaInboxWork work
    ) {
        Properties properties = new Properties();

        properties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        );

        properties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            groupId
        );

        properties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        properties.put(
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            "false"
        );

        return new KafkaInboxConsumer(
            properties,
            topic,
            consumerName,
            processor,
            work
        );
    }

    private static String createTopic() throws Exception {
        String topic = "lyapunov-inbox-" + UUID.randomUUID();

        Properties properties = new Properties();
        properties.put(
            "bootstrap.servers",
            KAFKA.getBootstrapServers()
        );

        try (AdminClient admin = AdminClient.create(properties)) {
            admin.createTopics(
                List.of(new NewTopic(topic, 1, (short) 1))
            ).all().get(20, TimeUnit.SECONDS);
        }

        return topic;
    }

    private static void sendEvent(
        String topic,
        UUID eventId
    ) throws Exception {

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

        properties.put(
            ProducerConfig.ACKS_CONFIG,
            "all"
        );

        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(properties)) {

            ProducerRecord<String, String> record =
                new ProducerRecord<>(
                    topic,
                    eventId.toString(),
                    "{\"orderId\":\"" + eventId + "\"}"
                );

            Headers headers = record.headers();

            headers.add(
                "lyapunov-event-id",
                eventId.toString().getBytes(StandardCharsets.UTF_8)
            );

            headers.add(
                "lyapunov-event-type",
                "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
            );

            producer.send(record).get(20, TimeUnit.SECONDS);
            producer.flush();
        }
    }

    private static int awaitProcessed(
        KafkaInboxConsumer consumer,
        int expected
    ) throws Exception {

        long deadline = System.nanoTime()
            + TimeUnit.SECONDS.toNanos(30);

        int processed = 0;

        while (processed < expected && System.nanoTime() < deadline) {
            processed += consumer.processAvailable(
                Duration.ofMillis(250)
            );
        }

        assertEquals(
            expected,
            processed,
            "Kafka consumer did not process the expected record count"
        );

        return processed;
    }

    private static void awaitFailure(
        KafkaInboxConsumer consumer
    ) throws Exception {

        long deadline = System.nanoTime()
            + TimeUnit.SECONDS.toNanos(30);

        while (System.nanoTime() < deadline) {
            try {
                consumer.processAvailable(Duration.ofMillis(250));
            } catch (SQLException expected) {
                return;
            }
        }

        fail("Expected business-processing SQLException was not raised");
    }

    private static void insertEffect(
        Connection connection,
        String consumer,
        UUID eventId
    ) throws SQLException {

        try (PreparedStatement statement =
                 connection.prepareStatement("""
                     INSERT INTO inbox_test_effects
                         (event_id, consumer_name)
                     VALUES (?, ?)
                     """)) {

            statement.setObject(1, eventId);
            statement.setString(2, consumer);
            statement.executeUpdate();
        }
    }

    private static int effectCount(UUID eventId)
        throws SQLException {

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement =
                 connection.prepareStatement("""
                     SELECT COUNT(*)
                     FROM inbox_test_effects
                     WHERE event_id = ?
                     """)) {

            statement.setObject(1, eventId);

            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private static int inboxCount(
        String consumer,
        UUID eventId
    ) throws SQLException {

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement =
                 connection.prepareStatement("""
                     SELECT COUNT(*)
                     FROM consumer_inbox
                     WHERE consumer_name = ? AND event_id = ?
                     """)) {

            statement.setString(1, consumer);
            statement.setObject(2, eventId);

            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private static int deadLetterCount(
        String consumerName,
        String topic,
        int partition,
        long offset
    ) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 SELECT COUNT(*)
                 FROM consumer_dead_letters
                 WHERE consumer_name = ?
                   AND topic = ?
                   AND partition_id = ?
                   AND message_offset = ?
                 """)) {
            statement.setString(1, consumerName);
            statement.setString(2, topic);
            statement.setInt(3, partition);
            statement.setLong(4, offset);

            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private static int inboxCountForConsumer(String consumerName)
        throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 SELECT COUNT(*)
                 FROM consumer_inbox
                 WHERE consumer_name = ?
                 """)) {
            statement.setString(1, consumerName);

            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }
    private static boolean isProcessed(
        String consumer,
        UUID eventId
    ) throws SQLException {

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement =
                 connection.prepareStatement("""
                     SELECT processed_at IS NOT NULL
                     FROM consumer_inbox
                     WHERE consumer_name = ? AND event_id = ?
                     """)) {

            statement.setString(1, consumer);
            statement.setObject(2, eventId);

            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }
}
