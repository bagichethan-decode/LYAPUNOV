package com.lyapunov.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.cli.DupcheckRunner.Config;
import com.lyapunov.cli.DupcheckRunner.Result;
import com.lyapunov.cli.DupcheckRunner.Verdict;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DupcheckTest {

    private static final String PASSWORD_ENV = "LYAPUNOV_DUPCHECK_TEST_DB_PASSWORD";

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");

    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    private static HikariDataSource dataSource;
    private String topic;
    private String groupId;
    private String eventId;
    private ProducerRecord<String, String> original;
    private final List<ConsumerRecord<String, String>> consumed = new CopyOnWriteArrayList<>();
    private volatile Consumer<String, String> testConsumer;
    private volatile boolean stopping;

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

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE dupcheck_naive_effects (
                    id BIGSERIAL PRIMARY KEY,
                    event_id VARCHAR(128) NOT NULL
                )
                """);
            stmt.execute("""
                CREATE TABLE dupcheck_idempotent_effects (
                    event_id VARCHAR(128) PRIMARY KEY
                )
                """);
        }
    }

    @AfterAll
    static void stopInfrastructure() {
        if (dataSource != null) dataSource.close();
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void cleanAndPublishSourceRecord() throws Exception {
        stopping = false;
        testConsumer = null;
        consumed.clear();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE dupcheck_naive_effects, dupcheck_idempotent_effects");
        }

        topic = "lyapunov-dupcheck-" + UUID.randomUUID();
        groupId = "dupcheck-group-" + UUID.randomUUID();
        eventId = UUID.randomUUID().toString();
        try (AdminClient admin = admin()) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(30, TimeUnit.SECONDS);
        }

        original = new ProducerRecord<>(
            topic, 0, "ORDER:order-1", "{\"amount\":1250}", headers(eventId)
        );
        try (Producer<String, String> producer = producer()) {
            producer.send(original).get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void nonIdempotentConsumerFails() throws Exception {
        Thread consumerThread = startConsumer(
            "INSERT INTO dupcheck_naive_effects (event_id) VALUES (?)",
            false
        );
        try {
            awaitCommitted(groupId, 1L);
            String query = "SELECT count(*) AS effects FROM dupcheck_naive_effects"
                + " WHERE event_id = '" + eventId + "'";

            Result result = runDupcheck(query, Duration.ofSeconds(5));

            assertEquals(Verdict.FAIL, result.verdict());
            assertTrue(result.commitPassedNewOffset());
            assertEquals(1L, result.newOffset());
            assertTrue(result.committedOffset() >= 2L);
            assertEquals("1", result.before().rows().get(0).get(0));
            assertEquals("2", result.after().rows().get(0).get(0));
            assertNull(result.reason());

            assertDuplicatePreservesKeyValueAndHeaders();
        } finally {
            stopTestConsumer(consumerThread);
        }
    }

    @Test
    void idempotentConsumerPasses() throws Exception {
        Thread consumerThread = startConsumer(
            "INSERT INTO dupcheck_idempotent_effects (event_id) VALUES (?)"
                + " ON CONFLICT (event_id) DO NOTHING",
            false
        );
        try {
            awaitCommitted(groupId, 1L);
            String query = "SELECT event_id FROM dupcheck_idempotent_effects"
                + " WHERE event_id = '" + eventId + "'";

            Result result = runDupcheck(query, Duration.ofSeconds(5));

            assertEquals(Verdict.PASS, result.verdict());
            assertTrue(result.commitPassedNewOffset());
            assertEquals(1L, result.newOffset());
            assertEquals(result.before(), result.after());
            assertEquals(eventId, result.after().rows().get(0).get(0));
            assertNull(result.reason());

            assertDuplicatePreservesKeyValueAndHeaders();
        } finally {
            stopTestConsumer(consumerThread);
        }
    }

    @Test
    void stoppedConsumerIsInconclusiveEvenWhenQueryIsUnchanged() throws Exception {
        Thread consumerThread = startConsumer(
            "INSERT INTO dupcheck_idempotent_effects (event_id) VALUES (?)"
                + " ON CONFLICT (event_id) DO NOTHING",
            true
        );
        consumerThread.join(10000);
        assertFalse(consumerThread.isAlive(), "consumer must stop after original offset");
        assertEquals(1L, committedOffset(groupId));

        String query = "SELECT event_id FROM dupcheck_idempotent_effects"
            + " WHERE event_id = '" + eventId + "'";

        Result result = runDupcheck(query, Duration.ofSeconds(2));

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertFalse(result.commitPassedNewOffset());
        assertEquals(1L, result.newOffset());
        assertEquals(result.before(), result.after());
        assertNotNull(result.reason());
        assertTrue(result.reason().contains("commit"));
        assertEquals(2L, endOffset(), "duplicate was published to the topic");
        assertEquals(1, consumed.size(), "stopped consumer never processed the duplicate");
    }

    @Test
    void missingRecordIsInconclusiveAndDoesNotRepublish() throws Exception {
        Config config = config(
            "SELECT count(*) FROM dupcheck_naive_effects",
            Duration.ofSeconds(2)
        );
        Config missingOffset = new Config(
            config.bootstrapServers(), config.topic(), config.partition(), 99L,
            config.groupId(), config.jdbcUrl(), config.dbUser(), config.passwordEnv(),
            config.query(), config.commitTimeout(), config.settle()
        );

        Result result = runDupcheck(missingOffset);

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertNull(result.newOffset());
        assertNotNull(result.reason());
        assertTrue(result.reason().contains("missing"));
        assertEquals(1L, endOffset());
    }

    @Test
    void emptyQueryResultIsInconclusiveAndDoesNotRepublish() throws Exception {
        String query = "SELECT count(*) AS effects FROM dupcheck_naive_effects"
            + " WHERE event_id = 'no-such-event' HAVING count(*) > 0";

        Result result = runDupcheck(query, Duration.ofSeconds(2));

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertTrue(result.before().rows().isEmpty());
        assertTrue(result.after().rows().isEmpty());
        assertNull(result.newOffset());
        assertNotNull(result.reason());
        assertEquals(1L, endOffset());
    }

    @Test
    void queryMustBeASingleReadOnlySelect() {
        assertDoesNotThrow(() ->
            DupcheckRunner.validateReadOnlyQuery("SELECT count(*) FROM t"));

        for (String bad : List.of(
            "",
            "UPDATE t SET x = 1",
            "DELETE FROM t",
            "SELECT 1; DELETE FROM t",
            "SELECT 1; SELECT 2"
        )) {
            assertThrows(
                IllegalArgumentException.class,
                () -> DupcheckRunner.validateReadOnlyQuery(bad),
                "must reject: " + bad
            );
        }
    }

    @Test
    void passwordMustComeFromEnvironmentVariable() {
        Config config = config("SELECT 1", Duration.ofSeconds(2));

        assertThrows(
            IllegalArgumentException.class,
            () -> DupcheckCommand.openDataSource(config, Map.of())
        );
        assertTrue(assertThrows(
            IllegalArgumentException.class,
            () -> DupcheckCommand.openDataSource(config, Map.of(PASSWORD_ENV, ""))
        ).getMessage().contains(PASSWORD_ENV));

        try (HikariDataSource ds = DupcheckCommand.openDataSource(
            config, Map.of(PASSWORD_ENV, POSTGRES.getPassword())
        )) {
            assertNotNull(ds.getConnection());
        } catch (Exception failure) {
            fail(failure);
        }
    }

    @Test
    void cliReportsPassWithJsonOutput() throws Exception {
        Thread consumerThread = startConsumer(
            "INSERT INTO dupcheck_idempotent_effects (event_id) VALUES (?)"
                + " ON CONFLICT (event_id) DO NOTHING",
            false
        );
        try {
            awaitCommitted(groupId, 1L);
            String query = "SELECT event_id FROM dupcheck_idempotent_effects"
                + " WHERE event_id = '" + eventId + "'";

            JsonNode json = runCli(query);

            assertEquals("PASS", json.get("verdict").asText());
            assertTrue(json.get("commitPassedNewOffset").asBoolean());
            assertEquals(1L, json.get("newOffset").asLong());
            assertEquals(groupId, json.get("group").asText());
            assertEquals(json.get("before"), json.get("after"));
            assertTrue(json.get("reason").isNull());
        } finally {
            stopTestConsumer(consumerThread);
        }
    }

    @Test
    void cliReportsFailOnNonIdempotentConsumer() throws Exception {
        Thread consumerThread = startConsumer(
            "INSERT INTO dupcheck_naive_effects (event_id) VALUES (?)",
            false
        );
        try {
            awaitCommitted(groupId, 1L);
            String query = "SELECT count(*) AS effects FROM dupcheck_naive_effects"
                + " WHERE event_id = '" + eventId + "'";

            JsonNode json = runCli(query);

            assertEquals("FAIL", json.get("verdict").asText());
            assertEquals("1", json.get("before").get("rows").get(0).get(0).asText());
            assertEquals("2", json.get("after").get("rows").get(0).get(0).asText());
        } finally {
            stopTestConsumer(consumerThread);
        }
    }

    private JsonNode runCli(String query) throws Exception {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();
        var root = new CommandLine(new LyapunovCli());
        root.setOut(new PrintWriter(output, true, StandardCharsets.UTF_8));
        root.setErr(new PrintWriter(errors, true, StandardCharsets.UTF_8));
        ((DupcheckCommand) root.getSubcommands().get("dupcheck")
            .getCommandSpec().userObject())
            .useEnvironment(Map.of(PASSWORD_ENV, POSTGRES.getPassword()));

        int expected = query.contains("dupcheck_idempotent_effects") ? 0 : 1;
        int exitCode = root.execute(
            "dupcheck",
            "--bootstrap-servers", KAFKA.getBootstrapServers(),
            "--topic", topic,
            "--partition", "0",
            "--offset", "0",
            "--group", groupId,
            "--jdbc-url", POSTGRES.getJdbcUrl(),
            "--db-user", POSTGRES.getUsername(),
            "--password-env", PASSWORD_ENV,
            "--query", query,
            "--commit-timeout-seconds", "5",
            "--settle-millis", "150"
        );

        assertEquals(expected, exitCode, errors.toString(StandardCharsets.UTF_8));
        assertEquals("", errors.toString(StandardCharsets.UTF_8));
        return new ObjectMapper().readTree(output.toString(StandardCharsets.UTF_8));
    }

    private void assertDuplicatePreservesKeyValueAndHeaders() {
        assertEquals(2, consumed.size());
        ConsumerRecord<String, String> first = consumed.get(0);
        ConsumerRecord<String, String> duplicate = consumed.get(1);
        assertEquals(0L, first.offset());
        assertEquals(1L, duplicate.offset());
        assertEquals(first.key(), duplicate.key());
        assertEquals(first.value(), duplicate.value());
        assertEquals(headersOf(first), headersOf(duplicate));
    }

    private static List<Map.Entry<String, String>> headersOf(
        ConsumerRecord<String, String> record) {
        List<Map.Entry<String, String>> result = new ArrayList<>();
        for (Header header : record.headers()) {
            result.add(Map.entry(
                header.key(),
                new String(header.value(), StandardCharsets.UTF_8)
            ));
        }
        return result;
    }

    private static Iterable<Header> headers(String eventId) {
        return List.of(
            new RecordHeader("lyapunov-event-id",
                eventId.getBytes(StandardCharsets.UTF_8)),
            new RecordHeader("lyapunov-correlation-id",
                eventId.getBytes(StandardCharsets.UTF_8)),
            new RecordHeader("x-custom", "preserved".getBytes(StandardCharsets.UTF_8))
        );
    }

    private Thread startConsumer(String insertSql, boolean stopAfterFirst) {
        Thread thread = new Thread(() -> {
            Properties properties = new Properties();
            properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
            properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
            properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
            properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

            try (Consumer<String, String> consumer = new KafkaConsumer<>(properties);
                 Connection conn = dataSource.getConnection()) {
                testConsumer = consumer;
                consumer.subscribe(List.of(topic));
                while (!stopping && !Thread.currentThread().isInterrupted()) {
                    for (ConsumerRecord<String, String> record
                            : consumer.poll(Duration.ofMillis(200))) {
                        Header eventHeader = record.headers()
                            .lastHeader("lyapunov-event-id");
                        assertNotNull(eventHeader);
                        try (PreparedStatement stmt = conn.prepareStatement(insertSql)) {
                            stmt.setString(1, new String(
                                eventHeader.value(), StandardCharsets.UTF_8
                            ));
                            stmt.executeUpdate();
                        }
                        consumer.commitSync(Map.of(
                            new TopicPartition(topic, record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)
                        ));
                        consumed.add(record);
                        if (stopAfterFirst) {
                            return;
                        }
                    }
                }
            } catch (Exception failure) {
                if (!stopping && !Thread.currentThread().isInterrupted()) {
                    failure.printStackTrace();
                }
            }
        }, "dupcheck-test-consumer");
        thread.start();
        return thread;
    }

    private void stopTestConsumer(Thread thread) throws InterruptedException {
        stopping = true;
        Consumer<String, String> consumer = testConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }
        thread.join(5000);
        assertFalse(thread.isAlive(), "test consumer should shut down cleanly");
    }

    private Result runDupcheck(String query, Duration commitTimeout) throws Exception {
        return runDupcheck(config(query, commitTimeout));
    }

    private Result runDupcheck(Config config) throws Exception {
        try (HikariDataSource ds = DupcheckCommand.openDataSource(
                 config, Map.of(config.passwordEnv(), POSTGRES.getPassword()));
             AdminClient admin = admin();
             Consumer<String, String> reader = reader();
             Producer<String, String> producer = producer()) {
            return new DupcheckRunner(config, ds, admin, reader, producer).run();
        }
    }

    private Config config(String query, Duration commitTimeout) {
        return new Config(
            KAFKA.getBootstrapServers(), topic, 0, 0L, groupId,
            POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), PASSWORD_ENV,
            query, commitTimeout, Duration.ofMillis(150)
        );
    }

    private AdminClient admin() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", KAFKA.getBootstrapServers());
        return AdminClient.create(properties);
    }

    private Producer<String, String> producer() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return new KafkaProducer<>(properties);
    }

    private Consumer<String, String> reader() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG,
            "dupcheck-reader-" + UUID.randomUUID());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(properties);
    }

    private long committedOffset(String group) throws Exception {
        try (AdminClient admin = admin()) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin
                .listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS);
            OffsetAndMetadata metadata = offsets.get(new TopicPartition(topic, 0));
            return metadata == null ? -1L : metadata.offset();
        }
    }

    private void awaitCommitted(String group, long minimum) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            if (committedOffset(group) >= minimum) {
                return;
            }
            Thread.sleep(100);
        }
        fail("consumer group " + group + " did not commit offset " + minimum);
    }

    private long endOffset() throws Exception {
        try (AdminClient admin = admin()) {
            return admin.listOffsets(Map.of(
                new TopicPartition(topic, 0),
                org.apache.kafka.clients.admin.OffsetSpec.latest()
            )).all().get(10, TimeUnit.SECONDS)
                .get(new TopicPartition(topic, 0)).offset();
        }
    }
}
