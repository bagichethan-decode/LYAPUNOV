package com.lyapunov.verifier;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.worker.JdbcOutboxStore;
import com.lyapunov.worker.KafkaEventPublisher;
import com.lyapunov.worker.OutboxRelayWorker;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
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

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end retention-aware verifier tests against real PostgreSQL and a real
 * multi-partition Kafka broker (Testcontainers). Historical outbox rows are
 * published by the real {@link OutboxRelayWorker}, and Kafka low-water marks are
 * advanced with Kafka's real {@code DeleteRecords} administration API (the same
 * log-start-offset mechanism retention uses to drop log prefixes).
 */
class RetentionAwareVerifierIntegrationTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");
    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    private static HikariDataSource dataSource;
    private static AdminClient admin;
    private static OutboxRepository repository;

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

        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        admin = AdminClient.create(adminProps);
    }

    @AfterAll
    static void stopInfrastructure() {
        if (admin != null) admin.close();
        if (dataSource != null) dataSource.close();
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void resetDatabase() throws Exception {
        ChaosController.global().reset();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE api_idempotency_keys, event_history, outbox_events");
        }
    }

    @Test
    void multiPartitionRetentionPrefixDeletionIsOutsideRetentionNotMissing() throws Exception {
        String topic = newTopic(3);
        List<OutboxEvent> batchA = enqueueDistinct("a", 30);
        assertEquals(30, runRealRelayOnce(topic, 100), "real worker published batch A");
        assertAllPublished(batchA);

        Map<Integer, Long> afterA = endOffsets(topic);
        Thread.sleep(1200);

        List<OutboxEvent> batchB = enqueueDistinct("b", 30);
        assertEquals(30, runRealRelayOnce(topic, 100), "real worker published batch B");
        assertAllPublished(batchB);

        // Real Kafka prefix truncation per partition (log-start-offset advances).
        Map<Integer, Long> deleteBefore = new TreeMap<>();
        for (int p = 0; p < 3; p++) {
            assertTrue(afterA.get(p) > 0, "every partition received batch A records");
            deleteBefore.put(p, afterA.get(p));
        }
        deleteRecordsBefore(topic, deleteBefore);
        assertEquals(deleteBefore, beginningOffsets(topic),
            "real Kafka log-start-offset moved past batch A in every partition");

        // Verify key-hash partition mapping matches the real Kafka producer on this topic.
        assertKeyHashMatchesRealPartitions(topic, 3);

        RunResult run = runVerifier(topic, null, null, "0.2");
        assertEquals(0, run.exitCode, run.output);
        assertExactReportBlock(run.output, topic, 30, 30, 0, 0, 0, 0, 30, true);
        assertTrue(run.output.contains("Verdict                 : PASS"), run.output);
    }

    @Test
    void differentRetentionFrontiersPerPartitionAreEvaluatedIndependently() throws Exception {
        String topic = newTopic(3);
        List<OutboxEvent> batchA = enqueueDistinct("pa", 30);
        assertEquals(30, runRealRelayOnce(topic, 100));
        Map<Integer, Long> afterA = endOffsets(topic);
        Thread.sleep(1200);

        List<OutboxEvent> batchB = enqueueDistinct("pb", 30);
        assertEquals(30, runRealRelayOnce(topic, 100));
        Map<Integer, Long> afterB = endOffsets(topic);
        Thread.sleep(1200);

        List<OutboxEvent> batchC = enqueueDistinct("pc", 30);
        assertEquals(30, runRealRelayOnce(topic, 100));

        // Partition 0 and 2 lose A; partition 1 loses both A and B (retains C only).
        Map<Integer, Long> deleteBefore = new TreeMap<>();
        deleteBefore.put(0, afterA.get(0));
        deleteBefore.put(1, afterB.get(1));
        deleteBefore.put(2, afterA.get(2));
        deleteRecordsBefore(topic, deleteBefore);
        Map<Integer, Long> beginAfterDelete = beginningOffsets(topic);
        assertEquals(afterA.get(0), beginAfterDelete.get(0));
        assertEquals(afterB.get(1), beginAfterDelete.get(1));
        assertEquals(afterA.get(2), beginAfterDelete.get(2));

        int outsideExpected = batchA.size() + countMappedTo(batchB, 1, 3);
        int retainedKafkaRecords = 0;
        Map<Integer, Long> endAfterDelete = endOffsets(topic);
        for (int p = 0; p < 3; p++) {
            retainedKafkaRecords += endAfterDelete.get(p) - beginAfterDelete.get(p);
        }

        RunResult run = runVerifier(topic, null, null, "0.2");
        assertEquals(0, run.exitCode, run.output);
        assertExactReportBlock(
            run.output, topic,
            90 - outsideExpected, retainedKafkaRecords,
            0, 0, 0, 0, outsideExpected, true
        );
    }

    @Test
    void createdAtIsNotTreatedAsKafkaCreateTimeForDelayedCrossTopicPublish() throws Exception {
        String mainTopic = newTopic(1);
        String otherTopic = newTopic(1);

        OutboxEvent delayed = repository.enqueue(
            "ORDER", "delayed-agg-" + UUID.randomUUID(), "ORDER_CREATED", "{\"n\":1}", null
        );

        // Park delayed event outside relay's due window (next_attempt_at in the future),
        // so only the marker row is published to mainTopic first.
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "UPDATE outbox_events SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id = ?")) {
            ps.setObject(1, delayed.id());
            ps.executeUpdate();
        }

        OutboxEvent marker = repository.enqueue(
            "ORDER", "marker-agg-" + UUID.randomUUID(), "ORDER_CREATED", "{\"n\":2}", null
        );
        assertEquals(1, runRealRelayOnce(mainTopic, 10), "marker published to mainTopic");

        Thread.sleep(1200);

        // Make delayed event due and publish it (to otherTopic) well after mainTopic's retained window.
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "UPDATE outbox_events SET next_attempt_at = clock_timestamp() WHERE id = ?")) {
            ps.setObject(1, delayed.id());
            ps.executeUpdate();
        }
        assertEquals(1, runRealRelayOnce(otherTopic, 10), "delayed event published later to otherTopic");

        ExpectedOutboxEvent dRow = new ExpectedEventRepository(dataSource)
            .findDetailedAll().stream()
            .filter(e -> e.eventId().equals(delayed.id().toString()))
            .findFirst().orElseThrow();
        ExpectedOutboxEvent mRow = new ExpectedEventRepository(dataSource)
            .findDetailedAll().stream()
            .filter(e -> e.eventId().equals(marker.id().toString()))
            .findFirst().orElseThrow();

        assertTrue(dRow.createdAt().isBefore(mRow.lastPublishedAt()),
            "precondition: delayed row's created_at precedes mainTopic marker publish");
        assertTrue(dRow.lastPublishedAt().isAfter(mRow.lastPublishedAt()),
            "precondition: delayed row was actually published to Kafka after marker");

        // A naive created_at cutoff would call `delayed` Outside Kafka retention and PASS.
        // Using publish time (last_published_at) against mainTopic's retained boundary keeps it Missing.
        RunResult run = runVerifier(mainTopic, null, null, "0.2");
        assertEquals(1, run.exitCode, run.output);
        assertExactReportBlock(run.output, mainTopic, 2, 1, 1, 0, 0, 0, 0, false);
        assertTrue(run.output.contains(delayed.id().toString()), "missing detail identifies delayed row");
        assertTrue(run.output.contains("Verdict                 : FAIL"), run.output);
    }

    @Test
    void duplicatesAndUnpublishedPendingRowsAreStillDetectedInsideScope() throws Exception {
        String topic = newTopic(1);
        String correlation = "corr-" + UUID.randomUUID();
        OutboxEvent e1 = repository.enqueue("ORDER", "dup-agg-1", "ORDER_CREATED", "{\"v\":1}", correlation);
        OutboxEvent e2 = repository.enqueue("ORDER", "dup-agg-2", "ORDER_CREATED", "{\"v\":2}", correlation);
        assertEquals(2, runRealRelayOnce(topic, 10));

        // At-least-once redelivery: publish e1 again with the real publisher to the same topic.
        Properties props = producerProperties();
        try (KafkaEventPublisher publisher = new KafkaEventPublisher(props, topic)) {
            publisher.publish(e1);
        }

        // A PENDING row in the same correlation scope is never outside retention.
        OutboxEvent e3 = repository.enqueue("ORDER", "dup-agg-3", "ORDER_CREATED", "{\"v\":3}", correlation);

        RunResult run = runVerifier(topic, correlation, null, "5");
        assertEquals(1, run.exitCode, run.output);
        assertExactReportBlock(run.output, topic, 3, 3, 1, 1, 0, 0, 0, false);
        assertTrue(run.output.contains(e3.id().toString()));
        assertTrue(run.output.contains("correlation_id=" + correlation), run.output);
    }

    @Test
    void allRecordsExpiredPartitionIsInconclusiveInAutoModeAndUsableWithExplicitSince() throws Exception {
        String topic = newTopic(1);
        OutboxEvent e1 = repository.enqueue("ORDER", "expired-1", "ORDER_CREATED", "{\"v\":1}", null);
        assertEquals(1, runRealRelayOnce(topic, 10));

        Map<Integer, Long> end = endOffsets(topic);
        deleteRecordsBefore(topic, Map.of(0, end.get(0)));
        assertEquals(end, beginningOffsets(topic),
            "all offsets deleted: begin == end > 0");

        // Auto mode cannot derive a retained timestamp boundary from an empty expired partition.
        RunResult auto = runVerifier(topic, null, null, "5");
        assertEquals(1, auto.exitCode, auto.output);
        assertExactReportBlock(auto.output, topic, 1, 0, 1, 0, 0, 0, 0, false);
        assertTrue(auto.output.contains("Verdict                 : INCONCLUSIVE"), auto.output);
        assertTrue(auto.output.contains("Inconclusive reason"), auto.output);

        // Explicit --since supplies the cutoff directly; events published before it are outside it.
        ExpectedOutboxEvent row = new ExpectedEventRepository(dataSource).findDetailedAll().get(0);
        Instant sinceAfterE1 = row.lastPublishedAt().plusSeconds(60).plusSeconds(30);

        RunResult explicit = runVerifier(topic, null, sinceAfterE1, "5");
        assertEquals(0, explicit.exitCode, explicit.output);
        assertExactReportBlock(explicit.output, topic, 0, 0, 0, 0, 0, 0, 1, true);

        // Explicit --since with a cutoff before E1 expects E1 and therefore reports it missing.
        Instant sinceBeforeE1 = row.lastPublishedAt().minusSeconds(60);
        RunResult explicitMissing = runVerifier(topic, null, sinceBeforeE1, "5");
        assertEquals(1, explicitMissing.exitCode, explicitMissing.output);
        assertExactReportBlock(explicitMissing.output, topic, 1, 0, 1, 0, 0, 0, 0, false);

        // Unmatched correlation-id scope still fails with non-zero exit (never false PASS).
        RunResult unmatched = runVerifier(topic, "missing-correlation-xyz", null, "5");
        assertEquals(1, unmatched.exitCode, unmatched.output);
        assertFalse(unmatched.output.contains("RELIABLE                : true"));
        assertEquals("PUBLISHED", e1Status(e1.id()));
    }

    @Test
    void unexpectedKafkaRecordNotInOutboxIsReportedOnRealKafka() throws Exception {
        String topic = newTopic(2);
        OutboxEvent e1 = repository.enqueue("ORDER", "u-agg-1", "ORDER_CREATED", "{\"v\":1}", null);
        assertEquals(1, runRealRelayOnce(topic, 10));

        UUID rogueId = UUID.randomUUID();
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (org.apache.kafka.clients.producer.KafkaProducer<String, String> producer =
                 new org.apache.kafka.clients.producer.KafkaProducer<>(props)) {
            org.apache.kafka.clients.producer.ProducerRecord<String, String> rec =
                new org.apache.kafka.clients.producer.ProducerRecord<>(topic, "ORDER:rogue", "{\"rogue\":true}");
            rec.headers().add("lyapunov-event-id", rogueId.toString().getBytes(StandardCharsets.UTF_8));
            rec.headers().add("lyapunov-aggregate-type", "ORDER".getBytes(StandardCharsets.UTF_8));
            rec.headers().add("lyapunov-aggregate-id", "rogue".getBytes(StandardCharsets.UTF_8));
            rec.headers().add("lyapunov-sequence", "1".getBytes(StandardCharsets.UTF_8));
            producer.send(rec).get(30, TimeUnit.SECONDS);
        }

        RunResult run = runVerifier(topic, null, null, "5");
        assertEquals(1, run.exitCode, run.output);
        assertExactReportBlock(run.output, topic, 1, 2, 0, 0, 0, 1, 0, false);
        assertTrue(run.output.contains(rogueId.toString()));
        assertTrue(e1Status(e1.id()).equals("PUBLISHED"));
    }

    @Test
    void compactedTopicIsInconclusiveInAutoModeBecauseCompactionIsNotTimeBounded() throws Exception {
        String topic = "lyapunov-compact-" + UUID.randomUUID();
        Map<String, String> configs = new HashMap<>();
        configs.put("cleanup.policy", "compact,delete");
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1).configs(configs)))
            .all().get(30, TimeUnit.SECONDS);
        admin.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS);

        OutboxEvent e1 = repository.enqueue("ORDER", "cmp-agg-1", "ORDER_CREATED", "{\"v\":1}", null);
        assertEquals(1, runRealRelayOnce(topic, 10));
        assertEquals("PUBLISHED", e1Status(e1.id()));

        RunResult auto = runVerifier(topic, null, null, "5");
        assertEquals(1, auto.exitCode, auto.output);
        assertTrue(auto.output.contains("Verdict                 : INCONCLUSIVE"), auto.output);
        assertTrue(auto.output.contains("cleanup.policy"), auto.output);

        // Explicit --since disables Kafka log-offset retention inference entirely.
        RunResult explicit = runVerifier(topic, null, Instant.now().minusSeconds(3600), "5");
        assertEquals(0, explicit.exitCode, explicit.output);
        assertTrue(explicit.output.contains("RELIABLE                : true"), explicit.output);
    }

    // --- helpers ---

    private record RunResult(int exitCode, String output) {}

    private static RunResult runVerifier(
        String topic, String correlationId, Instant since, String clockSkewSeconds
    ) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("LYAPUNOV_JDBC_URL", POSTGRES.getJdbcUrl());
        env.put("LYAPUNOV_DB_USER", POSTGRES.getUsername());
        env.put("LYAPUNOV_DB_PASSWORD", POSTGRES.getPassword());
        env.put("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers());
        env.put("LYAPUNOV_KAFKA_TOPIC", topic);
        env.put("LYAPUNOV_VERIFIER_TIMEOUT_SECONDS", "30");
        env.put("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS", clockSkewSeconds);
        if (correlationId != null) {
            env.put("LYAPUNOV_VERIFIER_CORRELATION_ID", correlationId);
        }
        String[] args = since == null
            ? new String[0]
            : new String[]{"--since", since.toString()};

        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            exitCode = ReliabilityVerifier.run(args, env, out, err);
        }
        String combined = outBytes.toString(StandardCharsets.UTF_8)
            + (errBytes.size() > 0 ? "\n[stderr]\n" + errBytes.toString(StandardCharsets.UTF_8) : "");
        return new RunResult(exitCode, combined);
    }

    private static void assertExactReportBlock(
        String output, String topic,
        int expected, int observed, int missing, int duplicates,
        int ordering, int unexpected, int outsideRetention, boolean reliable
    ) {
        String block = String.join("\n",
            "=== LYAPUNOV RELIABILITY REPORT ===",
            "",
            String.format("%-24s: %s", "Mode", "live"),
            String.format("%-24s: %s", "Topic", topic),
            String.format("%-24s: %d", "Expected events", expected),
            String.format("%-24s: %d", "Observed events", observed),
            String.format("%-24s: %d", "Missing", missing),
            String.format("%-24s: %d", "Duplicates", duplicates),
            String.format("%-24s: %d", "Ordering issues", ordering),
            String.format("%-24s: %d", "Unexpected", unexpected),
            String.format("%-24s: %d", "Outside Kafka retention", outsideRetention),
            "",
            String.format("%-24s: %s", "Verification scope", "Retained Kafka history only"),
            "",
            String.format("%-24s: %s", "RELIABLE", Boolean.toString(reliable))
        );
        String normalized = output.replace("\r\n", "\n");
        assertTrue(normalized.contains(block),
            "Report must contain the exact block.\nExpected block:\n" + block + "\nActual output:\n" + output);
        assertEquals(1, countOccurrences(normalized, "=== LYAPUNOV RELIABILITY REPORT ==="),
            "exactly one report header");
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private static String newTopic(int partitions) throws Exception {
        String name = "lyapunov-verify-" + UUID.randomUUID();
        admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1)))
            .all().get(30, TimeUnit.SECONDS);
        // Ensure leader metadata is visible to AdminClient and producers.
        admin.describeTopics(List.of(name)).allTopicNames().get(30, TimeUnit.SECONDS);
        return name;
    }

    private static Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return props;
    }

    private static int runRealRelayOnce(String topic, int batchSize) throws Exception {
        ChaosController chaos = new ChaosController(Clock.systemUTC());
        KafkaEventPublisher publisher = new KafkaEventPublisher(producerProperties(), topic);
        OutboxRelayWorker worker = new OutboxRelayWorker(
            new JdbcOutboxStore(repository, chaos),
            publisher,
            "it-verifier-relay-" + UUID.randomUUID(),
            batchSize,
            3,
            Duration.ofSeconds(30),
            Duration.ofMillis(50),
            Duration.ofMillis(50),
            Duration.ofSeconds(1)
        );
        try {
            return worker.runOneCycle();
        } finally {
            worker.close();
        }
    }

    private static List<OutboxEvent> enqueueDistinct(String prefix, int count) throws Exception {
        List<OutboxEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int targetPartition = i % 3;
            String aggId = null;
            for (int attempt = 0; attempt < 100_000; attempt++) {
                String candidate = prefix + "-" + i + "-" + attempt + "-" + UUID.randomUUID();
                if (RetentionScopeResolver.partitionFor("ORDER", candidate, 3) == targetPartition) {
                    aggId = candidate;
                    break;
                }
            }
            if (aggId == null) throw new IllegalStateException("no aggregate id for partition " + targetPartition);
            events.add(repository.enqueue("ORDER", aggId, "ORDER_CREATED", "{\"i\":" + i + "}", null));
        }
        return events;
    }

    private static int countMappedTo(List<OutboxEvent> events, int partition, int partitionCount) {
        int count = 0;
        for (OutboxEvent e : events) {
            if (RetentionScopeResolver.partitionFor(e.aggregateType(), e.aggregateId(), partitionCount) == partition) {
                count++;
            }
        }
        if (partitionCount == 3) {
            assertEquals(events.size() / 3, count, "round-robin enqueue distributes evenly across 3 partitions");
        }
        return count;
    }

    private static void assertAllPublished(List<OutboxEvent> events) throws Exception {
        for (OutboxEvent e : events) {
            assertEquals("PUBLISHED", e1Status(e.id()));
        }
    }

    private static String e1Status(UUID id) throws Exception {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT status FROM outbox_events WHERE id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                return rs.getString(1);
            }
        }
    }

    private static List<TopicPartition> topicPartitions(String topic) throws Exception {
        List<TopicPartition> tps = new ArrayList<>();
        var description = admin.describeTopics(List.of(topic)).allTopicNames()
            .get(30, TimeUnit.SECONDS).get(topic);
        description.partitions().forEach(info -> tps.add(new TopicPartition(topic, info.partition())));
        tps.sort((a, b) -> Integer.compare(a.partition(), b.partition()));
        return tps;
    }

    private static Map<Integer, Long> endOffsets(String topic) throws Exception {
        return listOffsets(topic, false);
    }

    private static Map<Integer, Long> beginningOffsets(String topic) throws Exception {
        return listOffsets(topic, true);
    }

    private static Map<Integer, Long> listOffsets(String topic, boolean earliest) throws Exception {
        Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
        for (TopicPartition tp : topicPartitions(topic)) {
            specs.put(tp, earliest ? OffsetSpec.earliest() : OffsetSpec.latest());
        }
        Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> result =
            admin.listOffsets(specs).all().get(30, TimeUnit.SECONDS);
        Map<Integer, Long> byPartition = new TreeMap<>();
        for (var entry : result.entrySet()) {
            byPartition.put(entry.getKey().partition(), entry.getValue().offset());
        }
        return byPartition;
    }

    private static void deleteRecordsBefore(String topic, Map<Integer, Long> beforeOffsets) throws Exception {
        Map<TopicPartition, RecordsToDelete> request = new HashMap<>();
        for (var entry : beforeOffsets.entrySet()) {
            if (entry.getValue() != null && entry.getValue() > 0L) {
                request.put(new TopicPartition(topic, entry.getKey()), RecordsToDelete.beforeOffset(entry.getValue()));
            }
        }
        if (!request.isEmpty()) {
            admin.deleteRecords(request).all().get(30, TimeUnit.SECONDS);
        }
    }

    private static void assertKeyHashMatchesRealPartitions(String topic, int partitionCount) throws Exception {
        List<TopicPartition> tps = topicPartitions(topic);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-hash-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        int checked = 0;
        Set<Integer> partitionsSeen = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            Map<TopicPartition, Long> ends = consumer.endOffsets(tps);
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                boolean done = true;
                for (TopicPartition tp : tps) {
                    if (consumer.position(tp) < ends.get(tp)) {
                        done = false;
                        break;
                    }
                }
                if (done) break;
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    String aggType = header(record, "lyapunov-aggregate-type");
                    String aggId = header(record, "lyapunov-aggregate-id");
                    assertEquals(aggType + ":" + aggId, record.key());
                    assertEquals(
                        RetentionScopeResolver.partitionFor(aggType, aggId, partitionCount),
                        record.partition(),
                        "verifier partition mapping matches real Kafka partition placement"
                    );
                    checked++;
                    partitionsSeen.add(record.partition());
                }
            }
        }
        assertEquals(30, checked, "batch B retained records all checked");
        assertEquals(partitionCount, partitionsSeen.size(), "observed records span all 3 partitions");
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertTrue(header != null, "missing header " + name);
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
