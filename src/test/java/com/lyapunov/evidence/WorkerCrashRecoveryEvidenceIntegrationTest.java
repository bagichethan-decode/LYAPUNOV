package com.lyapunov.evidence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.chaos.ChaosController;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 3 end-to-end tests against real Testcontainers PostgreSQL and Kafka.
 * Workers and consumers run as real OS child JVMs (OutboxRelayWorkerCli and
 * KafkaInboxConsumerCli). Worker A is killed with Process.destroyForcibly()
 * (OS-level hard kill, no JVM shutdown hook) mid-publish while rows are still
 * CLAIMED with unexpired leases.
 */
class WorkerCrashRecoveryEvidenceIntegrationTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");
    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    private static HikariDataSource dataSource;

    @BeforeAll
    static void startContainers() throws Exception {
        POSTGRES.start();
        KAFKA.start();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);
        SchemaBootstrap.apply(dataSource);
    }

    @AfterAll
    static void stopContainers() {
        if (dataSource != null) dataSource.close();
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void resetChaos() {
        ChaosController.global().reset();
    }

    @Test
    void hardKilledWorkerAbandonsUnexpiredClaimsAndRestartedWorkerRecoversAllBusinessEffects()
        throws Exception {

        Path reportDir = Files.createTempDirectory("lyapunov-crash-it");
        String reportName = "crash-it-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> env = infraEnv();

        int chaosRowsBefore = scalarInt("SELECT COUNT(*) FROM chaos_commands");

        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(stdout, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(stderr, true, StandardCharsets.UTF_8)) {
            exitCode = new WorkerCrashRecoveryEvidenceCli().run(
                new String[]{
                    "--events", "160",
                    "--min-published-before-kill", "5",
                    "--min-abandoned-claimed", "40",
                    "--lease-seconds", "6",
                    "--timeout-seconds", "60",
                    "--report-dir", reportDir.toString(),
                    "--report-name", reportName
                },
                env, out, err
            );
        }

        String mdPath = reportDir.resolve(reportName + ".md").toString();
        String reportMd = Files.exists(Path.of(mdPath)) ? Files.readString(Path.of(mdPath)) : "<missing>";
        assertEquals(0, exitCode,
            "stdout:\n" + stdout + "\nstderr:\n" + stderr + "\nreport:\n" + reportMd);

        // Chaos control table must be completely untouched (fault is OS kill, not a DB chaos command).
        assertEquals(chaosRowsBefore, scalarInt("SELECT COUNT(*) FROM chaos_commands"));

        JsonNode root = JSON.readTree(reportDir.resolve(reportName + ".json").toFile());
        assertEquals("worker-crash-recovery", root.get("scenario").asText());
        assertEquals("PASS", root.get("verdict").asText());
        assertTrue(root.get("elapsedMillis").asLong() >= 0);
        for (JsonNode step : root.get("steps")) {
            assertEquals("PASS", step.get("status").asText(), "failed step: " + step);
        }

        JsonNode m = root.get("metrics");
        int batchSize = m.get("batchSize").asInt();
        assertEquals(160, batchSize);

        // Real hard kill evidence.
        assertTrue(m.get("workerAAliveAtKillTrigger").asBoolean());
        assertFalse(m.get("workerAAliveAfterKill").asBoolean());
        assertNotEquals(0, m.get("workerAExitCode").asInt());
        assertTrue(m.get("workerAKillSignalToExitMillis").asLong() >= 0);
        assertEquals("RUNNING", m.get("workerAHeartbeatStatusAfterKill").asText());
        assertTrue(m.get("workerAHeartbeatFrozenAfterKill").asBoolean());
        assertFalse(m.get("workerAInstanceId").asText().isBlank());
        assertNotEquals(m.get("workerAInstanceId").asText(), m.get("workerBInstanceId").asText());

        // Abandoned unexpired claims at kill.
        int publishedBeforeKill = m.get("publishedBeforeKill").asInt();
        int abandonedAtKill = m.get("abandonedClaimedAtKill").asInt();
        assertTrue(publishedBeforeKill >= 5, "publishedBeforeKill=" + publishedBeforeKill);
        assertTrue(abandonedAtKill >= 40, "abandonedAtKill=" + abandonedAtKill);
        assertTrue(publishedBeforeKill + abandonedAtKill <= batchSize);
        assertEquals(abandonedAtKill, m.get("unexpiredLeaseCountAtKill").asInt());
        assertTrue(m.get("minLeaseRemainingAtKillMillis").asLong() > 0);
        assertTrue(m.get("workerADistinctClaimedEvents").asInt() >= publishedBeforeKill + abandonedAtKill);

        // Lease-gated recovery by worker B.
        assertEquals(0, m.get("prematureReclaimCount").asInt());
        assertEquals(abandonedAtKill, m.get("abandonedReclaimedByWorkerB").asInt());
        assertEquals(abandonedAtKill, m.get("abandonedWithNewClaimToken").asInt());
        assertEquals(0, m.get("publishedBeforeKillReclaimedByB").asInt());
        assertEquals(batchSize, m.get("eventHistoryPublishedRowsForBatch").asInt());
        assertEquals(batchSize, m.get("outboxPublishedCount").asInt());
        assertEquals(0, m.get("outboxPendingCount").asInt());
        assertEquals(0, m.get("outboxClaimedCount").asInt());
        assertEquals(0, m.get("outboxOtherStatusCount").asInt());
        assertTrue(m.get("killToFirstReclaimByBMillis").asLong() >= 0);
        assertTrue(m.get("killToAllOutboxPublishedMillis").asLong() >= m.get("killToFirstReclaimByBMillis").asLong() - 500);

        // Independent SQL verification directly from test (not trusting harness metrics alone).
        String batchCorrelationId = m.get("correlationId").asText();
        String workerAId = m.get("workerAId").asText();
        String workerBId = m.get("workerBId").asText();
        String consumerName = m.get("consumerName").asText();

        assertEquals(batchSize, scalarInt(
            "SELECT COUNT(*) FROM outbox_events WHERE correlation_id = '" + batchCorrelationId + "' AND status = 'PUBLISHED'"));
        assertEquals(batchSize, scalarInt(
            "SELECT COUNT(*) FROM event_history WHERE action = 'EVENT_PUBLISHED' AND correlation_id = '" + batchCorrelationId + "'"));
        assertTrue(scalarInt(
            "SELECT COUNT(DISTINCT event_id) FROM event_history WHERE action = 'EVENT_CLAIMED' AND worker_id = '"
                + workerBId + "' AND correlation_id = '" + batchCorrelationId + "'") >= abandonedAtKill);
        assertEquals(batchSize, scalarInt(
            "SELECT COUNT(*) FROM consumer_processed_events WHERE consumer_name = '" + consumerName + "'"));
        assertEquals(batchSize, scalarInt(
            "SELECT COUNT(*) FROM consumer_inbox WHERE consumer_name = '" + consumerName + "' AND processed_at IS NOT NULL"));
        assertEquals(0, scalarInt(
            "SELECT COUNT(*) FROM consumer_dead_letters WHERE consumer_name = '" + consumerName + "'"));
        // Dead worker A's heartbeat row is NOT marked STOPPED (no shutdown hook ran).
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "SELECT status, instance_id FROM worker_heartbeats WHERE worker_id = ?")) {
            ps.setString(1, workerAId);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("RUNNING", rs.getString(1));
                assertEquals(m.get("workerAInstanceId").asText(), rs.getString(2));
            }
        }

        // Consumer-side business effect verification from report metrics.
        assertEquals(batchSize, m.get("consumerBusinessEffectRows").asInt());
        assertEquals(batchSize, m.get("consumerDistinctBusinessEffectEventIds").asInt());
        assertEquals(batchSize, m.get("consumerInboxRows").asInt());
        assertEquals(batchSize, m.get("consumerProcessedInboxRows").asInt());
        assertEquals(0, m.get("consumerDeadLetterRows").asInt());
        assertEquals(m.get("partitions").asInt(), m.get("consumerGroupPartitionsCaughtUp").asInt());

        // Kafka physical copies vs logical effects.
        long physicalKafka = m.get("physicalKafkaRecordsForBatch").asLong();
        assertTrue(physicalKafka >= batchSize);
        assertEquals(batchSize, m.get("kafkaDistinctEventIds").asInt());
        assertEquals(0, m.get("kafkaUnknownEventIdsForCorrelation").asInt());
        assertEquals(physicalKafka - batchSize, m.get("extraPhysicalKafkaCopies").asLong());

        // Phase 1 live verifier cross-check on the same correlation ID.
        assertEquals(batchSize, m.get("verifierExpected").asInt());
        assertEquals(0, m.get("verifierMissing").asInt());
        assertEquals(0, m.get("verifierUnexpected").asInt());
        assertEquals(0, m.get("verifierOrderingIssues").asInt());
        assertEquals(0, m.get("verifierOutsideRetention").asInt());
        assertEquals(m.get("verifierReliable").asBoolean(), m.get("verifierExitCode").asInt() == 0);
        assertEquals(m.get("verifierReliable").asBoolean() ? "PASS" : "FAIL", m.get("verifierVerdict").asText());
        assertEquals(m.get("verifierDuplicates").asInt() == 0, m.get("verifierReliable").asBoolean());

        assertFalse(m.get("cleanupPerformed").asBoolean());
        assertTrue(Files.exists(reportDir.resolve(reportName + "-worker-a.log")));
        assertTrue(Files.exists(reportDir.resolve(reportName + "-worker-b.log")));
        assertTrue(Files.exists(reportDir.resolve(reportName + "-consumer.log")));
    }

    @Test
    void scopedCleanupRemovesOnlyHarnessRowsAndLeavesForeignRowsUntouched() throws Exception {
        Path reportDir = Files.createTempDirectory("lyapunov-crash-cleanup-it");
        String reportName = "crash-cleanup-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> env = infraEnv();

        // Foreign sentinel rows that must survive --cleanup.
        OutboxRepository repository = new OutboxRepository(dataSource);
        String sentinelCorrelation = "sentinel-keep-" + UUID.randomUUID();
        OutboxEvent sentinelOutbox = repository.enqueue(
            "SENTINEL", "sentinel-" + UUID.randomUUID(), "SENTINEL_CREATED",
            "{\"sentinel\":true}", sentinelCorrelation
        );
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "UPDATE outbox_events SET status = 'PUBLISHED' WHERE id = ?")) {
            ps.setObject(1, sentinelOutbox.id());
            ps.executeUpdate();
        }
        String sentinelWorkerId = "sentinel-worker-" + UUID.randomUUID();
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "INSERT INTO worker_heartbeats (worker_id, instance_id, status) VALUES (?, ?, 'STOPPED')")) {
            ps.setString(1, sentinelWorkerId);
            ps.setString(2, UUID.randomUUID().toString());
            ps.executeUpdate();
        }

        int exitCode = new WorkerCrashRecoveryEvidenceCli().run(
            new String[]{
                "--events", "60",
                "--min-published-before-kill", "2",
                "--min-abandoned-claimed", "20",
                "--lease-seconds", "4",
                "--timeout-seconds", "60",
                "--cleanup",
                "--report-dir", reportDir.toString(),
                "--report-name", reportName
            },
            env,
            new PrintStream(new ByteArrayOutputStream()),
            new PrintStream(new ByteArrayOutputStream())
        );
        assertEquals(0, exitCode);

        JsonNode root = JSON.readTree(reportDir.resolve(reportName + ".json").toFile());
        assertEquals("PASS", root.get("verdict").asText());
        assertTrue(root.get("metrics").get("cleanupPerformed").asBoolean());

        String correlation = root.get("metrics").get("correlationId").asText();
        String consumer = root.get("metrics").get("consumerName").asText();
        String workerA = root.get("metrics").get("workerAId").asText();
        String workerB = root.get("metrics").get("workerBId").asText();
        String topic = root.get("metrics").get("topic").asText();
        String groupId = root.get("metrics").get("consumerGroupId").asText();

        assertEquals(0, scalarInt("SELECT COUNT(*) FROM outbox_events WHERE correlation_id = '" + correlation + "'"));
        assertEquals(0, scalarInt("SELECT COUNT(*) FROM event_history WHERE correlation_id = '" + correlation + "'"));
        assertEquals(0, scalarInt("SELECT COUNT(*) FROM consumer_inbox WHERE consumer_name = '" + consumer + "'"));
        assertEquals(0, scalarInt("SELECT COUNT(*) FROM consumer_processed_events WHERE consumer_name = '" + consumer + "'"));
        assertEquals(0, scalarInt("SELECT COUNT(*) FROM consumer_dead_letters WHERE consumer_name = '" + consumer + "'"));
        assertEquals(0, scalarInt("SELECT COUNT(*) FROM worker_heartbeats WHERE worker_id IN ('" + workerA + "', '" + workerB + "')"));

        // Sentinels survive.
        assertEquals(1, scalarInt("SELECT COUNT(*) FROM outbox_events WHERE correlation_id = '" + sentinelCorrelation + "'"));
        assertEquals(1, scalarInt("SELECT COUNT(*) FROM worker_heartbeats WHERE worker_id = '" + sentinelWorkerId + "'"));

        // Per-run topic and consumer group are removed.
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            List<String> topics = new ArrayList<>(admin.listTopics().names().get(15, TimeUnit.SECONDS));
            assertFalse(topics.contains(topic), "per-run topic should be deleted by --cleanup");
            Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> offsets =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS);
            assertTrue(offsets == null || offsets.isEmpty(),
                "consumer group offsets should be removed by --cleanup");
        }

        // Clean sentinels from test DB.
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "DELETE FROM worker_heartbeats WHERE worker_id = ?")) {
            ps.setString(1, sentinelWorkerId);
            ps.executeUpdate();
        }
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("DELETE FROM outbox_events WHERE id = ?")) {
            ps.setObject(1, sentinelOutbox.id());
            ps.executeUpdate();
        }
    }

    private static Map<String, String> infraEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("LYAPUNOV_JDBC_URL", POSTGRES.getJdbcUrl());
        env.put("LYAPUNOV_DB_USER", POSTGRES.getUsername());
        env.put("LYAPUNOV_DB_PASSWORD", POSTGRES.getPassword());
        env.put("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers());
        return env;
    }

    private static int scalarInt(String sql) throws Exception {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getInt(1) : -1;
        }
    }
}
