package com.lyapunov.evidence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.chaos.ChaosController;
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
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the complete Phase 2 consumer deduplication experiment against real
 * Testcontainers PostgreSQL and Kafka brokers and verifies the persisted
 * machine-readable evidence report.
 */
class ConsumerDeduplicationEvidenceIntegrationTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");
    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    @BeforeAll
    static void startContainers() {
        POSTGRES.start();
        KAFKA.start();
    }

    @AfterAll
    static void stopContainers() {
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void resetChaos() {
        ChaosController.global().reset();
    }

    @Test
    void realConsumerAbsorbsPhysicalRedeliveryAndOffsetReplayIntoOneBusinessEffect() throws Exception {
        Path reportDir = Files.createTempDirectory("lyapunov-dedup-evidence-test");
        String reportName = "consumer-dedup-it-" + UUID.randomUUID().toString().substring(0, 8);

        Map<String, String> env = new HashMap<>();
        env.put("LYAPUNOV_JDBC_URL", POSTGRES.getJdbcUrl());
        env.put("LYAPUNOV_DB_USER", POSTGRES.getUsername());
        env.put("LYAPUNOV_DB_PASSWORD", POSTGRES.getPassword());
        env.put("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers());

        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(stdout, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(stderr, true, StandardCharsets.UTF_8)) {
            exitCode = new ConsumerDeduplicationEvidenceCli().run(
                new String[]{
                    "--report-dir", reportDir.toString(),
                    "--report-name", reportName,
                    "--timeout-seconds", "60"
                },
                env,
                out,
                err
            );
        }

        String reportText = Files.readString(reportDir.resolve(reportName + ".md"), StandardCharsets.UTF_8);
        assertEquals(0, exitCode, "stdout:\n" + stdout + "\nstderr:\n" + stderr + "\nreport:\n" + reportText);

        Path jsonPath = reportDir.resolve(reportName + ".json");
        assertTrue(Files.exists(jsonPath), "JSON evidence report must exist");
        JsonNode root = JSON.readTree(jsonPath.toFile());

        assertEquals("consumer-inbox-deduplication", root.get("scenario").asText());
        assertEquals("PASS", root.get("verdict").asText());
        assertTrue(root.get("elapsedMillis").asLong() >= 0);

        for (JsonNode step : root.get("steps")) {
            assertEquals("PASS", step.get("status").asText(), "step failed: " + step);
        }

        JsonNode m = root.get("metrics");
        assertEquals(2, m.get("kafkaCopiesInTopic").asInt());
        assertEquals(m.get("initialOffset").asLong() + 1, m.get("round1CommittedOffset").asLong());
        assertEquals(1, m.get("round1CommittedRecords").asLong());
        assertEquals(1, m.get("round1WorkExecutions").asLong());
        assertEquals(0, m.get("round1DuplicateDetections").asLong());
        assertEquals(1, m.get("round1InboxRows").asLong());
        assertEquals(1, m.get("round1BusinessEffects").asLong());

        assertEquals(1, m.get("round2CommittedRecords").asLong());
        assertEquals(0, m.get("round2WorkExecutions").asLong());
        assertEquals(1, m.get("round2DuplicateDetections").asLong());
        assertEquals(1, m.get("round2InboxRows").asLong());
        assertEquals(1, m.get("round2BusinessEffects").asLong());
        assertEquals(m.get("initialOffset").asLong() + 2, m.get("round2CommittedOffset").asLong());

        assertEquals(2, m.get("round3CommittedRecords").asLong());
        assertEquals(0, m.get("round3WorkExecutions").asLong());
        assertEquals(2, m.get("round3DuplicateDetections").asLong());
        assertEquals(1, m.get("round3InboxRows").asLong());
        assertEquals(1, m.get("round3BusinessEffects").asLong());
        assertEquals(m.get("initialOffset").asLong() + 2, m.get("round3CommittedOffset").asLong());

        assertEquals(4, m.get("totalTargetEventDeliveries").asLong());
        assertEquals(3, m.get("totalTargetEventDuplicateDetections").asLong());
        assertEquals(1, m.get("totalTargetEventWorkExecutions").asLong());
        assertEquals(1, m.get("inboxRowCount").asLong());
        assertEquals(1, m.get("processedInboxRowCount").asLong());
        assertEquals(1, m.get("businessEffects").asLong());
        assertEquals(0, m.get("deadLetterRows").asLong());
        assertEquals(4, m.get("consumerInstancesStarted").asInt());

        // Negative control: a distinct event ID is NOT suppressed by the inbox.
        assertEquals(1, m.get("controlEventBusinessEffects").asLong());
        assertEquals(1, m.get("targetBusinessEffectsAfterControl").asLong());
        assertEquals(2, m.get("totalConsumerBusinessEffectsAfterControl").asLong());
        assertEquals(2, m.get("workExecutionsIncludingControl").asLong());

        assertFalse(m.get("eventId").asText().isBlank());
        assertFalse(m.get("eventId").asText().equals(m.get("controlEventId").asText()));
        assertTrue(Files.readString(jsonPath, StandardCharsets.UTF_8).contains("at-least-once"));
        assertFalse(m.get("cleanupPerformed").asBoolean());
    }
}
