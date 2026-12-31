package com.lyapunov.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SuiteYamlTest {

    @TempDir
    private Path tempDir;

    private Path writeSuite(String fileName, String content) throws Exception {
        Path file = tempDir.resolve(fileName);
        Files.writeString(file, content, StandardCharsets.UTF_8);
        return file;
    }

    @Test
    void parsesValidSuiteAndNormalizesFault() throws Exception {
        Path file = writeSuite("broker-suite.yaml", """
            name: broker-timeout-smoke
            description: publisher retries recover
            events:
              - aggregateType: ORDER
                aggregateId: order-1
                eventType: ORDER_CREATED
                payload: {"orderId": "order-1", "amount": 1250}
            faults:
              - fault: broker_outage
                durationMillis: 3000
            assertions:
              - no_missing_events
              - max_recovery_ms:20000
            waitTimeoutMillis: 20000
            """);

        SuiteYaml.ParsedSuite parsed = SuiteYaml.parse(file);

        assertEquals("broker-timeout-smoke", parsed.name());
        assertEquals("publisher retries recover", parsed.description());
        ObjectNode definition = parsed.definition();
        assertEquals(1, definition.get("events").size());
        assertEquals("BROKER_OUTAGE", definition.get("faults").get(0).get("fault").asText());
        assertEquals(3000, definition.get("faults").get(0).get("durationMillis").asInt());
        assertEquals(20000, definition.get("waitTimeoutMillis").asInt());
        assertTrue(definition.get("assertions").toString().contains("no_missing_events"));
    }

    @Test
    void defaultsNameFromFileStemAndAssertionsWhenOmitted() throws Exception {
        Path file = writeSuite("my-suite.yaml", """
            events:
              - aggregateType: ORDER
                aggregateId: order-2
                eventType: ORDER_CREATED
                payload: {"orderId": "order-2"}
            """);

        SuiteYaml.ParsedSuite parsed = SuiteYaml.parse(file);

        assertEquals("my-suite", parsed.name());
        assertEquals(0, parsed.definition().get("faults").size());
        assertEquals("no_missing_events",
            parsed.definition().get("assertions").get(0).asText());
        assertEquals("no_duplicate_database_effects",
            parsed.definition().get("assertions").get(1).asText());
    }

    @Test
    void rejectsUnknownTopLevelKey() throws Exception {
        Path file = writeSuite("bad-key.yaml", """
            events:
              - aggregateType: ORDER
                aggregateId: order-3
                eventType: ORDER_CREATED
                payload: {}
            assertation:
              - no_missing_events
            """);

        SuiteYaml.SuiteValidationException failure = assertThrows(
            SuiteYaml.SuiteValidationException.class, () -> SuiteYaml.parse(file));
        assertTrue(failure.getMessage().contains("assertation"), failure.getMessage());
    }

    @Test
    void rejectsUnknownFault() throws Exception {
        Path file = writeSuite("bad-fault.yaml", """
            events:
              - aggregateType: ORDER
                aggregateId: order-4
                eventType: ORDER_CREATED
                payload: {}
            faults:
              - fault: KAFKA_LAG
                durationMillis: 1000
            """);

        SuiteYaml.SuiteValidationException failure = assertThrows(
            SuiteYaml.SuiteValidationException.class, () -> SuiteYaml.parse(file));
        assertTrue(failure.getMessage().contains("KAFKA_LAG"), failure.getMessage());
    }

    @Test
    void rejectsMissingEvents() throws Exception {
        Path file = writeSuite("no-events.yaml", """
            name: empty-suite
            assertions:
              - no_missing_events
            """);

        SuiteYaml.SuiteValidationException failure = assertThrows(
            SuiteYaml.SuiteValidationException.class, () -> SuiteYaml.parse(file));
        assertTrue(failure.getMessage().contains("events"), failure.getMessage());
    }

    @Test
    void rejectsInvalidYaml() throws Exception {
        Path file = writeSuite("broken.yaml", "events: [unclosed\n");

        assertThrows(SuiteYaml.SuiteValidationException.class, () -> SuiteYaml.parse(file));
    }

    @Test
    void rejectsOutOfRangeWaitTimeout() throws Exception {
        Path file = writeSuite("bad-wait.yaml", """
            events:
              - aggregateType: ORDER
                aggregateId: order-5
                eventType: ORDER_CREATED
                payload: {}
            waitTimeoutMillis: 5
            """);

        SuiteYaml.SuiteValidationException failure = assertThrows(
            SuiteYaml.SuiteValidationException.class, () -> SuiteYaml.parse(file));
        assertTrue(failure.getMessage().contains("waitTimeoutMillis"), failure.getMessage());
    }
}
