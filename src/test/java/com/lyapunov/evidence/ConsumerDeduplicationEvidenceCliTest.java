package com.lyapunov.evidence;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsumerDeduplicationEvidenceCliTest {

    @Test
    void helpDoesNotRequireInfrastructure() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int code = new ConsumerDeduplicationEvidenceCli().run(
            new String[]{"--help"},
            Map.of(),
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(new ByteArrayOutputStream())
        );
        assertEquals(0, code);
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("ConsumerDeduplicationEvidenceCli"));
    }

    @Test
    void invalidInvocationFailsWithExitCodeTwoBeforeTouchingInfrastructure() {
        ConsumerDeduplicationEvidenceCli cli = new ConsumerDeduplicationEvidenceCli();

        assertEquals(2, runQuietly(cli, new String[]{"unexpected"}));
        assertEquals(2, runQuietly(cli, new String[]{"--bogus-option", "x"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds=-3"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds=abc"}));
        assertEquals(2, runQuietly(cli, new String[]{"--partitions=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--report-name", "  "}));
        assertEquals(2, runQuietly(cli, new String[]{"--topic="}));
        assertEquals(2, runQuietly(cli, new String[]{"--cleanup=maybe"}));
    }

    @Test
    void duplicateDetectionCountRequiresCommittedAtLeastWorkExecutions() {
        assertEquals(0, ConsumerDeduplicationEvidenceCli.duplicateDetections(1, 1));
        assertEquals(1, ConsumerDeduplicationEvidenceCli.duplicateDetections(2, 1));
        assertEquals(3, ConsumerDeduplicationEvidenceCli.duplicateDetections(4, 1));
        assertEquals(0, ConsumerDeduplicationEvidenceCli.duplicateDetections(0, 0));

        assertThrows(IllegalArgumentException.class,
            () -> ConsumerDeduplicationEvidenceCli.duplicateDetections(1, 2));
        assertThrows(IllegalArgumentException.class,
            () -> ConsumerDeduplicationEvidenceCli.duplicateDetections(-1, 0));
        assertThrows(IllegalArgumentException.class,
            () -> ConsumerDeduplicationEvidenceCli.duplicateDetections(1, -1));
    }

    private static int runQuietly(ConsumerDeduplicationEvidenceCli cli, String[] args) {
        return cli.run(
            args,
            Map.of(),
            new PrintStream(new ByteArrayOutputStream()),
            new PrintStream(new ByteArrayOutputStream())
        );
    }
}
