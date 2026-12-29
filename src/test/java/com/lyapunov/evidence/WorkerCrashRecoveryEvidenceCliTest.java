package com.lyapunov.evidence;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerCrashRecoveryEvidenceCliTest {

    @Test
    void helpDoesNotRequireInfrastructure() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int code = new WorkerCrashRecoveryEvidenceCli().run(
            new String[]{"--help"},
            Map.of(),
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)
        );
        assertEquals(0, code);
        String text = out.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("WorkerCrashRecoveryEvidenceCli"));
        assertTrue(text.contains("destroyForcibly"));
    }

    @Test
    void invalidInvocationFailsWithExitCodeTwoBeforeTouchingInfrastructure() {
        WorkerCrashRecoveryEvidenceCli cli = new WorkerCrashRecoveryEvidenceCli();

        assertEquals(2, runQuietly(cli, new String[]{"unexpected"}));
        assertEquals(2, runQuietly(cli, new String[]{"--bogus", "x"}));
        assertEquals(2, runQuietly(cli, new String[]{"--events"}));
        assertEquals(2, runQuietly(cli, new String[]{"--events=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--events=-5"}));
        assertEquals(2, runQuietly(cli, new String[]{"--events=abc"}));
        // Default minPublishedBeforeKill (5) + minAbandonedClaimed (50) = 55 > 40
        assertEquals(2, runQuietly(cli, new String[]{"--events=40"}));
        assertEquals(2, runQuietly(cli, new String[]{
            "--events=60", "--min-abandoned-claimed=0"
        }));
        assertEquals(2, runQuietly(cli, new String[]{
            "--events=60", "--min-published-before-kill=abc"
        }));
        assertEquals(2, runQuietly(cli, new String[]{
            "--events=100", "--worker-batch-size=10"
        }));
        assertEquals(2, runQuietly(cli, new String[]{"--lease-seconds=1"}));
        assertEquals(2, runQuietly(cli, new String[]{"--lease-seconds=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--lease-seconds=-4"}));
        assertEquals(2, runQuietly(cli, new String[]{"--lease-seconds=xyz"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--timeout-seconds=abc"}));
        assertEquals(2, runQuietly(cli, new String[]{"--partitions=0"}));
        assertEquals(2, runQuietly(cli, new String[]{"--report-name", "   "}));
        assertEquals(2, runQuietly(cli, new String[]{"--topic="}));
        assertEquals(2, runQuietly(cli, new String[]{"--cleanup=maybe"}));
    }

    @Test
    void coherentSmallBatchConfigurationIsAcceptedWithoutTouchingInfrastructureWhenHelpFollows() {
        // Even with small events, if requirements are met only --help triggers exit 0.
        assertEquals(0, runQuietly(new WorkerCrashRecoveryEvidenceCli(), new String[]{
            "--events", "10",
            "--min-published-before-kill", "2",
            "--min-abandoned-claimed", "3",
            "--worker-batch-size", "5",
            "--help"
        }));
        // Incoherent batch sizes fail even with --help because options are validated first.
        assertEquals(2, runQuietly(new WorkerCrashRecoveryEvidenceCli(), new String[]{
            "--events", "10",
            "--min-published-before-kill", "8",
            "--min-abandoned-claimed", "5",
            "--help"
        }));
    }

    @Test
    void prematureReclaimCounterUsesPerEventLeaseExpiryAndTransactionTolerance() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();
        Instant expiryA = Instant.parse("2026-12-29T10:00:08Z");
        Instant expiryB = Instant.parse("2026-12-29T10:00:09Z");

        Map<UUID, Instant> leaseExpiries = Map.of(
            a, expiryA,
            b, expiryB
        );

        // a reclaimed after its lease expiry -> not premature.
        // b reclaimed 50ms before lease expiry (inside 100ms tx-start tolerance) -> not premature.
        assertEquals(0, WorkerCrashRecoveryEvidenceCli.countPrematureReclaims(
            leaseExpiries,
            Map.of(
                a, expiryA.plusMillis(5),
                b, expiryB.minusMillis(50)
            ),
            100
        ));

        // b reclaimed 500ms before its own lease expiry -> premature.
        assertEquals(1, WorkerCrashRecoveryEvidenceCli.countPrematureReclaims(
            leaseExpiries,
            Map.of(
                a, expiryA.plusMillis(5),
                b, expiryB.minusMillis(500)
            ),
            100
        ));

        // Unknown event id indicates a bookkeeping bug and must fail loudly.
        assertThrows(IllegalArgumentException.class, () ->
            WorkerCrashRecoveryEvidenceCli.countPrematureReclaims(
                leaseExpiries,
                Map.of(c, expiryB.plusSeconds(10)),
                100
            ));
        assertThrows(IllegalArgumentException.class, () ->
            WorkerCrashRecoveryEvidenceCli.countPrematureReclaims(leaseExpiries, Map.of(), -1));
    }

    @Test
    void resolvedClasspathIsNonEmptyAndPointsToReadableLocations() {
        String cp = WorkerCrashRecoveryEvidenceCli.resolveClasspath(Map.of());
        assertFalse(cp.isBlank());
        assertTrue(cp.contains("classes") || cp.contains(".jar"));
        // Explicit override wins verbatim.
        assertEquals("a.jar" + java.io.File.pathSeparator + "b.jar",
            WorkerCrashRecoveryEvidenceCli.resolveClasspath(Map.of("classpath", "a.jar" + java.io.File.pathSeparator + "b.jar")));
    }

    private static int runQuietly(WorkerCrashRecoveryEvidenceCli cli, String[] args) {
        return cli.run(
            args,
            Map.of(),
            new PrintStream(new ByteArrayOutputStream()),
            new PrintStream(new ByteArrayOutputStream())
        );
    }
}
