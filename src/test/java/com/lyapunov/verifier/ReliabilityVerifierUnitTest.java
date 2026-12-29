package com.lyapunov.verifier;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReliabilityVerifierUnitTest {

    @Test
    void reportBlockMatchesExactLabelsOrderSpacingAndContiguity() {
        ReliabilityReport report = new ReliabilityReport(
            12, 9, List.of("m1", "m2"), List.of("d1"), List.of("ord1"), List.of("u1")
        );

        String formatted = ReliabilityVerifier.formatReport(
            report,
            25,
            List.of("old-1", "old-2"),
            "lyapunov.events",
            "whole table",
            "Kafka per-partition minimum retained timestamp (clock skew 60s)",
            List.of("partition 0: offsets [1, 10), retained=9, minTimestamp=2026-12-01T00:00:00Z"),
            List.of(),
            "FAIL"
        );

        List<String> lines = List.of(formatted.split("\n", -1));
        List<String> expectedBlock = List.of(
            "=== LYAPUNOV RELIABILITY REPORT ===",
            "",
            "Mode                    : live",
            "Topic                   : lyapunov.events",
            "Expected events         : 12",
            "Observed events         : 9",
            "Missing                 : 2",
            "Duplicates              : 1",
            "Ordering issues         : 1",
            "Unexpected              : 1",
            "Outside Kafka retention : 25",
            "",
            "Verification scope      : Retained Kafka history only",
            "",
            "RELIABLE                : false"
        );

        assertEquals(expectedBlock, lines.subList(0, expectedBlock.size()),
            "the required block must be the exact, contiguous prefix of the report");

        String tail = String.join("\n", lines.subList(expectedBlock.size(), lines.size()));
        assertTrue(tail.contains("Verdict                 : FAIL"));
        assertTrue(tail.contains("Scope                   : whole table"));
        assertTrue(tail.contains("m1"));
        assertTrue(tail.contains("old-1"));
        assertFalse(formatted.contains("RELIABLE                : true"));
    }

    @Test
    void reportBlockReliableTrueOnlyForPassVerdict() {
        ReliabilityReport clean = new ReliabilityReport(
            5, 5, List.of(), List.of(), List.of(), List.of()
        );

        String pass = ReliabilityVerifier.formatReport(
            clean, 10, List.of("a"), "t", "whole table", "b", List.of(), List.of(), "PASS"
        );
        assertTrue(pass.startsWith(String.join("\n", List.of(
            "=== LYAPUNOV RELIABILITY REPORT ===",
            "",
            "Mode                    : live",
            "Topic                   : t",
            "Expected events         : 5",
            "Observed events         : 5",
            "Missing                 : 0",
            "Duplicates              : 0",
            "Ordering issues         : 0",
            "Unexpected              : 0",
            "Outside Kafka retention : 10",
            "",
            "Verification scope      : Retained Kafka history only",
            "",
            "RELIABLE                : true"
        ))));
        assertTrue(pass.contains("Verdict                 : PASS"));

        // Even if a caller passes an unreliable report with verdict PASS, reliable must not lie.
        String contradictory = ReliabilityVerifier.formatReport(
            new ReliabilityReport(2, 1, List.of("x"), List.of(), List.of(), List.of()),
            0, List.of(), "t", "whole table", "b", List.of(), List.of(), "PASS"
        );
        assertTrue(contradictory.contains("RELIABLE                : false"));
    }

    @Test
    void verdictIsInconclusiveWhenBoundaryInconclusiveEvenIfReportLooksClean() {
        ReliabilityReport clean = new ReliabilityReport(0, 0, List.of(), List.of(), List.of(), List.of());
        assertEquals("INCONCLUSIVE", ReliabilityVerifier.determineVerdict(true, clean));
        assertEquals("PASS", ReliabilityVerifier.determineVerdict(false, clean));
        assertEquals("FAIL", ReliabilityVerifier.determineVerdict(
            false, new ReliabilityReport(1, 0, List.of("x"), List.of(), List.of(), List.of())
        ));
    }

    @Test
    void parseSincePrecedenceAndValidation() {
        assertNull(ReliabilityVerifier.parseSince(new String[0], Map.of()));
        assertEquals(
            Instant.parse("2026-12-01T00:00:00Z"),
            ReliabilityVerifier.parseSince(
                new String[0], Map.of("LYAPUNOV_VERIFIER_SINCE", "2026-12-01T00:00:00Z")
            )
        );
        assertEquals(
            Instant.parse("2026-12-02T00:00:00Z"),
            ReliabilityVerifier.parseSince(
                new String[]{"--since", "2026-12-02T00:00:00Z"},
                Map.of("LYAPUNOV_VERIFIER_SINCE", "2026-12-01T00:00:00Z")
            )
        );
        assertEquals(
            Instant.parse("2026-12-03T00:00:00Z"),
            ReliabilityVerifier.parseSince(new String[]{"--since=2026-12-03T00:00:00Z"}, Map.of())
        );

        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseSince(new String[]{"--since"}, Map.of()));
        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseSince(new String[]{"--since", "not-a-time"}, Map.of()));
        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseSince(new String[0], Map.of("LYAPUNOV_VERIFIER_SINCE", "yesterday")));
        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseSince(new String[]{"--bogus"}, Map.of()));
    }

    @Test
    void parseClockSkewSupportsFractionalSecondsAndRejectsNegative() {
        assertEquals(Duration.ofSeconds(60), ReliabilityVerifier.parseClockSkew(Map.of()));
        assertEquals(Duration.ofMillis(200),
            ReliabilityVerifier.parseClockSkew(Map.of("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS", "0.2")));
        assertEquals(Duration.ZERO,
            ReliabilityVerifier.parseClockSkew(Map.of("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS", "0")));
        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseClockSkew(Map.of("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS", "-1")));
        assertThrows(IllegalArgumentException.class,
            () -> ReliabilityVerifier.parseClockSkew(Map.of("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS", "abc")));
    }

    @Test
    void runReturnsExitTwoForBadArgumentsBeforeTouchingDatabaseOrKafka() {
        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int code;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            // No DB env vars are set at all — argument validation must happen first.
            code = ReliabilityVerifier.run(new String[]{"--since", "garbage"}, Map.of(), out, err);
        }
        assertEquals(2, code);
        assertFalse(outBytes.toString(StandardCharsets.UTF_8).contains("RELIABLE                : true"));
        assertTrue(errBytes.toString(StandardCharsets.UTF_8).contains("--since"));
    }

    @Test
    void runReturnsExitTwoForInvalidTimeoutEnv() {
        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int code;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            code = ReliabilityVerifier.run(
                new String[0],
                Map.of("LYAPUNOV_VERIFIER_TIMEOUT_SECONDS", "0"),
                out, err
            );
        }
        assertEquals(2, code);
    }
}
