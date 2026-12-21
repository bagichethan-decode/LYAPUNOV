package com.lyapunov.evidence;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EvidenceReportTest {

    @Test
    void writesJsonAndMarkdownEvidence(@TempDir Path directory)
        throws IOException {
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        Instant end = start.plusSeconds(12);

        EvidenceReport report = new EvidenceReport(
            "worker-crash-recovery",
            start,
            end,
            EvidenceReport.PASS,
            Map.of("events", 10, "duplicates", 0),
            Map.of("recoverySeconds", 4.5),
            List.of(
                EvidenceStep.passed(
                    "worker-restarted",
                    end,
                    Map.of("attempts", 2),
                    "publishing resumed"
                )
            )
        );

        assertTrue(report.passed());
        assertEquals(12000L, report.elapsed().toMillis());

        List<Path> written = report.write(directory, "evidence-test");
        assertEquals(2, written.size());

        String json = Files.readString(written.get(0));
        String markdown = Files.readString(written.get(1));

        assertTrue(json.contains("\"verdict\" : \"PASS\""));
        assertTrue(json.contains("\"worker-restarted\""));
        assertTrue(json.contains("\"recoverySeconds\" : 4.5"));
        assertTrue(markdown.contains("# Reliability evidence: worker-crash-recovery"));
        assertTrue(markdown.contains("| worker-restarted | PASS"));
        assertFalse(markdown.contains("null"));

        EvidenceStep failed = EvidenceStep.failed(
            "check",
            end,
            Map.of(),
            "broken"
        );
        assertEquals(EvidenceStep.FAIL, failed.status());
    }
}
