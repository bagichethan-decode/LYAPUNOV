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
        assertTrue(markdown.contains("| Step | Status | At | Details | Note |"));
        assertTrue(markdown.contains(
            "| worker-restarted | PASS | " + end + " | attempts=2 | publishing resumed |"
        ));
        assertFalse(markdown.contains("null"));

        EvidenceStep failed = EvidenceStep.failed(
            "check",
            end,
            Map.of(),
            "broken"
        );
        assertEquals(EvidenceStep.FAIL, failed.status());
    }

    @Test
    void markdownNotesStayInsideFiveColumnRows() {
        Instant at = Instant.parse("2026-01-01T00:00:00Z");
        EvidenceReport report = new EvidenceReport(
            "table-shape",
            at,
            at.plusSeconds(1),
            EvidenceReport.PASS,
            Map.of(),
            Map.of(),
            List.of(
                EvidenceStep.passed(
                    "with-note",
                    at,
                    Map.of("k", "v|1"),
                    "line one\nline two | with pipe"
                ),
                EvidenceStep.info("without-note", at, Map.of(), "")
            )
        );

        String markdown = report.toMarkdown();
        String[] section = markdown.split("## Observed steps\\n\\n")[1].split("\\n");
        assertEquals("| Step | Status | At | Details | Note |", section[0]);
        assertEquals("| --- | --- | --- | --- | --- |", section[1]);
        assertEquals(
            "| with-note | PASS | " + at + " | k=v\\|1 | line one line two \\| with pipe |",
            section[2]
        );
        assertEquals("| without-note | INFO | " + at + " |  |  |", section[3]);

        for (int i = 0; i < 4; i++) {
            long unescapedPipes = section[i].replace("\\|", "").chars().filter(c -> c == '|').count();
            assertEquals(6L, unescapedPipes, "row must have exactly 5 columns: " + section[i]);
        }
    }
}
