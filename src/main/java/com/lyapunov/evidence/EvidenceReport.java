package com.lyapunov.evidence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Machine-readable and human-readable evidence for a reliability run.
 *
 * <p>Reports are written as a pair: {@code .json} for automated gates and
 * {@code .md} for reviewers. Every number in the report comes from an
 * observed step; nothing is synthesised.
 */
public final class EvidenceReport {

    /** Verdict for a fully successful run. */
    public static final String PASS = "PASS";
    /** Verdict for a run with at least one failed verification step. */
    public static final String FAIL = "FAIL";

    private static final ObjectMapper JSON = new ObjectMapper();

    private final String scenario;
    private final Instant startedAt;
    private final Instant finishedAt;
    private final String verdict;
    private final Map<String, Object> summary;
    private final Map<String, Object> metrics;
    private final List<EvidenceStep> steps;

    /**
     * Creates a report.
     *
     * @param scenario scenario name
     * @param startedAt run start
     * @param finishedAt run end
     * @param verdict {@link #PASS} or {@link #FAIL}
     * @param summary headline values
     * @param metrics measured metrics
     * @param steps observed steps
     */
    public EvidenceReport(
        String scenario,
        Instant startedAt,
        Instant finishedAt,
        String verdict,
        Map<String, Object> summary,
        Map<String, Object> metrics,
        List<EvidenceStep> steps
    ) {
        this.scenario = requireText(scenario, "scenario");
        this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
        this.finishedAt = Objects.requireNonNull(finishedAt, "finishedAt");
        this.verdict = requireText(verdict, "verdict");
        this.summary = copy(summary);
        this.metrics = copy(metrics);
        this.steps = List.copyOf(Objects.requireNonNull(steps, "steps"));
    }

    /**
     * @return scenario name
     */
    public String scenario() {
        return scenario;
    }

    /**
     * @return verdict string
     */
    public String verdict() {
        return verdict;
    }

    /**
     * @return observed steps
     */
    public List<EvidenceStep> steps() {
        return steps;
    }

    /**
     * @return true when every verification passed
     */
    public boolean passed() {
        return PASS.equals(verdict);
    }

    /**
     * @return elapsed wall-clock time
     */
    public Duration elapsed() {
        return Duration.between(startedAt, finishedAt);
    }

    /**
     * Renders the report as pretty-printed JSON.
     *
     * @return JSON document
     */
    public String toJson() {
        try {
            return JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(toMap());
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException(
                "Unable to serialise evidence report",
                failure
            );
        }
    }

    /**
     * Renders the report as a Markdown evidence card.
     *
     * @return Markdown document
     */
    public String toMarkdown() {
        StringBuilder out = new StringBuilder();
        out.append("# Reliability evidence: ").append(scenario).append('\n');
        out.append('\n');
        out.append("- **Verdict:** ").append(verdict).append('\n');
        out.append("- **Started:** ").append(startedAt).append('\n');
        out.append("- **Finished:** ").append(finishedAt).append('\n');
        out.append("- **Elapsed:** ").append(elapsed()).append('\n');
        out.append('\n');

        appendTable(out, "Summary", summary);
        out.append('\n');
        appendTable(out, "Measured metrics", metrics);

        out.append("\n## Observed steps\n\n");
        out.append("| Step | Status | At | Details |\n");
        out.append("| --- | --- | --- | --- |\n");
        for (EvidenceStep step : steps) {
            out.append("| ")
                .append(cell(step.name()))
                .append(" | ")
                .append(cell(step.status()))
                .append(" | ")
                .append(cell(String.valueOf(step.at())))
                .append(" | ")
                .append(cell(compact(step.details())))
                .append(" |");
            if (!step.note().isBlank()) {
                out.append(' ').append(cell(step.note()));
            }
            out.append('\n');
        }

        return out.toString();
    }

    /**
     * Writes both report formats into a directory.
     *
     * @param directory target directory, created when missing
     * @param baseName filename without extension
     * @return paths of the JSON and Markdown files
     * @throws IOException when a file cannot be written
     */
    public List<Path> write(Path directory, String baseName)
        throws IOException {
        Objects.requireNonNull(directory, "directory must not be null");
        requireText(baseName, "baseName");

        Files.createDirectories(directory);

        Path json = directory.resolve(baseName + ".json");
        Path markdown = directory.resolve(baseName + ".md");

        String jsonContent = toJson() + "\n";
        String markdownContent = toMarkdown();

        // Validate before publishing so a malformed report never appears.
        try {
            JSON.readTree(jsonContent);
        } catch (JsonProcessingException failure) {
            throw new IOException("Generated evidence JSON is invalid", failure);
        }

        writeAtomically(json, jsonContent);
        writeAtomically(markdown, markdownContent);

        return List.of(json, markdown);
    }

    private static void writeAtomically(Path target, String content)
        throws IOException {
        Path temporary = Files.createTempFile(
            target.getParent(),
            "evidence-",
            ".tmp"
        );
        try {
            Files.writeString(temporary, content, StandardCharsets.UTF_8);
            try {
                Files.move(
                    temporary,
                    target,
                    java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING
                );
            } catch (java.nio.file.AtomicMoveNotSupportedException unsupported) {
                Files.move(
                    temporary,
                    target,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING
                );
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private Map<String, Object> toMap() {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("scenario", scenario);
        report.put("verdict", verdict);
        report.put("startedAt", startedAt.toString());
        report.put("finishedAt", finishedAt.toString());
        report.put("elapsedMillis", elapsed().toMillis());
        report.put("summary", summary);
        report.put("metrics", metrics);

        List<Map<String, Object>> stepMaps = new ArrayList<>();
        for (EvidenceStep step : steps) {
            Map<String, Object> stepMap = new LinkedHashMap<>();
            stepMap.put("name", step.name());
            stepMap.put("status", step.status());
            stepMap.put("at", step.at().toString());
            stepMap.put("details", step.details());
            stepMap.put("note", step.note());
            stepMaps.add(stepMap);
        }
        report.put("steps", stepMaps);

        return report;
    }

    private static void appendTable(
        StringBuilder out,
        String title,
        Map<String, Object> values
    ) {
        out.append("## ").append(title).append("\n\n");
        out.append("| Key | Value |\n| --- | --- |\n");
        values.forEach((key, value) -> out.append("| ")
            .append(cell(key))
            .append(" | ")
            .append(cell(String.valueOf(value)))
            .append(" |\n"));
    }

    private static String compact(Map<String, Object> values) {
        StringBuilder out = new StringBuilder();
        values.forEach((key, value) -> {
            if (out.length() > 0) {
                out.append(", ");
            }
            out.append(key).append('=').append(value);
        });
        return out.toString();
    }

    private static String cell(String value) {
        return value.replace("|", "\\|").replace("\n", " ");
    }

    private static Map<String, Object> copy(Map<String, Object> source) {
        return source == null
            ? Map.of()
            : new LinkedHashMap<>(source);
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                field + " must not be blank"
            );
        }
        return value.trim();
    }
}
