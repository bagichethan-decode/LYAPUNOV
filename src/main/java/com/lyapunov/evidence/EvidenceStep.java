package com.lyapunov.evidence;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One observed step in a reliability experiment.
 *
 * @param name stable step identifier
 * @param status {@code PASS}, {@code FAIL} or {@code INFO}
 * @param at observation timestamp
 * @param details measurements captured for this step
 * @param note human-readable explanation
 */
public record EvidenceStep(
    String name,
    String status,
    Instant at,
    Map<String, Object> details,
    String note
) {
    /** Status for a successfully verified step. */
    public static final String PASS = "PASS";
    /** Status for a failed verification step. */
    public static final String FAIL = "FAIL";
    /** Status for informational observations. */
    public static final String INFO = "INFO";

    /**
     * Canonical constructor with validation and defensive copying.
     *
     * @param name step name
     * @param status step status
     * @param at timestamp
     * @param details measurements
     * @param note explanation
     */
    public EvidenceStep {
        name = requireText(name, "name");
        status = requireText(status, "status");
        note = note == null ? "" : note;
        details = details == null
            ? Map.of()
            : new LinkedHashMap<>(details);
    }

    /**
     * Creates a passing observation.
     *
     * @param name step name
     * @param at timestamp
     * @param details measurements
     * @param note explanation
     * @return evidence step
     */
    public static EvidenceStep passed(
        String name,
        Instant at,
        Map<String, Object> details,
        String note
    ) {
        return new EvidenceStep(name, PASS, at, details, note);
    }

    /**
     * Creates a failing observation.
     *
     * @param name step name
     * @param at timestamp
     * @param details measurements
     * @param note explanation
     * @return evidence step
     */
    public static EvidenceStep failed(
        String name,
        Instant at,
        Map<String, Object> details,
        String note
    ) {
        return new EvidenceStep(name, FAIL, at, details, note);
    }

    /**
     * Creates an informational observation.
     *
     * @param name step name
     * @param at timestamp
     * @param details measurements
     * @param note explanation
     * @return evidence step
     */
    public static EvidenceStep info(
        String name,
        Instant at,
        Map<String, Object> details,
        String note
    ) {
        return new EvidenceStep(name, INFO, at, details, note);
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                field + " must not be blank"
            );
        }
        return Objects.requireNonNull(value).trim();
    }
}
