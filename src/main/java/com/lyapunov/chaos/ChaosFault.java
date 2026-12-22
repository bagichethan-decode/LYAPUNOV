package com.lyapunov.chaos;

import java.util.Locale;

/**
 * Faults that can be injected into a running LYAPUNOV process.
 *
 * <p>These are operational faults, not simulation markers. When a fault is
 * armed, the worker/consumer code path genuinely fails and its normal retry,
 * dead-letter and recovery machinery is exercised.
 */
public enum ChaosFault {
    /** No fault active. */
    NONE,
    /**
     * Publishing fails before {@code producer.send} as if the broker were
     * unavailable. This is an application-level fault hook; the Kafka broker
     * and network remain running.
     */
    BROKER_OUTAGE,
    /** Database calls fail as if PostgreSQL were unavailable. */
    DATABASE_OUTAGE,
    /** The relay worker exits immediately, simulating a killed process. */
    WORKER_CRASH,
    /** The inbox consumer stops polling, simulating a stalled process. */
    CONSUMER_STALL,
    /** Publishing succeeds but is slowed, simulating broker latency. */
    SLOW_PUBLISH,
    /**
     * Kafka acknowledges an event, then the relay exits before PostgreSQL can
     * mark it {@code PUBLISHED}, simulating a crash in the publish window.
     */
    POST_PUBLISH_CRASH,
    /** The same Kafka record is delivered twice to the consumer. */
    DUPLICATE_DELIVERY;

    /**
     * Parses a fault name case-insensitively.
     *
     * @param raw fault name; {@code null} and blank mean {@link #NONE}
     * @return the matching fault
     * @throws IllegalArgumentException when the name is unknown
     */
    public static ChaosFault parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return NONE;
        }

        for (ChaosFault fault : values()) {
            if (fault.name().equalsIgnoreCase(raw.trim())) {
                return fault;
            }
        }

        throw new IllegalArgumentException(
            "Unknown chaos fault: " + raw
        );
    }

    /**
     * Normalised lower-case name used in reports and metrics.
     *
     * @return stable machine-readable name
     */
    public String label() {
        return name().toLowerCase(Locale.ROOT);
    }
}
