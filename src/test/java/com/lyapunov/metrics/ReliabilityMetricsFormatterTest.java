package com.lyapunov.metrics;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReliabilityMetricsFormatterTest {

    @Test
    void rendersRetryDeadLetterLatencyAndRecoveryMetrics() {
        ReliabilityMetricsSnapshot snapshot = new ReliabilityMetricsSnapshot(
            3, 1, 7, 2, 1,
            11, 2, 1, 4,
            5, 6,
            12.345, 3.5, 9.75, 44.25,
            Instant.parse("2026-01-01T00:00:00Z")
        );

        String text = new ReliabilityMetricsFormatter().format(snapshot);

        assertTrue(text.contains("# TYPE lyapunov_outbox_retries_total counter"));
        assertTrue(text.contains("lyapunov_outbox_retries_total 11"));
        assertTrue(text.contains("lyapunov_outbox_retries_due 2"));
        assertTrue(text.contains("lyapunov_outbox_expired_claims 1"));
        assertTrue(text.contains("lyapunov_consumer_dead_letters_total 5"));
        assertTrue(text.contains("lyapunov_consumer_inbox_unprocessed 6"));
        assertTrue(text.contains("not Kafka group lag"));
        assertTrue(text.contains("lyapunov_reliability_dead_letters_total 7"));
        assertTrue(text.contains("lyapunov_reliability_recovery_candidates 3"));
        assertTrue(text.contains("lyapunov_outbox_oldest_pending_age_seconds 12.345"));
        assertTrue(text.contains("lyapunov_worker_last_successful_publish_age_seconds 44.250"));
        assertTrue(text.contains("lyapunov_reliability_snapshot_timestamp_seconds 1767225600.000"));
    }

    @Test
    void rejectsNegativeCounters() {
        ReliabilityMetricsSnapshot snapshot = new ReliabilityMetricsSnapshot(
            -1, 0, 0, 0, 0,
            0, 0, 0, 0,
            0, 0,
            0, 0, 0, 0,
            Instant.EPOCH
        );

        assertThrows(
            IllegalArgumentException.class,
            () -> new ReliabilityMetricsFormatter().format(snapshot)
        );
    }
}
