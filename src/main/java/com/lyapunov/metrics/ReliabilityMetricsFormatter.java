package com.lyapunov.metrics;

import java.util.Locale;
import java.util.Objects;
import java.util.function.Function;

/**
 * Prometheus text exposition for retry, dead-letter, latency and recovery
 * metrics derived from the durable LYAPUNOV schema.
 */
public final class ReliabilityMetricsFormatter {

    /**
     * @param snapshot metrics to render
     * @return Prometheus text exposition 0.0.4
     */
    public String format(ReliabilityMetricsSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        validateNonNegative(snapshot);

        StringBuilder out = new StringBuilder();

        gauge(out, "lyapunov_outbox_pending",
            "Outbox events waiting for a claim.",
            s -> Long.toString(s.pending()), snapshot);
        gauge(out, "lyapunov_outbox_claimed",
            "Outbox events currently under a worker lease.",
            s -> Long.toString(s.claimed()), snapshot);
        gauge(out, "lyapunov_outbox_published",
            "Outbox events successfully published to Kafka.",
            s -> Long.toString(s.published()), snapshot);
        gauge(out, "lyapunov_outbox_dead_letters",
            "Outbox events escalated to DEAD after exhausting retries.",
            s -> Long.toString(s.deadOutbox()), snapshot);
        gauge(out, "lyapunov_outbox_skipped",
            "Outbox events explicitly skipped by an operator.",
            s -> Long.toString(s.skipped()), snapshot);

        counter(out, "lyapunov_outbox_retries_total",
            "Cumulative publication retries recorded on outbox events.",
            s -> Long.toString(s.retriesTotal()), snapshot);
        gauge(out, "lyapunov_outbox_retries_due",
            "Retryable outbox events whose backoff has elapsed.",
            s -> Long.toString(s.retriesDue()), snapshot);
        gauge(out, "lyapunov_outbox_expired_claims",
            "Claims whose lease expired and can be recovered.",
            s -> Long.toString(s.expiredClaims()), snapshot);
        gauge(out, "lyapunov_outbox_max_retry_count",
            "Highest retry count observed on any outbox event.",
            s -> Long.toString(s.maxRetryCount()), snapshot);

        counter(out, "lyapunov_consumer_dead_letters_total",
            "Consumer-side dead letters recorded in PostgreSQL.",
            s -> Long.toString(s.consumerDeadLetters()), snapshot);
        gauge(out, "lyapunov_consumer_inbox_unprocessed",
            "Database-visible consumer inbox rows not yet processed; not Kafka group lag.",
            s -> Long.toString(s.consumerInboxUnprocessed()), snapshot);
        gauge(out, "lyapunov_reliability_dead_letters_total",
            "All dead letters across relay and consumer.",
            s -> Long.toString(s.deadLettersTotal()), snapshot);
        gauge(out, "lyapunov_reliability_recovery_candidates",
            "Expired claims plus due retries awaiting recovery.",
            s -> Long.toString(s.expiredClaims() + s.retriesDue()), snapshot);

        gauge(out, "lyapunov_outbox_oldest_pending_age_seconds",
            "Age of the oldest pending outbox event.",
            s -> decimal(s.oldestPendingAgeSeconds()), snapshot);
        gauge(out, "lyapunov_outbox_oldest_claimed_age_seconds",
            "Age of the oldest claimed outbox event.",
            s -> decimal(s.oldestClaimedAgeSeconds()), snapshot);
        gauge(out, "lyapunov_outbox_oldest_dead_age_seconds",
            "Age of the oldest dead outbox event.",
            s -> decimal(s.oldestDeadAgeSeconds()), snapshot);
        gauge(out, "lyapunov_worker_last_successful_publish_age_seconds",
            "Age of the most recent successful worker publish.",
            s -> decimal(s.lastSuccessfulPublishAgeSeconds()), snapshot);

        gauge(out, "lyapunov_reliability_snapshot_timestamp_seconds",
            "Database clock when this snapshot was collected.",
            s -> decimal(s.snapshotAt().getEpochSecond()),
            snapshot);

        return out.toString();
    }

    private static void gauge(
        StringBuilder out,
        String name,
        String help,
        Function<ReliabilityMetricsSnapshot, String> value,
        ReliabilityMetricsSnapshot snapshot
    ) {
        family(out, name, help, "gauge", value, snapshot);
    }

    private static void counter(
        StringBuilder out,
        String name,
        String help,
        Function<ReliabilityMetricsSnapshot, String> value,
        ReliabilityMetricsSnapshot snapshot
    ) {
        family(out, name, help, "counter", value, snapshot);
    }

    private static void family(
        StringBuilder out,
        String name,
        String help,
        String type,
        Function<ReliabilityMetricsSnapshot, String> value,
        ReliabilityMetricsSnapshot snapshot
    ) {
        out.append("# HELP ").append(name).append(' ').append(help).append('\n');
        out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        out.append(name).append(' ')
            .append(value.apply(snapshot)).append('\n');
    }

    private static String decimal(double value) {
        return String.format(Locale.ROOT, "%.3f", value);
    }

    private static void validateNonNegative(
        ReliabilityMetricsSnapshot snapshot
    ) {
        long[] counters = {
            snapshot.pending(), snapshot.claimed(), snapshot.published(),
            snapshot.deadOutbox(), snapshot.skipped(), snapshot.retriesTotal(),
            snapshot.retriesDue(), snapshot.expiredClaims(),
            snapshot.maxRetryCount(), snapshot.consumerDeadLetters(),
            snapshot.consumerInboxUnprocessed()
        };
        for (long value : counters) {
            if (value < 0) {
                throw new IllegalArgumentException(
                    "Metric counters must not be negative"
                );
            }
        }

        double[] ages = {
            snapshot.oldestPendingAgeSeconds(),
            snapshot.oldestClaimedAgeSeconds(),
            snapshot.oldestDeadAgeSeconds(),
            snapshot.lastSuccessfulPublishAgeSeconds()
        };
        for (double value : ages) {
            if (value < 0 || Double.isNaN(value)) {
                throw new IllegalArgumentException(
                    "Metric ages must be non-negative numbers"
                );
            }
        }
    }
}
