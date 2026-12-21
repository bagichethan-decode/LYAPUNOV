package com.lyapunov.metrics;

import java.time.Instant;

/**
 * Point-in-time reliability measurements derived from durable state.
 *
 * <p>These metrics deliberately come from PostgreSQL rather than process
 * memory, so they survive worker restarts and describe what actually
 * happened, not what a process believes happened.
 *
 * @param pending outbox events waiting for a claim
 * @param claimed outbox events currently under lease
 * @param published outbox events successfully published
 * @param deadOutbox outbox events escalated to DEAD
 * @param skipped outbox events explicitly skipped
 * @param retriesTotal cumulative publication retries
 * @param retriesDue retryable events whose backoff has elapsed
 * @param expiredClaims claims whose lease expired (recovery candidates)
 * @param maxRetryCount highest retry count observed
 * @param consumerDeadLetters consumer-side dead letters
 * @param consumerInboxUnprocessed database-visible inbox rows not yet processed; not Kafka group lag
 * @param oldestPendingAgeSeconds age of the oldest pending event
 * @param oldestClaimedAgeSeconds age of the oldest claimed event
 * @param oldestDeadAgeSeconds age of the oldest dead outbox event
 * @param lastSuccessfulPublishAgeSeconds age of the newest successful publish
 * @param snapshotAt database clock at collection time
 */
public record ReliabilityMetricsSnapshot(
    long pending,
    long claimed,
    long published,
    long deadOutbox,
    long skipped,
    long retriesTotal,
    long retriesDue,
    long expiredClaims,
    long maxRetryCount,
    long consumerDeadLetters,
    long consumerInboxUnprocessed,
    double oldestPendingAgeSeconds,
    double oldestClaimedAgeSeconds,
    double oldestDeadAgeSeconds,
    double lastSuccessfulPublishAgeSeconds,
    Instant snapshotAt
) {
    /**
     * @return total dead letters across relay and consumer
     */
    public long deadLettersTotal() {
        return deadOutbox + consumerDeadLetters;
    }
}
