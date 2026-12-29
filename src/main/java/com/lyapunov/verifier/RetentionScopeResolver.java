package com.lyapunov.verifier;

import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Scopes expected PostgreSQL outbox rows to verifiable Kafka history using
 * per-partition retention boundaries.
 *
 * <p>Rules (never silently drop unverified rows, never report a false PASS):
 * <ul>
 *   <li>Any outbox row whose ID was observed in the scoped Kafka records stays in
 *       the expected set, even if it is old. That way retained duplicates and
 *       ordering regressions of old events are still checked, and observed
 *       records are never falsely reported as {@code Unexpected}.</li>
 *   <li>Unobserved rows that are not {@code PUBLISHED} ({@code PENDING},
 *       {@code CLAIMED}, {@code DEAD}, ...) always stay expected and are counted
 *       {@code Missing}: Kafka retention cannot explain why a record that was
 *       never confirmed published is absent.</li>
 *   <li>Unobserved {@code PUBLISHED} rows are only classified
 *       {@code Outside Kafka retention} when their latest confirmed publish
 *       timestamp ({@code lastPublishedAt}, taken from {@code EVENT_PUBLISHED}
 *       history, never {@code created_at}) is provably older than the retention
 *       frontier of the specific partition that row's Kafka key maps to.</li>
 *   <li>A partition whose {@code beginningOffset} is {@code 0} has never lost its
 *       head to retention, so nothing is classified outside retention for it.</li>
 *   <li>If an unobserved {@code PUBLISHED} row needs a boundary and that boundary
 *       cannot be trusted (missing publish timestamp, partition fully expired
 *       with {@code beginOffset > 0} and no retained timestamp, invalid Kafka
 *       timestamps, or implausibly future timestamps), the resolver reports an
 *       <em>inconclusive</em> outcome and keeps the row expected. It is never
 *       silently excluded or declared reliable.</li>
 * </ul>
 */
public final class RetentionScopeResolver {

    private final Duration clockSkewAllowance;

    public RetentionScopeResolver(Duration clockSkewAllowance) {
        if (clockSkewAllowance == null || clockSkewAllowance.isNegative()) {
            throw new IllegalArgumentException("clockSkewAllowance must be non-negative");
        }
        this.clockSkewAllowance = clockSkewAllowance;
    }

    /**
     * Kafka's default key partitioner for non-null keys ({@code DefaultPartitioner} /
     * {@code BuiltInPartitioner.partitionForKey}):
     * {@code toPositive(murmur2(keyBytes)) % partitionCount}, where key is
     * {@code aggregateType + ":" + aggregateId} in UTF-8 (matching
     * {@code KafkaEventPublisher}).
     */
    public static int partitionFor(String aggregateType, String aggregateId, int partitionCount) {
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be positive");
        }
        String key = aggregateType + ":" + aggregateId;
        int hash = Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8)));
        return hash % partitionCount;
    }

    /**
     * @param rows             expected outbox rows in the verification scope
     * @param observed         observed (correlation-scoped) Kafka events
     * @param partitions       per-partition retention metadata for all topic partitions
     * @param explicitSince    optional explicit cutoff ({@code --since}); when non-null,
     *                         events with {@code lastPublishedAt < explicitSince} are outside
     *                         the requested window and no Kafka timestamp is needed
     * @param now              current clock reference for future-timestamp sanity checks
     */
    public Result resolve(
        List<ExpectedOutboxEvent> rows,
        List<EventVerifier.ObservedEvent> observed,
        List<KafkaEventObserver.PartitionRetention> partitions,
        Instant explicitSince,
        Instant now
    ) {
        Objects.requireNonNull(rows, "rows");
        Objects.requireNonNull(observed, "observed");
        Objects.requireNonNull(partitions, "partitions");
        Objects.requireNonNull(now, "now");

        Map<Integer, KafkaEventObserver.PartitionRetention> byPartition = new HashMap<>();
        int partitionCount = 0;
        for (KafkaEventObserver.PartitionRetention pr : partitions) {
            byPartition.put(pr.partition(), pr);
            partitionCount = Math.max(partitionCount, pr.partition() + 1);
        }

        Set<String> observedIds = new HashSet<>();
        for (EventVerifier.ObservedEvent event : observed) {
            observedIds.add(event.eventId());
        }

        List<EventVerifier.ExpectedEvent> expected = new ArrayList<>();
        List<String> outsideIds = new ArrayList<>();
        Set<String> reasons = new LinkedHashSet<>();

        for (ExpectedOutboxEvent row : rows) {
            if (observedIds.contains(row.eventId())) {
                expected.add(row.toExpectedEvent());
                continue;
            }
            if (!"PUBLISHED".equals(row.status())) {
                // Never confirmed published (or status unknown): retention cannot
                // explain its absence. Keep it expected so it is reported Missing.
                expected.add(row.toExpectedEvent());
                continue;
            }

            if (explicitSince != null) {
                if (row.lastPublishedAt() == null) {
                    reasons.add(reasonMissingPublishTimestamp(row, "explicit --since cutoff"));
                    expected.add(row.toExpectedEvent());
                } else if (row.lastPublishedAt().isBefore(explicitSince)) {
                    outsideIds.add(row.eventId());
                } else {
                    expected.add(row.toExpectedEvent());
                }
                continue;
            }

            if (partitionCount == 0) {
                reasons.add("No Kafka partition metadata available to establish a retention "
                    + "boundary for unobserved event " + row.eventId());
                expected.add(row.toExpectedEvent());
                continue;
            }

            int partition = partitionFor(row.aggregateType(), row.aggregateId(), partitionCount);
            KafkaEventObserver.PartitionRetention pr = byPartition.get(partition);
            if (pr == null) {
                reasons.add("Missing retention metadata for partition " + partition
                    + " (mapped event " + row.eventId() + ")");
                expected.add(row.toExpectedEvent());
                continue;
            }

            if (pr.beginningOffset() == 0L) {
                // Kafka has never truncated this partition's log start, so its
                // absence cannot be explained by Kafka retention.
                expected.add(row.toExpectedEvent());
                continue;
            }

            if (row.lastPublishedAt() == null) {
                reasons.add(reasonMissingPublishTimestamp(row,
                    "partition " + partition + " Kafka retention boundary"));
                expected.add(row.toExpectedEvent());
                continue;
            }

            Long minTimestampMs = pr.minRetainedTimestampMs();
            boolean anchorInvalid = !pr.timestampsValid()
                || minTimestampMs == null
                || minTimestampMs < 0L
                || Instant.ofEpochMilli(minTimestampMs).isAfter(now.plus(clockSkewAllowance));

            if (anchorInvalid) {
                reasons.add("Untrustworthy Kafka retention timestamp boundary on partition "
                    + partition + " (beginOffset=" + pr.beginningOffset()
                    + ", endOffset=" + pr.endOffset()
                    + ", retainedRecords=" + pr.retainedRecordCount()
                    + ", minRetainedTimestampMs=" + minTimestampMs
                    + ", timestampsValid=" + pr.timestampsValid()
                    + "); cannot prove event " + row.eventId() + " outside retention");
                expected.add(row.toExpectedEvent());
                continue;
            }

            Instant boundary = Instant.ofEpochMilli(minTimestampMs);
            // Strict inequality: equality at the boundary is treated as in-window
            // (conservative). The skew allowance covers producer-ack vs broker-append
            // clock skew and timestamp granularity differences.
            if (row.lastPublishedAt().plus(clockSkewAllowance).isBefore(boundary)) {
                outsideIds.add(row.eventId());
            } else {
                expected.add(row.toExpectedEvent());
            }
        }

        return new Result(
            expected,
            outsideIds,
            !reasons.isEmpty(),
            new ArrayList<>(reasons)
        );
    }

    private static String reasonMissingPublishTimestamp(ExpectedOutboxEvent row, String boundaryName) {
        return "Unobserved PUBLISHED row " + row.eventId()
            + " has no EVENT_PUBLISHED history timestamp; cannot compare against "
            + boundaryName;
    }

    public record Result(
        List<EventVerifier.ExpectedEvent> expected,
        List<String> outsideRetentionEventIds,
        boolean boundaryInconclusive,
        List<String> inconclusiveReasons
    ) {
        public Result {
            expected = List.copyOf(expected);
            outsideRetentionEventIds = List.copyOf(outsideRetentionEventIds);
            inconclusiveReasons = List.copyOf(inconclusiveReasons);
        }

        public int outsideRetentionCount() {
            return outsideRetentionEventIds.size();
        }
    }
}
