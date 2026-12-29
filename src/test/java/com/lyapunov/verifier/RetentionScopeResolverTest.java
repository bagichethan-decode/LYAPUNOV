package com.lyapunov.verifier;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetentionScopeResolverTest {

    private static final Duration SKEW = Duration.ofSeconds(5);
    private static final Instant NOW = Instant.parse("2026-12-28T12:00:00Z");

    private final RetentionScopeResolver resolver = new RetentionScopeResolver(SKEW);

    @Test
    void unobservedPublishedEventOlderThanPartitionBoundaryIsOutsideRetentionNotMissing() {
        Instant boundary = NOW.minus(Duration.ofDays(2));
        PartitionList p = partitions(partition(0, 10, 20, 10, boundary));

        ExpectedOutboxEvent old = published("agg-a", 1, boundary.minus(Duration.ofHours(3)));
        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(old), List.of(), p.list, null, NOW
        );

        assertEquals(1, scope.outsideRetentionCount());
        assertEquals(List.of(old.eventId()), scope.outsideRetentionEventIds());
        assertEquals(0, scope.expected().size());
        assertFalse(scope.boundaryInconclusive());

        ReliabilityReport report = new EventVerifier().verify(scope.expected(), List.of());
        assertTrue(report.isReliable(), "old event proven outside retention is not missing");
    }

    @Test
    void equalityAtBoundaryIsConservativelyExpectedNotOutside() {
        Instant boundary = NOW.minus(Duration.ofDays(2));
        // lastPublishedAt + SKEW == boundary exactly
        Instant lastPublished = boundary.minus(SKEW);
        ExpectedOutboxEvent atBoundary = published("agg-a", 1, lastPublished);

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(atBoundary), List.of(),
            partitions(partition(0, 10, 20, 10, boundary)).list,
            null, NOW
        );

        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
        assertFalse(scope.boundaryInconclusive());
        assertEquals(1, scope.expected().size());
    }

    @Test
    void publishedEventInsideRetainedTimeWindowButUnobservedIsMissingNotOutside() {
        // Mirrors the real shared outbox case: 240 events published to other topics during
        // the retained window must NOT be labelled "Outside Kafka retention".
        Instant boundary = NOW.minus(Duration.ofDays(12));
        ExpectedOutboxEvent otherTopicEvent = published(
            "baseline-1", 1, boundary.plus(Duration.ofDays(5))
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(otherTopicEvent), List.of(),
            partitions(partition(0, 1, 62, 61, boundary)).list,
            null, NOW
        );

        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
        ReliabilityReport report = new EventVerifier().verify(scope.expected(), List.of());
        assertEquals(List.of(otherTopicEvent.eventId()), report.missingEventIds());
        assertFalse(report.isReliable());
    }

    @Test
    void pendingClaimedAndDeadRowsAreNeverClassifiedOutsideRetention() {
        Instant boundary = NOW.minus(Duration.ofDays(12));
        List<ExpectedOutboxEvent> rows = List.of(
            row("p1", "PENDING", boundary.minus(Duration.ofDays(20)), null),
            row("c1", "CLAIMED", boundary.minus(Duration.ofDays(20)), null),
            row("d1", "DEAD", boundary.minus(Duration.ofDays(20)), null)
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            rows, List.of(), partitions(partition(0, 100, 110, 10, boundary)).list, null, NOW
        );

        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(3, scope.expected().size());
        assertFalse(scope.boundaryInconclusive());
    }

    @Test
    void observedOldEventRemainsExpectedSoDuplicatesAreStillChecked() {
        Instant boundary = NOW.minus(Duration.ofDays(12));
        ExpectedOutboxEvent old = published("agg-old", 1, boundary.minus(Duration.ofDays(5)));
        List<EventVerifier.ObservedEvent> observed = List.of(
            new EventVerifier.ObservedEvent(old.eventId(), "ORDER", "agg-old", 1),
            new EventVerifier.ObservedEvent(old.eventId(), "ORDER", "agg-old", 1)
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(old), observed, partitions(partition(0, 100, 110, 10, boundary)).list, null, NOW
        );

        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
        ReliabilityReport report = new EventVerifier().verify(scope.expected(), observed);
        assertEquals(List.of(old.eventId()), report.duplicateEventIds());
        assertFalse(report.isReliable());
    }

    @Test
    void publishedRowWithoutPublishHistoryTimestampIsInconclusiveAndNotSilentlyExcluded() {
        Instant boundary = NOW.minus(Duration.ofDays(12));
        ExpectedOutboxEvent noHistory = row(
            "no-hist", "PUBLISHED", boundary.minus(Duration.ofDays(30)), null
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(noHistory), List.of(),
            partitions(partition(0, 100, 110, 10, boundary)).list, null, NOW
        );

        assertTrue(scope.boundaryInconclusive());
        assertEquals(1, scope.inconclusiveReasons().size());
        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size(), "not silently excluded");
    }

    @Test
    void invalidRetainedRecordTimestampMakesBoundaryInconclusiveForUnobservedPublishedRows() {
        PartitionList p = partitions(
            new KafkaEventObserver.PartitionRetention(
                0, 10, 20, 10, 1_700_000_000_000L, null, false
            )
        );
        ExpectedOutboxEvent old = published("agg-a", 1, Instant.ofEpochMilli(1_600_000_000_000L));

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(old), List.of(), p.list, null, NOW
        );

        assertTrue(scope.boundaryInconclusive());
        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
    }

    @Test
    void implausiblyFutureKafkaTimestampCannotSwallowRecentMissingEvents() {
        long futureMs = NOW.plus(Duration.ofDays(3650)).toEpochMilli(); // year +10
        PartitionList p = partitions(
            new KafkaEventObserver.PartitionRetention(
                0, 5, 10, 5, futureMs, futureMs, true
            )
        );
        // Published 10 seconds ago and missing — a poisoned future boundary must not hide it.
        ExpectedOutboxEvent recent = published("agg-a", 1, NOW.minusSeconds(10));

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(recent), List.of(), p.list, null, NOW
        );

        assertTrue(scope.boundaryInconclusive());
        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
    }

    @Test
    void fullyExpiredPartitionWithNonZeroStartAndNoRetainedRecordsIsInconclusiveForMappedRows() {
        // Find an aggregate ID that maps to partition 0 of 1-partition topic (always 0).
        ExpectedOutboxEvent unobs = published("agg-a", 1, NOW.minus(Duration.ofDays(1)));
        KafkaEventObserver.PartitionRetention expired =
            new KafkaEventObserver.PartitionRetention(0, 50, 50, 0, null, null, true);

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(unobs), List.of(), partitions(expired).list, null, NOW
        );

        assertTrue(scope.boundaryInconclusive());
        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
    }

    @Test
    void neverTruncatedEmptyPartitionWithStartZeroCountsUnobservedPublishedAsMissingNotInconclusive() {
        ExpectedOutboxEvent unobs = published("agg-a", 1, NOW.minus(Duration.ofDays(1)));
        KafkaEventObserver.PartitionRetention emptyFromZero =
            new KafkaEventObserver.PartitionRetention(0, 0, 0, 0, null, null, true);

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(unobs), List.of(), partitions(emptyFromZero).list, null, NOW
        );

        assertFalse(scope.boundaryInconclusive(),
            "beginOffset=0 proves nothing was deleted by retention, so Missing is known");
        assertEquals(0, scope.outsideRetentionCount());
        assertEquals(1, scope.expected().size());
    }

    @Test
    void completelyEmptyTopicWithEmptyOutboxIsReliableAndWithPendingRowsIsMissing() {
        KafkaEventObserver.PartitionRetention empty =
            new KafkaEventObserver.PartitionRetention(0, 0, 0, 0, null, null, true);

        RetentionScopeResolver.Result emptyScope = resolver.resolve(
            List.of(), List.of(), partitions(empty).list, null, NOW
        );
        assertFalse(emptyScope.boundaryInconclusive());
        assertTrue(new EventVerifier().verify(emptyScope.expected(), List.of()).isReliable());

        RetentionScopeResolver.Result pendingScope = resolver.resolve(
            List.of(row("p", "PENDING", NOW.minusSeconds(60), null)),
            List.of(), partitions(empty).list, null, NOW
        );
        assertFalse(pendingScope.boundaryInconclusive());
        assertEquals(1, pendingScope.expected().size());
        assertFalse(new EventVerifier().verify(pendingScope.expected(), List.of()).isReliable());
    }

    @Test
    void fullyExpiredUnrelatedPartitionDoesNotForceInconclusiveWhenItsRowsAreObservedOrAbsent() {
        // Two partitions: partition 0 has healthy boundary, partition 1 fully expired.
        // Row maps to partition 0 and is observed -> no boundary needed -> not inconclusive.
        String aggForZero = aggregateMappingTo(0, 2);
        ExpectedOutboxEvent observedRow = published(aggForZero, 1, NOW.minus(Duration.ofDays(30)));
        List<EventVerifier.ObservedEvent> observed = List.of(
            new EventVerifier.ObservedEvent(observedRow.eventId(), "ORDER", aggForZero, 1)
        );
        List<KafkaEventObserver.PartitionRetention> parts = List.of(
            partition(0, 10, 20, 10, NOW.minus(Duration.ofHours(1))),
            new KafkaEventObserver.PartitionRetention(1, 5, 5, 0, null, null, true)
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(observedRow), observed, parts, null, NOW
        );
        assertFalse(scope.boundaryInconclusive());
        assertTrue(new EventVerifier().verify(scope.expected(), observed).isReliable());
    }

    @Test
    void perPartitionBoundariesAreUsedPerPartitionNotGlobalMinOrMax() {
        // 2 partitions with very different retention frontiers.
        String aggP0 = aggregateMappingTo(0, 2);
        String aggP1 = aggregateMappingTo(1, 2);

        Instant p0Boundary = NOW.minus(Duration.ofDays(20)); // p0 retains from 20 days ago
        Instant p1Boundary = NOW.minus(Duration.ofDays(1));  // p1 retains only last day

        // Published 5 days ago: inside p0's retained window, but older than p1's frontier.
        Instant fiveDaysAgo = NOW.minus(Duration.ofDays(5));
        ExpectedOutboxEvent onP0 = published(aggP0, 1, fiveDaysAgo);
        ExpectedOutboxEvent onP1 = published(aggP1, 1, fiveDaysAgo);

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(onP0, onP1), List.of(),
            List.of(
                partition(0, 1, 50, 49, p0Boundary),
                partition(1, 9, 80, 71, p1Boundary)
            ),
            null, NOW
        );

        assertEquals(List.of(onP1.eventId()), scope.outsideRetentionEventIds(),
            "only the row hashed to partition 1 is outside its partition's retention");
        assertEquals(1, scope.expected().size());
        assertEquals(onP0.eventId(), scope.expected().get(0).eventId());
        assertFalse(scope.boundaryInconclusive());
    }

    @Test
    void explicitSinceOverrideUsesGivenCutoffAndBypassesKafkaTimestampAvailability() {
        Instant since = NOW.minus(Duration.ofDays(3));
        ExpectedOutboxEvent beforeSince = published("agg-1", 1, since.minusSeconds(1));
        ExpectedOutboxEvent afterSince = published("agg-2", 1, since.plusSeconds(1));

        // Partition has missing timestamps (would be inconclusive in auto mode).
        List<KafkaEventObserver.PartitionRetention> parts = List.of(
            new KafkaEventObserver.PartitionRetention(0, 50, 50, 0, null, null, false)
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            List.of(beforeSince, afterSince), List.of(), parts, since, NOW
        );

        assertFalse(scope.boundaryInconclusive());
        assertEquals(List.of(beforeSince.eventId()), scope.outsideRetentionEventIds());
        assertEquals(1, scope.expected().size());
        assertEquals(afterSince.eventId(), scope.expected().get(0).eventId());
    }

    @Test
    void preservesDuplicatesMissingUnexpectedAndOrderingChecks() {
        String a = "shared-a";
        Instant recent = NOW.minusSeconds(10);
        ExpectedOutboxEvent e1 = published(a, 1, recent);
        ExpectedOutboxEvent e2 = published(a, 2, recent);
        ExpectedOutboxEvent e3 = published("other-agg", 1, recent);
        List<ExpectedOutboxEvent> rows = List.of(e1, e2, e3);
        UUID rogue = UUID.randomUUID();
        List<EventVerifier.ObservedEvent> observed = List.of(
            new EventVerifier.ObservedEvent(e2.eventId(), "ORDER", a, 2),
            new EventVerifier.ObservedEvent(e2.eventId(), "ORDER", a, 2),
            new EventVerifier.ObservedEvent(e1.eventId(), "ORDER", a, 1),
            new EventVerifier.ObservedEvent(rogue.toString(), "ORDER", "other", 1)
        );

        RetentionScopeResolver.Result scope = resolver.resolve(
            rows, observed, partitions(partition(0, 0, 4, 4, NOW.minus(Duration.ofDays(1)))).list, null, NOW
        );
        ReliabilityReport report = new EventVerifier().verify(scope.expected(), observed);

        assertEquals(List.of(e3.eventId()), report.missingEventIds());
        assertEquals(1, report.duplicateEventIds().size());
        assertEquals(1, report.unexpectedEventIds().size());
        assertEquals(1, report.orderingViolations().size());
        assertFalse(report.isReliable());
    }

    @Test
    void partitionForMatchesKafkaMurmur2Formula() {
        assertEquals(0, RetentionScopeResolver.partitionFor("ORDER", "order-1", 1));
        assertEquals(
            org.apache.kafka.common.utils.Utils.toPositive(
                org.apache.kafka.common.utils.Utils.murmur2("ORDER:order-42".getBytes(java.nio.charset.StandardCharsets.UTF_8))
            ) % 7,
            RetentionScopeResolver.partitionFor("ORDER", "order-42", 7)
        );
        assertThrows(IllegalArgumentException.class,
            () -> RetentionScopeResolver.partitionFor("ORDER", "order-42", 0));
    }

    @Test
    void constructorRejectsNegativeSkew() {
        assertThrows(IllegalArgumentException.class,
            () -> new RetentionScopeResolver(Duration.ofSeconds(-1)));
    }

    // --- helpers ---

    private static String aggregateMappingTo(int partition, int partitionCount) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = "agg-p" + partition + "-" + i;
            if (RetentionScopeResolver.partitionFor("ORDER", candidate, partitionCount) == partition) {
                return candidate;
            }
        }
        throw new IllegalStateException("could not find aggregate for partition " + partition);
    }

    private static ExpectedOutboxEvent published(String aggregateId, long seq, Instant lastPublished) {
        return new ExpectedOutboxEvent(
            UUID.randomUUID().toString(),
            "ORDER",
            aggregateId,
            seq,
            "PUBLISHED",
            lastPublished.minusSeconds(1),
            lastPublished
        );
    }

    private static ExpectedOutboxEvent row(
        String idSeed, String status, Instant createdAt, Instant lastPublished
    ) {
        String id = UUID.nameUUIDFromBytes(idSeed.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        return new ExpectedOutboxEvent(
            id, "ORDER", "agg-" + idSeed, 1, status, createdAt, lastPublished
        );
    }

    private static KafkaEventObserver.PartitionRetention partition(
        int id, long begin, long end, int retainedCount, Instant minTimestamp
    ) {
        return new KafkaEventObserver.PartitionRetention(
            id, begin, end, retainedCount,
            minTimestamp.toEpochMilli(), minTimestamp.toEpochMilli(), true
        );
    }

    private record PartitionList(List<KafkaEventObserver.PartitionRetention> list) {}

    private static PartitionList partitions(KafkaEventObserver.PartitionRetention... items) {
        return new PartitionList(List.of(items));
    }
}
