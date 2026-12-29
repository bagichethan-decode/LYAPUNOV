package com.lyapunov.verifier;

import java.time.Instant;

/**
 * Outbox row with the lifecycle timestamps needed for retention-aware scoping.
 *
 * <p>{@code createdAt} is the outbox insert time and can precede the actual Kafka
 * publish by an unbounded delay (retries, backlog, worker downtime), so it is
 * never used as a proxy for when the record entered Kafka.
 *
 * <p>{@code lastPublishedAt} is the latest {@code occurred_at} of an
 * {@code EVENT_PUBLISHED} row in {@code event_history} for this event (the
 * transaction that ran after Kafka acknowledged {@code producer.send}), or
 * {@code null} if no publish has been confirmed in history.
 */
public record ExpectedOutboxEvent(
    String eventId,
    String aggregateType,
    String aggregateId,
    long sequenceNumber,
    String status,
    Instant createdAt,
    Instant lastPublishedAt
) {
    public EventVerifier.ExpectedEvent toExpectedEvent() {
        return new EventVerifier.ExpectedEvent(
            eventId, aggregateType, aggregateId, sequenceNumber
        );
    }
}
