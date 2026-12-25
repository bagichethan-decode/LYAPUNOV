package com.lyapunov.model;

import java.time.Instant;
import java.util.UUID;

public record OutboxEvent(
    UUID id,
    String aggregateType,
    String aggregateId,
    long sequenceNumber,
    String eventType,
    String payload,
    EventStatus status,
    int retryCount,
    String claimedBy,
    UUID claimToken,
    Instant leaseExpiresAt,
    Instant createdAt,
    Instant updatedAt,
    String correlationId
) {
    public OutboxEvent(
        UUID id,
        String aggregateType,
        String aggregateId,
        long sequenceNumber,
        String eventType,
        String payload,
        EventStatus status,
        int retryCount,
        String claimedBy,
        UUID claimToken,
        Instant leaseExpiresAt,
        Instant createdAt,
        Instant updatedAt
    ) {
        this(id, aggregateType, aggregateId, sequenceNumber, eventType, payload, status,
            retryCount, claimedBy, claimToken, leaseExpiresAt, createdAt, updatedAt, null);
    }
    public enum EventStatus {
        PENDING,
        CLAIMED,
        PUBLISHED,
        DEAD,
        SKIPPED,
        FAILED
    }
}
