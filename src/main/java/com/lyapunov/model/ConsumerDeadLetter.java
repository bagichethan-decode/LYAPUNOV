package com.lyapunov.model;

import java.time.Instant;
import java.util.Map;

/** A terminally failed Kafka record captured by the transactional inbox consumer. */
public record ConsumerDeadLetter(
    long id,
    String consumerName,
    String topic,
    int partitionId,
    long messageOffset,
    String recordKey,
    String recordValue,
    Map<String, String> recordHeaders,
    String errorType,
    String errorMessage,
    int attempts,
    Status status,
    String resolutionOperator,
    String resolutionReason,
    Instant createdAt,
    Instant lastAttemptAt,
    Instant resolvedAt
) {
    public enum Status {
        OPEN,
        REPLAYED,
        SKIPPED
    }
}
