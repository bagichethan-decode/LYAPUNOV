package com.lyapunov.metrics;

import java.time.Instant;
import java.util.List;

/**
 * Live operational signals collected from Kafka, PostgreSQL and the local
 * Hikari connection pool. Combined with the durable reliability snapshot and
 * in-process API metrics to form the complete Prometheus exposition.
 */
public record OperationalMetricsSnapshot(
    boolean kafkaAvailable,
    int kafkaBrokersUp,
    List<KafkaLagSample> kafkaLag,
    long kafkaConsumerLagMax,
    long kafkaConsumerLagSum,
    boolean postgresInRecovery,
    List<ReplicationSample> postgresReplication,
    int postgresReplicationClients,
    double postgresReplicationLagSecondsMax,
    int dbPoolActive,
    int dbPoolIdle,
    int dbPoolTotal,
    int dbPoolThreadsAwaiting,
    Instant collectedAt
) {
    public OperationalMetricsSnapshot {
        kafkaLag = List.copyOf(kafkaLag);
        postgresReplication = List.copyOf(postgresReplication);
    }
}
