package com.lyapunov.metrics;

/**
 * Committed-offset lag for one Kafka topic partition of a consumer group.
 *
 * @param consumerGroup Kafka consumer group name
 * @param topic Kafka topic name
 * @param partition partition index
 * @param lag end offset minus committed offset, never negative
 */
public record KafkaLagSample(
    String consumerGroup,
    String topic,
    int partition,
    long lag
) {
    public KafkaLagSample {
        if (consumerGroup == null || consumerGroup.isBlank()) {
            throw new IllegalArgumentException("consumerGroup must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0 || lag < 0) {
            throw new IllegalArgumentException("partition and lag must be non-negative");
        }
    }
}
