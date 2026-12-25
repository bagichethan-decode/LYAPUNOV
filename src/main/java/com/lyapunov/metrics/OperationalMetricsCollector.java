package com.lyapunov.metrics;

import com.lyapunov.kafka.KafkaClientConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Collects live operational signals (Kafka lag/broker health, DB pool
 * saturation, PostgreSQL replication) for Prometheus export. Collection is
 * best-effort per subsystem: failures are logged and reflected as unavailable
 * signals rather than failing the whole snapshot.
 */
public final class OperationalMetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(OperationalMetricsCollector.class);

    private final DataSource dataSource;
    private final String kafkaBootstrapServers;
    private final String kafkaConsumerGroup;
    private final String kafkaTopic;
    private final Duration kafkaTimeout;

    public OperationalMetricsCollector(
        DataSource dataSource,
        String kafkaBootstrapServers,
        String kafkaConsumerGroup,
        String kafkaTopic
    ) {
        this(dataSource, kafkaBootstrapServers, kafkaConsumerGroup, kafkaTopic, Duration.ofSeconds(5));
    }

    public OperationalMetricsCollector(
        DataSource dataSource,
        String kafkaBootstrapServers,
        String kafkaConsumerGroup,
        String kafkaTopic,
        Duration kafkaTimeout
    ) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.kafkaBootstrapServers = blankToNull(kafkaBootstrapServers);
        this.kafkaConsumerGroup = kafkaConsumerGroup == null || kafkaConsumerGroup.isBlank()
            ? "lyapunov-consumer" : kafkaConsumerGroup.trim();
        this.kafkaTopic = kafkaTopic == null || kafkaTopic.isBlank()
            ? "lyapunov.events" : kafkaTopic.trim();
        this.kafkaTimeout = kafkaTimeout == null ? Duration.ofSeconds(5) : kafkaTimeout;
    }

    public OperationalMetricsSnapshot collect() {
        PoolSample pool = collectPool();
        ReplicationState replication = collectReplication();
        KafkaState kafka = collectKafka();

        return new OperationalMetricsSnapshot(
            kafka.available,
            kafka.brokersUp,
            kafka.lag,
            kafka.lagMax,
            kafka.lagSum,
            replication.inRecovery,
            replication.samples,
            replication.samples.size(),
            replication.maxLagSeconds,
            pool.active,
            pool.idle,
            pool.total,
            pool.awaiting,
            Instant.now()
        );
    }

    private PoolSample collectPool() {
        if (!(dataSource instanceof HikariDataSource hikari)) {
            return new PoolSample(0, 0, 0, 0);
        }
        try {
            HikariPoolMXBean mx = hikari.getHikariPoolMXBean();
            if (mx == null) {
                return new PoolSample(0, hikari.getMaximumPoolSize(), 0, 0);
            }
            return new PoolSample(
                mx.getActiveConnections(),
                mx.getIdleConnections(),
                mx.getTotalConnections(),
                mx.getThreadsAwaitingConnection()
            );
        } catch (RuntimeException e) {
            log.warn("Could not collect Hikari pool metrics: {}", e.toString());
            return new PoolSample(0, 0, 0, 0);
        }
    }

    private ReplicationState collectReplication() {
        boolean inRecovery = false;
        List<ReplicationSample> samples = new ArrayList<>();
        double maxLag = 0.0;
        try (Connection connection = dataSource.getConnection()) {
            try (PreparedStatement s = connection.prepareStatement("SELECT pg_is_in_recovery()");
                 ResultSet rs = s.executeQuery()) {
                if (rs.next()) {
                    inRecovery = rs.getBoolean(1);
                }
            }
            // pg_stat_replication is visible on primary; on replica it may be empty.
            try (PreparedStatement s = connection.prepareStatement(
                     "SELECT application_name, state, "
                         + "COALESCE(EXTRACT(EPOCH FROM GREATEST("
                         + "COALESCE(write_lag, interval '0'), "
                         + "COALESCE(flush_lag, interval '0'), "
                         + "COALESCE(replay_lag, interval '0'))), 0) AS lag_seconds "
                         + "FROM pg_stat_replication");
                 ResultSet rs = s.executeQuery()) {
                while (rs.next()) {
                    ReplicationSample sample = new ReplicationSample(
                        rs.getString("application_name"),
                        rs.getString("state"),
                        rs.getDouble("lag_seconds")
                    );
                    samples.add(sample);
                    if (sample.lagSeconds() > maxLag) {
                        maxLag = sample.lagSeconds();
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Could not collect PostgreSQL replication metrics: {}", e.toString());
        }
        return new ReplicationState(inRecovery, samples, maxLag);
    }

    private KafkaState collectKafka() {
        if (kafkaBootstrapServers == null) {
            return new KafkaState(false, 0, List.of(), 0, 0);
        }

        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) kafkaTimeout.toMillis());
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) kafkaTimeout.toMillis());
        KafkaClientConfig.applySecurity(props);

        try (AdminClient admin = AdminClient.create(props)) {
            int brokers = admin.describeCluster().nodes().get(kafkaTimeout.toMillis(), TimeUnit.MILLISECONDS).size();

            Map<TopicPartition, OffsetAndMetadata> committed = admin
                .listConsumerGroupOffsets(kafkaConsumerGroup)
                .partitionsToOffsetAndMetadata()
                .get(kafkaTimeout.toMillis(), TimeUnit.MILLISECONDS);

            List<KafkaLagSample> samples = new ArrayList<>();
            long max = 0;
            long sum = 0;

            // Only report lag for the configured topic.
            Map<TopicPartition, OffsetSpec> endOffsetRequest = new HashMap<>();
            Map<TopicPartition, Long> committedByPartition = new HashMap<>();
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                TopicPartition tp = entry.getKey();
                if (!kafkaTopic.equals(tp.topic())) {
                    continue;
                }
                endOffsetRequest.put(tp, OffsetSpec.latest());
                committedByPartition.put(tp, entry.getValue() == null ? 0L : entry.getValue().offset());
            }

            if (!endOffsetRequest.isEmpty()) {
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = admin
                    .listOffsets(endOffsetRequest)
                    .all()
                    .get(kafkaTimeout.toMillis(), TimeUnit.MILLISECONDS);
                for (Map.Entry<TopicPartition, Long> entry : committedByPartition.entrySet()) {
                    TopicPartition tp = entry.getKey();
                    long committedOffset = entry.getValue();
                    ListOffsetsResult.ListOffsetsResultInfo end = endOffsets.get(tp);
                    long endOffset = end == null ? committedOffset : end.offset();
                    long lag = Math.max(0, endOffset - committedOffset);
                    samples.add(new KafkaLagSample(kafkaConsumerGroup, tp.topic(), tp.partition(), lag));
                    max = Math.max(max, lag);
                    sum += lag;
                }
            }

            return new KafkaState(true, brokers, samples, max, sum);
        } catch (Exception e) {
            log.warn("Could not collect Kafka metrics from {}: {}", kafkaBootstrapServers, e.toString());
            return new KafkaState(false, 0, List.of(), 0, 0);
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private record PoolSample(int active, int idle, int total, int awaiting) {}
    private record ReplicationState(boolean inRecovery, List<ReplicationSample> samples, double maxLagSeconds) {}
    private record KafkaState(boolean available, int brokersUp, List<KafkaLagSample> lag, long lagMax, long lagSum) {}
}
