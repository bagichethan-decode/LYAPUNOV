package com.lyapunov.verifier;

import com.lyapunov.config.Env;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * End-to-end reliability check against a running LYAPUNOV deployment.
 *
 * <p>Expected events are read from PostgreSQL {@code outbox_events}; observed
 * events are consumed from the real Kafka topic and parsed from the
 * {@code lyapunov-*} Kafka headers written by {@code KafkaEventPublisher}.
 *
 * <p>Unlike {@link ExperimentRunner}, nothing here is simulated. Exit code is
 * {@code 0} when the report is reliable and {@code 1} otherwise.
 *
 * <p>Environment variables:
 * <ul>
 *   <li>{@code LYAPUNOV_JDBC_URL} (fallback {@code LYAPUNOV_DB_URL})</li>
 *   <li>{@code LYAPUNOV_DB_USER}, {@code LYAPUNOV_DB_PASSWORD}</li>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} (default {@code localhost:9092})</li>
 *   <li>{@code LYAPUNOV_KAFKA_TOPIC} (default {@code lyapunov.events})</li>
 *   <li>{@code LYAPUNOV_VERIFIER_GROUP_ID} (default unique per run)</li>
 *   <li>{@code LYAPUNOV_VERIFIER_TIMEOUT_SECONDS} (default {@code 30})</li>
 *   <li>{@code LYAPUNOV_VERIFIER_CORRELATION_ID} (optional; scopes both the
 *       outbox query and the {@code lyapunov-correlation-id} Kafka header)</li>
 * </ul>
 */
public class ReliabilityVerifier {

    public static void main(String[] args) throws Exception {

        String jdbcUrl = Env.jdbcUrl();
        String username = Env.required("LYAPUNOV_DB_USER");
        String password = Env.required("LYAPUNOV_DB_PASSWORD");
        String bootstrapServers = Env.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        );
        String topic = Env.get("LYAPUNOV_KAFKA_TOPIC", "lyapunov.events");
        String groupId = Env.get(
                "LYAPUNOV_VERIFIER_GROUP_ID",
                "lyapunov-verifier-" + UUID.randomUUID()
        );
        long timeoutSeconds = Env.positiveLong(
                "LYAPUNOV_VERIFIER_TIMEOUT_SECONDS", 30
        );
        String correlationId = Env.get("LYAPUNOV_VERIFIER_CORRELATION_ID", null);

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        config.setPoolName("lyapunov-verifier-pool");
        config.setConnectionTimeout(5000);

        try (HikariDataSource dataSource = new HikariDataSource(config)) {
            SchemaBootstrap.apply(dataSource);

            System.out.println("=== LYAPUNOV RELIABILITY REPORT ===");
            System.out.println("Mode            : live (PostgreSQL outbox_events vs Kafka headers)");
            System.out.println("Scope           : " + (
                    correlationId == null
                            ? "whole table"
                            : "correlation_id=" + correlationId.trim()
            ));
            System.out.println("Topic           : " + topic);

            ExpectedEventRepository repository =
                    new ExpectedEventRepository(dataSource);

            List<EventVerifier.ExpectedEvent> expected;
            try {
                expected = repository.findByCorrelationId(correlationId);
            } catch (IllegalStateException failure) {
                System.err.println("ERROR           : " + failure.getMessage());
                System.exit(1);
                throw failure;
            }

            List<EventVerifier.ObservedEvent> observed;
            try (KafkaEventObserver observer = new KafkaEventObserver(
                    bootstrapServers,
                    groupId,
                    topic,
                    correlationId
            )) {
                observed = observer.pollToEnd(
                        Duration.ofSeconds(timeoutSeconds)
                );
            }

            ReliabilityReport report =
                    new EventVerifier().verify(expected, observed);

            System.out.println("Expected events : " + report.expectedCount());
            System.out.println("Observed events : " + report.observedCount());
            System.out.println("Missing         : " + report.missingEventIds());
            System.out.println("Duplicates      : " + report.duplicateEventIds());
            System.out.println("Ordering issues : " + report.orderingViolations());
            System.out.println("Unexpected      : " + report.unexpectedEventIds());
            System.out.println("RELIABLE        : " + report.isReliable());

            if (!report.isReliable()) {
                System.exit(1);
            }
        }
    }
}
