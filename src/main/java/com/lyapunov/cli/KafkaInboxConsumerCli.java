package com.lyapunov.cli;

import com.lyapunov.chaos.ChaosControlService;
import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.config.Env;
import com.lyapunov.inbox.JdbcInboxProcessor;
import com.lyapunov.inbox.JdbcKafkaInboxWork;
import com.lyapunov.inbox.KafkaInboxConsumer;
import com.lyapunov.inbox.KafkaInboxWork;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Long-running Kafka consumer process backed by the PostgreSQL transactional inbox.
 *
 * <p>Configured through environment variables:
 * <ul>
 *   <li>{@code LYAPUNOV_JDBC_URL} (fallback {@code LYAPUNOV_DB_URL})</li>
 *   <li>{@code LYAPUNOV_DB_USER}, {@code LYAPUNOV_DB_PASSWORD}</li>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} (default {@code localhost:9092})</li>
 *   <li>{@code LYAPUNOV_KAFKA_TOPIC} (default {@code lyapunov.events})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_GROUP_ID} (default {@code lyapunov-consumer})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_NAME} (default {@code lyapunov-consumer})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_POLL_TIMEOUT_MS} (default {@code 1000})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_FAILURE_BACKOFF_MS} (default {@code 1000})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS} (default {@code 5})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_MAX_POLL_RECORDS} (default {@code 100})</li>
 *   <li>{@code LYAPUNOV_CONSUMER_MAX_POLL_INTERVAL_MS} (default {@code 300000})</li>
 * </ul>
 */
public final class KafkaInboxConsumerCli {

    private static final Logger log = LoggerFactory.getLogger(KafkaInboxConsumerCli.class);

    private KafkaInboxConsumerCli() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            throw new IllegalArgumentException(
                "Usage: KafkaInboxConsumerCli (configured through environment variables)"
            );
        }

        String jdbcUrl = Env.jdbcUrl();
        String dbUser = Env.required("LYAPUNOV_DB_USER");
        String dbPassword = Env.required("LYAPUNOV_DB_PASSWORD");

        String bootstrapServers = Env.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        );
        String topic = Env.get("LYAPUNOV_KAFKA_TOPIC", "lyapunov.events");
        String groupId = Env.get("LYAPUNOV_CONSUMER_GROUP_ID", "lyapunov-consumer");
        String consumerName = Env.get("LYAPUNOV_CONSUMER_NAME", "lyapunov-consumer");
        long pollTimeoutMillis = Env.positiveLong(
            "LYAPUNOV_CONSUMER_POLL_TIMEOUT_MS", 1000
        );
        long failureBackoffMillis = Env.nonNegativeLong(
            "LYAPUNOV_CONSUMER_FAILURE_BACKOFF_MS", 1000
        );
        int maxBusinessAttempts = Env.positiveInteger(
            "LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS",
            KafkaInboxConsumer.DEFAULT_MAX_BUSINESS_ATTEMPTS
        );
        int maxPollRecords = Env.positiveInteger(
            "LYAPUNOV_CONSUMER_MAX_POLL_RECORDS", 100
        );
        long maxPollIntervalMillis = Env.positiveLong(
            "LYAPUNOV_CONSUMER_MAX_POLL_INTERVAL_MS", 300000
        );
        if (maxPollIntervalMillis > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                "LYAPUNOV_CONSUMER_MAX_POLL_INTERVAL_MS must not exceed "
                    + Integer.MAX_VALUE
            );
        }
        long chaosSyncMillis = Env.positiveLong(
            "LYAPUNOV_CHAOS_SYNC_MILLIS", 1000
        );

        HikariConfig databaseConfig = new HikariConfig();
        databaseConfig.setJdbcUrl(jdbcUrl);
        databaseConfig.setUsername(dbUser);
        databaseConfig.setPassword(dbPassword);
        databaseConfig.setMaximumPoolSize(5);
        databaseConfig.setPoolName("lyapunov-consumer-pool");

        System.out.println("========================================");
        System.out.println("LYAPUNOV KAFKA INBOX CONSUMER");
        System.out.println("========================================");
        System.out.println("Consumer name: " + consumerName);
        System.out.println("Kafka group: " + groupId);
        System.out.println("Database: " + jdbcUrl);
        System.out.println("Kafka: " + bootstrapServers);
        System.out.println("Topic: " + topic);
        System.out.println("Max business attempts: " + maxBusinessAttempts);
        System.out.println("Max poll records: " + maxPollRecords);
        System.out.println("Max poll interval (ms): " + maxPollIntervalMillis);
        System.out.println("========================================");

        try (HikariDataSource dataSource = new HikariDataSource(databaseConfig);
             ChaosControlService chaosControl = new ChaosControlService(
                 dataSource,
                 ChaosController.global(),
                 Duration.ofMillis(chaosSyncMillis)
             )) {

            chaosControl.start();
            SchemaBootstrap.apply(dataSource);

            JdbcInboxProcessor inboxProcessor = new JdbcInboxProcessor(dataSource);
            KafkaInboxWork work = new JdbcKafkaInboxWork(consumerName);

            Properties consumerProperties = new Properties();
            consumerProperties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers
            );
            consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            consumerProperties.put(
                ConsumerConfig.CLIENT_ID_CONFIG,
                consumerName + "-" + UUID.randomUUID()
            );
            consumerProperties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
            );
            consumerProperties.put(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"
            );
            consumerProperties.put(
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords
            );
            consumerProperties.put(
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,
                (int) maxPollIntervalMillis
            );
            com.lyapunov.kafka.KafkaClientConfig.applySecurity(consumerProperties);

            AtomicBoolean running = new AtomicBoolean(true);

            try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
                consumerProperties,
                topic,
                consumerName,
                inboxProcessor,
                work,
                maxBusinessAttempts
            )) {
                Thread shutdownHook = new Thread(() -> {
                    System.out.println(
                        "\nShutdown requested. Stopping inbox consumer..."
                    );
                    running.set(false);
                    consumer.wakeup();
                }, "lyapunov-consumer-shutdown");

                Runtime.getRuntime().addShutdownHook(shutdownHook);

                try {
                    System.out.println("Inbox consumer started. Press Ctrl+C to stop.");

                    while (running.get() && !Thread.currentThread().isInterrupted()) {
                        try {
                            if (ChaosController.global().inject(
                                ChaosFault.CONSUMER_STALL
                            )) {
                                log.warn("Chaos consumer stall injected");
                                Thread.sleep(2000);
                            }

                            int processed = consumer.processAvailable(
                                Duration.ofMillis(pollTimeoutMillis)
                            );
                            if (processed > 0) {
                                log.info(
                                    "Processed {} Kafka record(s) for consumer={}",
                                    processed,
                                    consumerName
                                );
                            }
                        } catch (WakeupException shutdownWakeup) {
                            if (!running.get()) {
                                break;
                            }
                            throw shutdownWakeup;
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            break;
                        } catch (Exception cycleFailure) {
                            log.error(
                                "Inbox consumer cycle failed; consumer={}",
                                consumerName,
                                cycleFailure
                            );
                            if (failureBackoffMillis > 0) {
                                try {
                                    Thread.sleep(failureBackoffMillis);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    break;
                                }
                            }
                        }
                    }
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(shutdownHook);
                    } catch (IllegalStateException ignored) {
                        // JVM shutdown already in progress.
                    }
                    System.out.println("Inbox consumer stopped.");
                }
            }
        }
    }
}
