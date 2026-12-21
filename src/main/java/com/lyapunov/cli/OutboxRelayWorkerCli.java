package com.lyapunov.cli;

import com.lyapunov.chaos.ChaosControlService;
import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosCrashError;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.config.Env;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.repository.WorkerHeartbeatRepository;
import com.lyapunov.worker.EventPublisher;
import com.lyapunov.worker.JdbcOutboxStore;
import com.lyapunov.worker.KafkaEventPublisher;
import com.lyapunov.worker.OutboxRelayWorker;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

public final class OutboxRelayWorkerCli {

    private OutboxRelayWorkerCli() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            throw new IllegalArgumentException(
                "Usage: OutboxRelayWorkerCli (configured through environment variables)"
            );
        }

        String jdbcUrl = Env.jdbcUrl();
        String dbUser = Env.required("LYAPUNOV_DB_USER");
        String dbPassword = Env.required("LYAPUNOV_DB_PASSWORD");

        String workerId = Env.get("LYAPUNOV_WORKER_ID", "lyapunov-relay");
        String instanceId = UUID.randomUUID().toString();

        int batchSize = Env.positiveInteger(
            "LYAPUNOV_WORKER_BATCH_SIZE", 100
        );
        int maxRetries = Env.positiveInteger(
            "LYAPUNOV_WORKER_MAX_RETRIES", 8
        );

        long leaseSeconds = Env.positiveLong(
            "LYAPUNOV_WORKER_LEASE_SECONDS", 30
        );
        long pollMillis = Env.positiveLong(
            "LYAPUNOV_WORKER_POLL_MILLIS", 500
        );
        long baseRetryMillis = Env.nonNegativeLong(
            "LYAPUNOV_WORKER_BASE_RETRY_DELAY_MILLIS", 1000
        );
        long maxRetrySeconds = Env.nonNegativeLong(
            "LYAPUNOV_WORKER_MAX_RETRY_DELAY_SECONDS", 300
        );
        long heartbeatSeconds = Env.positiveLong(
            "LYAPUNOV_WORKER_HEARTBEAT_SECONDS", 10
        );
        long chaosSyncMillis = Env.positiveLong(
            "LYAPUNOV_CHAOS_SYNC_MILLIS", 1000
        );

        String bootstrapServers = Env.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        );
        String topic = Env.get(
            "LYAPUNOV_KAFKA_TOPIC", "lyapunov.events"
        );

        HikariConfig databaseConfig = new HikariConfig();
        databaseConfig.setJdbcUrl(jdbcUrl);
        databaseConfig.setUsername(dbUser);
        databaseConfig.setPassword(dbPassword);
        databaseConfig.setMaximumPoolSize(5);
        databaseConfig.setPoolName("lyapunov-relay-pool");

        System.out.println("========================================");
        System.out.println("LYAPUNOV OUTBOX RELAY WORKER");
        System.out.println("========================================");
        System.out.println("Worker ID: " + workerId);
        System.out.println("Instance ID: " + instanceId);
        System.out.println("Database: " + jdbcUrl);
        System.out.println("Kafka: " + bootstrapServers);
        System.out.println("Topic: " + topic);
        System.out.println("Batch size: " + batchSize);
        System.out.println("Max retries: " + maxRetries);
        System.out.println("========================================");

        int exitCode = 0;
        try (HikariDataSource dataSource =
                 new HikariDataSource(databaseConfig);
             ChaosControlService chaosControl = new ChaosControlService(
                 dataSource,
                 ChaosController.global(),
                 Duration.ofMillis(chaosSyncMillis)
             )) {

            chaosControl.start();

            com.lyapunov.schema.SchemaBootstrap.apply(dataSource);

            OutboxRepository outboxRepository =
                new OutboxRepository(dataSource);

            WorkerHeartbeatRepository heartbeatRepository =
                new WorkerHeartbeatRepository(dataSource);

            Properties kafkaProperties = new Properties();
            kafkaProperties.put("bootstrap.servers", bootstrapServers);
            kafkaProperties.put("client.id", workerId + "-" + instanceId);
            kafkaProperties.put("acks", "all");
            kafkaProperties.put("enable.idempotence", "true");
            kafkaProperties.put(
                "max.in.flight.requests.per.connection", "5"
            );

            EventPublisher publisher =
                new KafkaEventPublisher(kafkaProperties, topic);

            OutboxRelayWorker worker = new OutboxRelayWorker(
                new JdbcOutboxStore(outboxRepository),
                publisher,
                workerId,
                batchSize,
                maxRetries,
                Duration.ofSeconds(leaseSeconds),
                Duration.ofMillis(pollMillis),
                Duration.ofMillis(baseRetryMillis),
                Duration.ofSeconds(maxRetrySeconds),
                heartbeatRepository,
                instanceId,
                Duration.ofSeconds(heartbeatSeconds)
            );

            // A crash fault exits this OS process so restart/recovery is
            // observable by an external harness, not just an in-process flag.
            // Mark the heartbeat STOPPED first so observers can distinguish a
            // deliberate injected crash from a silent host failure.
            Thread crashWatchdog = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        if (ChaosController.global().inject(
                            ChaosFault.WORKER_CRASH
                        )) {
                            System.out.println(
                                "Chaos worker crash injected; exiting with 70"
                            );
                            try {
                                worker.close();
                            } catch (Exception failure) {
                                System.err.println(
                                    "Chaos worker shutdown failed: " + failure
                                );
                            }
                            System.exit(70);
                        }
                        Thread.sleep(100);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, "lyapunov-chaos-crash");
            crashWatchdog.setDaemon(true);
            crashWatchdog.start();

            Thread runner = Thread.currentThread();

            Thread shutdownHook = new Thread(() -> {
                System.out.println(
                    "\nShutdown requested. Stopping relay worker..."
                );
                worker.stop();
                runner.interrupt();
            }, "lyapunov-relay-shutdown");

            Runtime.getRuntime().addShutdownHook(shutdownHook);

            try {
                System.out.println("Relay worker started. Press Ctrl+C to stop.");
                worker.run();
            } catch (ChaosCrashError crash) {
                // The worker's own finally block has already marked the
                // heartbeat STOPPED. Exit with the same code as a deliberate
                // WORKER_CRASH so an external harness can observe the kill.
                exitCode = 70;
                System.out.println(
                    "Chaos " + crash.fault().label()
                        + " injected; exiting with 70"
                );
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                    // JVM shutdown already in progress.
                }

                worker.close();
                System.out.println("Relay worker stopped.");
            }
        }
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }
}