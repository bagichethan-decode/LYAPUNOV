package com.lyapunov.evidence;

import com.lyapunov.chaos.ChaosCommand;
import com.lyapunov.chaos.ChaosCommandRepository;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.config.Env;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.verifier.EventVerifier;
import com.lyapunov.verifier.KafkaEventObserver;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Real-process evidence for the Kafka/PostgreSQL publish window.
 *
 * <p>The harness deliberately crashes a relay after Kafka acknowledges a
 * record but before PostgreSQL marks it {@code PUBLISHED}. It then lets the
 * lease expire, restarts the relay, observes the resulting duplicate Kafka
 * delivery, runs the transactional inbox consumer and verifies that only one
 * business projection exists.
 */
public final class PublishWindowEvidenceCli {

    /** Default report directory. */
    public static final String DEFAULT_REPORT_DIR = "reports/evidence";

    /**
     * @param args CLI arguments
     */
    public static void main(String[] args) {
        System.exit(new PublishWindowEvidenceCli().run(args));
    }

    /**
     * Executes the publish-window scenario and writes JSON/Markdown evidence.
     *
     * @param args CLI arguments
     * @return {@code 0} when all steps pass, {@code 1} on failure, {@code 2} on
     *         bad invocation
     */
    public int run(String[] args) {
        final Map<String, String> options;
        try {
            options = parse(args);
        } catch (IllegalArgumentException failure) {
            System.err.println("publish-window-evidence: " + failure.getMessage());
            printUsage();
            return 2;
        }

        if (options.containsKey("help")) {
            printUsage();
            return 0;
        }

        final Config config;
        try {
            config = new Config(options);
        } catch (IllegalArgumentException failure) {
            System.err.println("publish-window-evidence: " + failure.getMessage());
            return 2;
        }

        Path crashWorkerLog = config.reportDir().resolve(
            config.reportName() + "-crash-worker.log"
        );
        Path replayWorkerLog = config.reportDir().resolve(
            config.reportName() + "-replay-worker.log"
        );
        Path consumerLog = config.reportDir().resolve(
            config.reportName() + "-consumer.log"
        );

        try {
            Files.createDirectories(config.reportDir());
            Files.writeString(crashWorkerLog, "", StandardCharsets.UTF_8);
            Files.writeString(replayWorkerLog, "", StandardCharsets.UTF_8);
            Files.writeString(consumerLog, "", StandardCharsets.UTF_8);
        } catch (IOException failure) {
            System.err.println(
                "publish-window-evidence: could not initialise logs: " + failure
            );
            return 1;
        }

        Instant startedAt = Instant.now();
        List<EvidenceStep> steps = new ArrayList<>();
        Map<String, Object> summary = new LinkedHashMap<>();
        Map<String, Object> metrics = new LinkedHashMap<>();
        boolean[] passed = {true};

        HikariDataSource dataSource = null;
        AdminClient admin = null;
        ManagedProcess crashWorker = null;
        ManagedProcess replayWorker = null;
        ManagedProcess consumer = null;
        ChaosCommandRepository commands = null;

        try {
            dataSource = dataSource(config);
            SchemaBootstrap.apply(dataSource);

            admin = adminClient(config);
            admin.createTopics(List.of(
                new NewTopic(config.topic(), 1, (short) 1)
            )).all().get(20, TimeUnit.SECONDS);

            commands = new ChaosCommandRepository(dataSource);
            commands.clear();

            summary.put("scenario", "publish crash window and inbox deduplication");
            summary.put("workerId", config.workerId());
            summary.put("consumerName", config.consumerName());
            summary.put("consumerGroupId", config.groupId());
            summary.put("topic", config.topic());
            summary.put(
                "classpath",
                Path.of(config.classpath()).getFileName().toString()
            );

            OutboxRepository repository = new OutboxRepository(dataSource);
            OutboxEvent event = repository.enqueue(
                "ORDER",
                "publish-window-" + UUID.randomUUID().toString().toLowerCase(Locale.ROOT),
                "CREATED",
                "{\"phase\":\"publish-window\"}"
            );
            String eventId = event.id().toString();

            crashWorker = startWorker(config, crashWorkerLog);
            boolean workerRunning = awaitWorkerStatus(
                dataSource, config.workerId(), "RUNNING", config.startupTimeout()
            );
            record(
                steps, passed, "worker_start", workerRunning,
                Map.of("workerId", config.workerId()),
                "Started a real OutboxRelayWorkerCli process"
            );
            require(workerRunning, "Worker did not become RUNNING");

            ChaosCommand crashCommand = commands.arm(
                ChaosFault.POST_PUBLISH_CRASH,
                config.faultDuration(),
                "publish-window-evidence-cli"
            );
            record(
                steps, passed, "fault_armed_post_publish_crash", true,
                Map.of(
                    "fault", crashCommand.fault().label(),
                    "durationMillis", crashCommand.durationMillis(),
                    "expiresAt", crashCommand.expiresAt().toString()
                ),
                "Armed a fatal fault in the shared PostgreSQL chaos channel"
            );

            Thread.sleep(1000); // allow the worker's chaos sync thread to observe it

            boolean exited = crashWorker.process().waitFor(
                config.startupTimeout().toMillis(), TimeUnit.MILLISECONDS
            );
            int exitCode = exited ? crashWorker.process().exitValue() : -1;
            OutboxState stateAtCrash = eventState(dataSource, event.id());
            boolean heartbeatStopped = awaitWorkerStatus(
                dataSource, config.workerId(), "STOPPED", config.startupTimeout()
            );
            record(
                steps, passed, "crash_before_publication",
                exited && exitCode == 70 && heartbeatStopped
                    && "CLAIMED".equals(stateAtCrash.status())
                    && stateAtCrash.retryCount() == 0,
                Map.of(
                    "processExited", exited,
                    "exitCode", exitCode,
                    "expectedExitCode", 70,
                    "heartbeatStopped", heartbeatStopped,
                    "outboxStatus", stateAtCrash.status(),
                    "retryCount", stateAtCrash.retryCount()
                ),
                "Worker died after the fault; PostgreSQL had not marked the event PUBLISHED"
            );
            require(
                exited && "CLAIMED".equals(stateAtCrash.status()),
                "Crash did not leave the event claimed and unpublished"
            );

            List<EventVerifier.ObservedEvent> accepted;
            try (KafkaEventObserver observer = new KafkaEventObserver(
                config.bootstrapServers(),
                config.groupId() + "-first-accept",
                config.topic()
            )) {
                accepted = observer.poll(1, config.timeout());
            }
            boolean acceptedByKafka = accepted.size() == 1
                && eventId.equals(accepted.getFirst().eventId());
            record(
                steps, passed, "kafka_accepted_before_publication",
                acceptedByKafka,
                Map.of(
                    "observedInKafka", accepted.size(),
                    "eventId", eventId,
                    "outboxStatus", stateAtCrash.status()
                ),
                "Kafka had already acknowledged the record when the worker died"
            );
            require(acceptedByKafka, "Kafka did not acknowledge the first record");

            commands.clear();

            boolean leaseExpired = awaitLeaseExpired(
                dataSource, event.id(), config.timeout()
            );
            record(
                steps, passed, "lease_expired_for_replay", leaseExpired,
                Map.of("eventId", eventId, "leaseExpired", leaseExpired),
                "The abandoned claim became eligible for another worker cycle"
            );
            require(leaseExpired, "Abandoned lease did not expire");

            replayWorker = startWorker(config, replayWorkerLog);
            boolean replayStarted = awaitWorkerStatus(
                dataSource, config.workerId(), "RUNNING", config.startupTimeout()
            );
            boolean replayPublished = awaitPublished(
                dataSource, event.id(), config.timeout()
            );
            record(
                steps, passed, "replay_published",
                replayStarted && replayPublished,
                Map.of(
                    "workerRestarted", replayStarted,
                    "publishedInDatabase", replayPublished,
                    "outboxStatus", eventState(dataSource, event.id()).status()
                ),
                "A fresh worker republished the event after the lease expired"
            );
            require(replayPublished, "Replayed event was not published");

            List<EventVerifier.ObservedEvent> deliveries;
            try (KafkaEventObserver observer = new KafkaEventObserver(
                config.bootstrapServers(),
                config.groupId() + "-duplicate-check",
                config.topic()
            )) {
                deliveries = observer.poll(2, config.timeout());
            }
            boolean duplicateDelivered = deliveries.size() == 2
                && deliveries.stream().allMatch(
                    observed -> eventId.equals(observed.eventId())
                );
            record(
                steps, passed, "duplicate_kafka_delivery",
                duplicateDelivered,
                Map.of(
                    "kafkaCopies", deliveries.size(),
                    "eventId", eventId,
                    "allCopiesHaveSameEventId", duplicateDelivered
                ),
                "Kafka delivered the same event twice because publication was not committed before the crash"
            );
            require(duplicateDelivered, "Expected two Kafka copies of the event");

            consumer = startConsumer(config, consumerLog);
            OffsetCommit commit = awaitConsumerCommittedPastCopies(
                admin, config, deliveries.size(),
                config.timeout(), consumer.process()
            );
            Map<String, Object> commitDetails = new LinkedHashMap<>();
            commitDetails.put("consumerGroupId", config.groupId());
            commitDetails.put("topic", config.topic());
            commitDetails.put("partition", 0);
            commitDetails.put("kafkaCopies", deliveries.size());
            commitDetails.put(
                "expectedCommittedOffset", commit.expectedOffset()
            );
            commitDetails.put("committedOffset", commit.actualOffset());
            if (commit.error() != null) {
                commitDetails.put("error", commit.error());
            }
            record(
                steps, passed, "consumer_committed_both_copies",
                commit.success(), commitDetails,
                "The consumer group committed past both Kafka copies"
            );
            require(
                commit.success(),
                commit.error() == null
                    ? "Consumer group did not commit past both Kafka copies"
                    : commit.error()
            );

            int businessEffects = countBusinessEffects(
                dataSource, config.consumerName(), event.id()
            );
            int processedInboxRows = countProcessedInboxRows(
                dataSource, config.consumerName(), event.id()
            );
            record(
                steps, passed, "single_business_effect",
                businessEffects == 1 && processedInboxRows == 1,
                Map.of(
                    "consumerCommittedBothCopies", true,
                    "committedOffset", commit.actualOffset(),
                    "expectedCommittedOffset", commit.expectedOffset(),
                    "kafkaCopies", deliveries.size(),
                    "businessEffects", businessEffects,
                    "processedInboxRows", processedInboxRows
                ),
                "After committing both Kafka copies, the transactional inbox "
                    + "had applied the event only once"
            );

            metrics.put("eventId", eventId);
            metrics.put("kafkaCopies", deliveries.size());
            metrics.put("expectedCommittedOffset", commit.expectedOffset());
            metrics.put("committedOffset", commit.actualOffset());
            metrics.put("committedPastBothCopies", true);
            metrics.put("businessEffects", businessEffects);
            metrics.put("processedInboxRows", processedInboxRows);
            metrics.put("outboxStatusAtCrash", stateAtCrash.status());
            metrics.put("outboxRetryCountAtCrash", stateAtCrash.retryCount());
            metrics.put("workerCrashExitCode", exitCode);
            metrics.put("heartbeatStopped", heartbeatStopped);
            metrics.put("atLeastOnceObservedCopies", deliveries.size());
            metrics.put(
                "deliveryGuarantee",
                "at-least-once Kafka delivery with transactional inbox deduplication"
            );
            metrics.put("crashWorkerLog", logTail(crashWorkerLog, 8000));
            metrics.put("replayWorkerLog", logTail(replayWorkerLog, 8000));
            metrics.put("consumerLog", logTail(consumerLog, 8000));
        } catch (Exception failure) {
            passed[0] = false;
            record(
                steps, passed, "scenario_error", false,
                Map.of(
                    "type", failure.getClass().getSimpleName(),
                    "message", String.valueOf(failure.getMessage())
                ),
                "The publish-window scenario could not be completed"
            );
            System.err.println("publish-window-evidence: " + failure);
        } finally {
            commandsClearQuietly(commands);
            stopQuietly(consumer);
            stopQuietly(replayWorker);
            stopQuietly(crashWorker);
            markWorkerStoppedQuietly(dataSource, config.workerId());
            closeQuietly(admin);
            closeQuietly(dataSource);
        }

        String verdict = passed[0]
            ? EvidenceReport.PASS
            : EvidenceReport.FAIL;
        EvidenceReport report = new EvidenceReport(
            "publish-window-dedup",
            startedAt,
            Instant.now(),
            verdict,
            summary,
            metrics,
            steps
        );

        try {
            List<Path> written = report.write(
                config.reportDir(), config.reportName()
            );
            System.out.println("Evidence verdict: " + verdict);
            for (Path path : written) {
                System.out.println("Evidence written: " + path);
            }
        } catch (IOException failure) {
            System.err.println(
                "publish-window-evidence: could not write report: " + failure
            );
            return 1;
        }

        return passed[0] ? 0 : 1;
    }

    private static void printUsage() {
        System.out.println("""
            Usage: PublishWindowEvidenceCli [options]

            Options:
              --timeout-seconds N     per-phase verification timeout (default 60)
              --lease-seconds N       outbox lease before replay (default 8)
              --fault-duration-ms N   bounded crash fault duration (default 10000)
              --report-dir PATH       output directory (default reports/evidence)
              --report-name NAME      output basename (default publish-window-dedup)
              --classpath CP          JVM classpath for child processes
              --worker-id ID          logical relay worker id
              --consumer-name NAME    transactional inbox consumer name
              --topic TOPIC           Kafka topic (default generated per run)
              --group-id ID           Kafka verifier group prefix
              --help                  show this help
            """);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String token = args[i];
            if ("-h".equals(token)) {
                values.put("help", "true");
                continue;
            }
            if (!token.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + token);
            }
            String key = token.substring(2);
            if (key.contains("=")) {
                int separator = key.indexOf('=');
                values.put(
                    key.substring(0, separator),
                    key.substring(separator + 1)
                );
                continue;
            }
            if ("help".equals(key)) {
                values.put(key, "true");
                continue;
            }
            if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                throw new IllegalArgumentException("missing value for --" + key);
            }
            values.put(key, args[++i]);
        }
        return values;
    }

    private static HikariDataSource dataSource(Config config) {
        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl(config.jdbcUrl());
        hikari.setUsername(config.dbUser());
        hikari.setPassword(config.dbPassword());
        hikari.setMaximumPoolSize(4);
        hikari.setPoolName("lyapunov-publish-window-evidence-pool");
        return new HikariDataSource(hikari);
    }

    private static AdminClient adminClient(Config config) {
        Properties properties = new Properties();
        properties.put(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            config.bootstrapServers()
        );
        properties.put(
            AdminClientConfig.CLIENT_ID_CONFIG,
            "lyapunov-publish-window-admin-" + UUID.randomUUID()
        );
        return AdminClient.create(properties);
    }

    private static ManagedProcess startWorker(Config config, Path log)
        throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
            javaExecutable(),
            "-cp",
            config.classpath(),
            "com.lyapunov.cli.OutboxRelayWorkerCli"
        );

        Map<String, String> environment = builder.environment();
        environment.put("LYAPUNOV_JDBC_URL", config.jdbcUrl());
        environment.put("LYAPUNOV_DB_USER", config.dbUser());
        environment.put("LYAPUNOV_DB_PASSWORD", config.dbPassword());
        environment.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers());
        environment.put("LYAPUNOV_KAFKA_TOPIC", config.topic());
        environment.put("LYAPUNOV_WORKER_ID", config.workerId());
        environment.put("LYAPUNOV_WORKER_BATCH_SIZE", "10");
        environment.put("LYAPUNOV_WORKER_MAX_RETRIES", "8");
        environment.put(
            "LYAPUNOV_WORKER_LEASE_SECONDS",
            Integer.toString(config.leaseSeconds())
        );
        environment.put("LYAPUNOV_WORKER_POLL_MILLIS", "50");
        environment.put("LYAPUNOV_WORKER_BASE_RETRY_DELAY_MILLIS", "100");
        environment.put("LYAPUNOV_WORKER_MAX_RETRY_DELAY_SECONDS", "2");
        environment.put("LYAPUNOV_WORKER_HEARTBEAT_SECONDS", "1");
        environment.put("LYAPUNOV_CHAOS_SYNC_MILLIS", "100");

        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        return new ManagedProcess(builder.start(), log);
    }

    private static ManagedProcess startConsumer(Config config, Path log)
        throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
            javaExecutable(),
            "-cp",
            config.classpath(),
            "com.lyapunov.cli.KafkaInboxConsumerCli"
        );

        Map<String, String> environment = builder.environment();
        environment.put("LYAPUNOV_JDBC_URL", config.jdbcUrl());
        environment.put("LYAPUNOV_DB_USER", config.dbUser());
        environment.put("LYAPUNOV_DB_PASSWORD", config.dbPassword());
        environment.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers());
        environment.put("LYAPUNOV_KAFKA_TOPIC", config.topic());
        environment.put("LYAPUNOV_CONSUMER_GROUP_ID", config.groupId());
        environment.put("LYAPUNOV_CONSUMER_NAME", config.consumerName());
        environment.put("LYAPUNOV_CONSUMER_POLL_TIMEOUT_MS", "100");
        environment.put("LYAPUNOV_CONSUMER_FAILURE_BACKOFF_MS", "100");
        environment.put("LYAPUNOV_CONSUMER_MAX_POLL_RECORDS", "10");
        environment.put("LYAPUNOV_CHAOS_SYNC_MILLIS", "100");

        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        return new ManagedProcess(builder.start(), log);
    }

    private static String javaExecutable() {
        return Path.of(
            System.getProperty("java.home"),
            "bin",
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT)
                .contains("win") ? "java.exe" : "java"
        ).toString();
    }

    private static boolean awaitWorkerStatus(
        DataSource dataSource,
        String workerId,
        String status,
        Duration timeout
    ) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement(
                     "SELECT status FROM worker_heartbeats WHERE worker_id = ?"
                 )) {
                statement.setString(1, workerId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next() && status.equals(result.getString(1))) {
                        return true;
                    }
                }
            }
            Thread.sleep(100);
        }
        return false;
    }

    private static OutboxState eventState(DataSource dataSource, UUID eventId)
        throws SQLException {
        String sql = """
            SELECT status, retry_count FROM outbox_events WHERE id = ?
            """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("Event not found: " + eventId);
                }
                return new OutboxState(
                    result.getString("status"),
                    result.getInt("retry_count")
                );
            }
        }
    }

    private static boolean awaitLeaseExpired(
        DataSource dataSource,
        UUID eventId,
        Duration timeout
    ) throws SQLException, InterruptedException {
        String sql = """
            SELECT lease_expires_at IS NOT NULL
                   AND lease_expires_at <= clock_timestamp() AS lease_expired
            FROM outbox_events WHERE id = ?
            """;
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, eventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next() && result.getBoolean("lease_expired")) {
                        return true;
                    }
                }
            }
            Thread.sleep(100);
        }
        return false;
    }

    private static boolean awaitPublished(
        DataSource dataSource,
        UUID eventId,
        Duration timeout
    ) throws SQLException, InterruptedException {
        String sql = """
            SELECT status FROM outbox_events WHERE id = ?
            """;
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, eventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()
                        && "PUBLISHED".equals(result.getString("status"))) {
                        return true;
                    }
                }
            }
            Thread.sleep(100);
        }
        return false;
    }

    private static OffsetCommit awaitConsumerCommittedPastCopies(
        AdminClient admin,
        Config config,
        int expectedCopies,
        Duration timeout,
        Process consumerProcess
    ) throws InterruptedException {
        TopicPartition partition = new TopicPartition(config.topic(), 0);
        long expectedOffset = -1;
        long actualOffset = -1;
        String error = null;

        try {
            Map<TopicPartition, ListOffsetsResultInfo> endOffsets = admin
                .listOffsets(Map.of(partition, OffsetSpec.latest()))
                .all()
                .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            ListOffsetsResultInfo endOffset = endOffsets.get(partition);
            if (endOffset == null) {
                error = "No end offset for " + partition;
            } else {
                expectedOffset = endOffset.offset();
                if (expectedOffset < expectedCopies) {
                    error = "Log end offset " + expectedOffset
                        + " is before the expected " + expectedCopies
                        + " Kafka copies";
                }
            }
        } catch (Exception failure) {
            error = "Could not read log end offset: " + concise(failure);
        }

        if (error == null) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                if (!consumerProcess.isAlive()) {
                    error = "Consumer process exited before committing";
                    break;
                }
                try {
                    long remainingMillis = Math.max(
                        1, (deadline - System.nanoTime()) / (long) 1_000_000
                    );
                    Map<TopicPartition, OffsetAndMetadata> committed = admin
                        .listConsumerGroupOffsets(config.groupId())
                        .partitionsToOffsetAndMetadata()
                        .get(remainingMillis, TimeUnit.MILLISECONDS);
                    error = null;
                    OffsetAndMetadata metadata = committed.get(partition);
                    if (metadata != null) {
                        actualOffset = metadata.offset();
                    }
                    if (committedAtOrBeyond(
                        committed, partition, expectedOffset
                    )) {
                        return new OffsetCommit(
                            expectedOffset, actualOffset, true, null
                        );
                    }
                } catch (InterruptedException failure) {
                    throw failure;
                } catch (Exception failure) {
                    error = "Could not read committed offset: "
                        + concise(failure);
                }
                Thread.sleep(100);
            }
            if (error == null) {
                error = "Consumer group committed offset " + actualOffset
                    + ", expected at least " + expectedOffset;
            }
        }

        return new OffsetCommit(
            expectedOffset, actualOffset, false, error
        );
    }

    static boolean committedAtOrBeyond(
        Map<TopicPartition, OffsetAndMetadata> committed,
        TopicPartition partition,
        long expectedOffset
    ) {
        OffsetAndMetadata metadata = committed.get(partition);
        return metadata != null && metadata.offset() >= expectedOffset;
    }

    private static int countBusinessEffects(
        DataSource dataSource,
        String consumerName,
        UUID eventId
    ) throws SQLException {
        return count(
            dataSource,
            """
            SELECT COUNT(*) AS total
            FROM consumer_processed_events
            WHERE consumer_name = ? AND event_id = ?
            """,
            consumerName,
            eventId
        );
    }

    private static int countProcessedInboxRows(
        DataSource dataSource,
        String consumerName,
        UUID eventId
    ) throws SQLException {
        return count(
            dataSource,
            """
            SELECT COUNT(*) AS total
            FROM consumer_inbox
            WHERE consumer_name = ? AND event_id = ? AND processed_at IS NOT NULL
            """,
            consumerName,
            eventId
        );
    }

    private static int count(
        DataSource dataSource,
        String sql,
        String consumerName,
        UUID eventId
    ) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, consumerName);
            statement.setObject(2, eventId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt("total") : 0;
            }
        }
    }

    private static String logTail(Path path, int maxChars) throws IOException {
        if (!Files.exists(path)) {
            return "";
        }
        String content = Files.readString(path, StandardCharsets.UTF_8);
        return content.length() <= maxChars
            ? content
            : content.substring(content.length() - maxChars);
    }

    private static void record(
        List<EvidenceStep> steps,
        boolean[] passed,
        String name,
        boolean success,
        Map<String, Object> details,
        String note
    ) {
        steps.add(success
            ? EvidenceStep.passed(name, Instant.now(), details, note)
            : EvidenceStep.failed(name, Instant.now(), details, note));
        if (!success) {
            passed[0] = false;
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static String concise(Throwable failure) {
        String message = failure.getMessage();
        return message == null || message.isBlank()
            ? failure.getClass().getSimpleName()
            : message;
    }

    private static void markWorkerStoppedQuietly(
        HikariDataSource dataSource,
        String workerId
    ) {
        if (dataSource == null || dataSource.isClosed()) {
            return;
        }
        String sql = """
            UPDATE worker_heartbeats
               SET status = 'STOPPED', last_seen_at = clock_timestamp()
             WHERE worker_id = ? AND status <> 'STOPPED'
            """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, workerId);
            statement.executeUpdate();
        } catch (Exception failure) {
            System.err.println(
                "publish-window-evidence: could not mark worker heartbeat "
                    + "STOPPED: " + failure.getMessage()
            );
        }
    }

    private static void commandsClearQuietly(ChaosCommandRepository commands) {
        if (commands == null) {
            return;
        }
        try {
            commands.clear();
        } catch (Exception failure) {
            System.err.println(
                "publish-window-evidence: could not clear chaos commands: "
                    + failure
            );
        }
    }

    private static void stopQuietly(ManagedProcess process) {
        if (process == null) {
            return;
        }
        try {
            process.process().destroy();
            if (!process.process().waitFor(5, TimeUnit.SECONDS)) {
                process.process().destroyForcibly();
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception failure) {
            System.err.println(
                "publish-window-evidence: cleanup failed: "
                    + failure.getMessage()
            );
        }
    }

    private record ManagedProcess(Process process, Path log) {
    }

    private record OutboxState(String status, int retryCount) {
    }

    private record OffsetCommit(
        long expectedOffset,
        long actualOffset,
        boolean success,
        String error
    ) {
    }

    private static final class Config {
        private final Map<String, String> options;

        private final Path reportDir;
        private final String reportName;
        private final String classpath;
        private final String workerId;
        private final String consumerName;
        private final String topic;
        private final String groupId;
        private final String jdbcUrl;
        private final String dbUser;
        private final String dbPassword;
        private final String bootstrapServers;
        private final Duration timeout;
        private final Duration startupTimeout;
        private final int leaseSeconds;
        private final Duration faultDuration;

        private Config(Map<String, String> options) {
            this.options = options;
            this.reportDir = Path.of(value("report-dir", DEFAULT_REPORT_DIR));
            this.reportName = value(
                "report-name", "publish-window-dedup"
            );
            this.classpath = resolveClasspath();
            this.workerId = value(
                "worker-id", "lyapunov-publish-window-worker"
            );
            this.consumerName = value(
                "consumer-name", "lyapunov-publish-window-consumer"
            );
            this.topic = value(
                "topic",
                "lyapunov-publish-window-"
                    + UUID.randomUUID().toString().toLowerCase(Locale.ROOT)
            );
            this.groupId = value(
                "group-id",
                "lyapunov-publish-window-verifier-" + UUID.randomUUID()
            );
            this.jdbcUrl = value("jdbc-url", Env.jdbcUrl());
            this.dbUser = value(
                "db-user", Env.get("LYAPUNOV_DB_USER", "lyapunov")
            );
            this.dbPassword = value(
                "db-password", Env.get("LYAPUNOV_DB_PASSWORD", "password")
            );
            this.bootstrapServers = value(
                "bootstrap-servers",
                Env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
            );
            this.timeout = Duration.ofSeconds(integer("timeout-seconds", 60));
            this.startupTimeout = Duration.ofSeconds(
                Math.max(10, this.timeout.toSeconds() / 4)
            );
            this.leaseSeconds = integer("lease-seconds", 8);
            this.faultDuration = Duration.ofMillis(
                integer("fault-duration-ms", 10000)
            );
        }

        private Path reportDir() {
            return reportDir;
        }

        private String reportName() {
            return reportName;
        }

        private String classpath() {
            return classpath;
        }

        private String workerId() {
            return workerId;
        }

        private String consumerName() {
            return consumerName;
        }

        private String topic() {
            return topic;
        }

        private String groupId() {
            return groupId;
        }

        private String jdbcUrl() {
            return jdbcUrl;
        }

        private String dbUser() {
            return dbUser;
        }

        private String dbPassword() {
            return dbPassword;
        }

        private String bootstrapServers() {
            return bootstrapServers;
        }

        private Duration timeout() {
            return timeout;
        }

        private Duration startupTimeout() {
            return startupTimeout;
        }

        private int leaseSeconds() {
            return leaseSeconds;
        }

        private Duration faultDuration() {
            return faultDuration;
        }

        private String value(String key, String fallback) {
            String value = options.get(key);
            return value == null || value.isBlank() ? fallback : value;
        }

        private int integer(String key, int fallback) {
            String raw = value(key, Integer.toString(fallback));
            try {
                int parsed = Integer.parseInt(raw);
                if (parsed <= 0) {
                    throw new IllegalArgumentException(
                        "--" + key + " must be positive"
                    );
                }
                return parsed;
            } catch (NumberFormatException failure) {
                throw new IllegalArgumentException(
                    "--" + key + " must be an integer"
                );
            }
        }

        private String resolveClasspath() {
            String configured = value(
                "classpath",
                Env.get("LYAPUNOV_CLASSPATH", "")
            );
            if (!configured.isBlank()) {
                return configured;
            }

            Path target = Path.of("target");
            if (!Files.isDirectory(target)) {
                throw new IllegalArgumentException(
                    "--classpath is required when target/ is unavailable"
                );
            }
            try (Stream<Path> jars = Files.list(target)) {
                return jars
                    .filter(path -> path.getFileName().toString().endsWith("-all.jar"))
                    .sorted()
                    .reduce((first, second) -> second)
                    .map(Path::toAbsolutePath)
                    .map(Path::toString)
                    .orElseThrow(() -> new IllegalArgumentException(
                        "No *-all.jar found in target/; build with "
                            + "./mvnw -DskipTests package or pass --classpath"
                    ));
            } catch (IOException failure) {
                throw new IllegalArgumentException(
                    "Unable to inspect target/: " + failure.getMessage()
                );
            }
        }
    }
}
