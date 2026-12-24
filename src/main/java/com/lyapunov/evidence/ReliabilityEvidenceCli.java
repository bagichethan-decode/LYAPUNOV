package com.lyapunov.evidence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.chaos.ChaosCommand;
import com.lyapunov.chaos.ChaosCommandRepository;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.config.Env;
import com.lyapunov.metrics.ReliabilityMetricsSnapshot;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.repository.ReliabilityMetricsRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.verifier.EventVerifier;
import com.lyapunov.verifier.KafkaEventObserver;
import com.lyapunov.verifier.ReliabilityReport;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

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
 * Runs a real-process failure and recovery experiment.
 *
 * <p>This is not a simulation. The harness launches the actual
 * {@code OutboxRelayWorkerCli} as an operating-system process, injects faults
 * through the shared PostgreSQL control channel, observes the real retry and
 * recovery state in PostgreSQL and verifies the events that reached Kafka.
 *
 * <p>Required environment:
 * <ul>
 *   <li>{@code LYAPUNOV_JDBC_URL} (or {@code LYAPUNOV_DB_URL})</li>
 *   <li>{@code LYAPUNOV_DB_USER}</li>
 *   <li>{@code LYAPUNOV_DB_PASSWORD}</li>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} (default {@code localhost:9092})</li>
 * </ul>
 *
 * <p>Usage:
 * <pre>
 * reliabilityEvidenceCli [--events 6] [--failure-events 3]
 *   [--restart-events 3] [--fault-duration-ms 4000]
 *   [--timeout-seconds 60] [--report-dir reports/evidence]
 *   [--classpath target/lyapunov-0.1.1-all.jar]
 * </pre>
 */
public final class ReliabilityEvidenceCli {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Default report directory. */
    public static final String DEFAULT_REPORT_DIR = "reports/evidence";

    /**
     * @param args CLI arguments
     */
    public static void main(String[] args) {
        System.exit(new ReliabilityEvidenceCli().run(args));
    }

    /**
     * Executes the evidence scenario and writes JSON/Markdown reports.
     *
     * @param args CLI arguments
     * @return {@code 0} when all observed steps pass, {@code 1} when the
     *         scenario fails, {@code 2} for bad invocation
     */
    public int run(String[] args) {
        final Map<String, String> options;
        try {
            options = parse(args);
        } catch (IllegalArgumentException failure) {
            System.err.println("evidence: " + failure.getMessage());
            printUsage();
            return 2;
        }

        if (options.containsKey("help")) {
            printUsage();
            return 0;
        }

        Config config = new Config(options);
        Path workerLog = workerLogPath(config);
        try {
            Files.createDirectories(workerLog.getParent());
            Files.writeString(workerLog, "", StandardCharsets.UTF_8);
        } catch (IOException failure) {
            System.err.println(
                "evidence: could not initialise worker log: " + failure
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
        KafkaEventObserver observer = null;
        ManagedProcess worker = null;

        try {
            dataSource = dataSource();
            SchemaBootstrap.apply(dataSource);

            admin = adminClient(config.bootstrapServers);
            admin.createTopics(List.of(
                new NewTopic(config.topic, 1, (short) 1)
            )).all().get(20, TimeUnit.SECONDS);

            observer = new KafkaEventObserver(
                config.bootstrapServers,
                config.groupId,
                config.topic
            );

            ChaosCommandRepository commands =
                new ChaosCommandRepository(dataSource);
            commands.clear();

            summary.put("scenario", "real-process failure and recovery");
            summary.put("workerId", config.workerId);
            summary.put("topic", config.topic);
            summary.put(
                "classpath",
                Path.of(config.classpath).getFileName().toString()
            );
            summary.put("expectedEvents",
                config.events + config.failureEvents + config.restartEvents);

            worker = startWorker(config);
            record(
                steps, passed, "worker_start",
                awaitWorkerRunning(
                    dataSource, config.workerId, config.startupTimeout
                ),
                Map.of("workerId", config.workerId),
                "Started OutboxRelayWorkerCli as an operating-system process"
            );
            if (!passed[0]) {
                throw new IllegalStateException("Worker did not become RUNNING");
            }

            OutboxRepository repository = new OutboxRepository(dataSource);

            // Phase 1: prove an unmodified worker publishes end to end.
            List<OutboxEvent> baseline = enqueue(
                repository, "baseline", config.events
            );
            boolean baselinePublished = awaitPublished(
                dataSource, baseline, config.timeout
            );
            List<EventVerifier.ObservedEvent> baselineObserved = observer.poll(
                baseline.size(), config.timeout
            );
            record(
                steps, passed, "baseline_delivery",
                baselinePublished && baselineObserved.size() == baseline.size(),
                Map.of(
                    "publishedInDatabase", baselinePublished,
                    "observedInKafka", baselineObserved.size(),
                    "expected", baseline.size()
                ),
                "Worker published events before any fault was injected"
            );

            // Phase 2: a real publish failure, recorded retry, and recovery.
            ChaosCommand outage = arm(
                steps, passed, commands, ChaosFault.BROKER_OUTAGE,
                config.faultDuration, "reliability-evidence-cli"
            );
            Thread.sleep(1500); // one DB sync interval plus worker poll margin

            long outageStart = System.nanoTime();
            List<OutboxEvent> outageEvents = enqueue(
                repository, "broker-outage", config.failureEvents
            );
            RetryObservation retries = awaitRetries(
                dataSource, outageEvents, config.faultWindowTimeout
            );
            int chaosFingerprints = countChaosFingerprints(
                dataSource, outageEvents
            );
            record(
                steps, passed, "fault_injected",
                retries.eventsRetried == outageEvents.size()
                    && chaosFingerprints > 0,
                Map.of(
                    "fault", outage.fault().label(),
                    "eventsRetried", retries.eventsRetried,
                    "expectedRetries", outageEvents.size(),
                    "maxRetryCount", retries.maxRetryCount,
                    "chaosExceptionFingerprints", chaosFingerprints
                ),
                "Application-level broker-failure simulation caused ChaosException failures and persisted retries"
            );

            commands.clear();
            boolean outageRecovered = awaitPublished(
                dataSource, outageEvents, config.timeout
            );
            long outageRecoveryMillis = elapsedMillis(outageStart);
            List<EventVerifier.ObservedEvent> outageObserved = observer.poll(
                outageEvents.size(), config.timeout
            );
            record(
                steps, passed, "fault_recovery",
                outageRecovered
                    && outageObserved.size() == outageEvents.size(),
                Map.of(
                    "publishedInDatabase", outageRecovered,
                    "observedInKafka", outageObserved.size(),
                    "expected", outageEvents.size(),
                    "recoveryMillis", outageRecoveryMillis
                ),
                "Events retried and published after the fault was cleared"
            );

            // Phase 3: kill the real OS process and recover by restarting it.
            arm(
                steps, passed, commands, ChaosFault.WORKER_CRASH,
                config.faultDuration, "reliability-evidence-cli"
            );
            boolean crashed = worker.process().waitFor(
                config.crashTimeout.toMillis(), TimeUnit.MILLISECONDS
            );
            int exitCode = crashed ? worker.process().exitValue() : -1;
            commands.clear();
            boolean markedStopped = awaitWorkerStopped(
                dataSource, config.workerId, config.startupTimeout
            );
            record(
                steps, passed, "process_crash",
                crashed && exitCode == 70 && markedStopped,
                Map.of(
                    "processExited", crashed,
                    "exitCode", exitCode,
                    "expectedExitCode", 70,
                    "heartbeatStopped", markedStopped
                ),
                "WORKER_CRASH exited the real worker process with the injected code"
            );

            long downStart = System.nanoTime();
            List<OutboxEvent> restartEvents = enqueue(
                repository, "worker-restart", config.restartEvents
            );
            Map<String, String> downStatuses = awaitPending(
                dataSource, restartEvents, Duration.ofSeconds(1)
            );
            boolean queuedWhileDown = downStatuses.values().stream()
                .allMatch("PENDING"::equals);
            record(
                steps, passed, "events_queued_while_process_down",
                queuedWhileDown,
                Map.of(
                    "statuses", downStatuses,
                    "workerRunning", false
                ),
                "Events remained safely in PostgreSQL while the worker was down"
            );

            long restartStart = System.nanoTime();
            worker = startWorker(config);
            boolean restarted = awaitWorkerRunning(
                dataSource, config.workerId, config.startupTimeout
            );
            boolean restartPublished = awaitPublished(
                dataSource, restartEvents, config.timeout
            );
            long restartRecoveryMillis = elapsedMillis(restartStart);
            List<EventVerifier.ObservedEvent> restartObserved = observer.poll(
                restartEvents.size(), config.timeout
            );
            record(
                steps, passed, "process_recovery",
                restarted
                    && restartPublished
                    && restartObserved.size() == restartEvents.size(),
                Map.of(
                    "workerRestarted", restarted,
                    "publishedInDatabase", restartPublished,
                    "observedInKafka", restartObserved.size(),
                    "expected", restartEvents.size(),
                    "recoveryMillis", restartRecoveryMillis,
                    "downWindowMillis", elapsedMillis(downStart)
                ),
                "A fresh worker process drained the events queued while the worker was down"
            );

            // Phase 4: verify the complete durable stream against Kafka.
            List<EventVerifier.ExpectedEvent> expected = new ArrayList<>();
            List<OutboxEvent> allEvents = Stream.of(
                baseline, outageEvents, restartEvents
            ).flatMap(List::stream).toList();
            for (OutboxEvent event : allEvents) {
                expected.add(new EventVerifier.ExpectedEvent(
                    event.id().toString(),
                    event.aggregateType(),
                    event.aggregateId(),
                    event.sequenceNumber()
                ));
            }

            // A fresh consumer group proves the complete stream is present in
            // Kafka from the beginning, independent of earlier poll positions.
            List<EventVerifier.ObservedEvent> observed;
            try (KafkaEventObserver finalObserver = new KafkaEventObserver(
                config.bootstrapServers,
                config.groupId + "-final",
                config.topic
            )) {
                observed = finalObserver.poll(expected.size(), config.timeout);
            }

            ReliabilityReport reliability =
                new EventVerifier().verify(expected, observed);
            record(
                steps, passed, "end_to_end_reliability",
                reliability.isReliable(),
                Map.of(
                    "expectedCount", reliability.expectedCount(),
                    "observedCount", reliability.observedCount(),
                    "missing", reliability.missingEventIds(),
                    "duplicates", reliability.duplicateEventIds(),
                    "orderingViolations", reliability.orderingViolations(),
                    "unexpected", reliability.unexpectedEventIds()
                ),
                "One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee"
            );

            ReliabilityMetricsSnapshot metricsSnapshot =
                new ReliabilityMetricsRepository(dataSource).snapshot();
            metrics.put("injectedRetryEvents", retries.eventsRetried);
            metrics.put("maxRetryCount", retries.maxRetryCount);
            metrics.put("chaosExceptionFingerprints", chaosFingerprints);
            metrics.put("outageRecoveryMillis", outageRecoveryMillis);
            metrics.put("restartRecoveryMillis", restartRecoveryMillis);
            metrics.put("workerCrashExitCode", exitCode);
            metrics.put("reliability", reliability.isReliable());
            metrics.put("outboxRetriesTotal", metricsSnapshot.retriesTotal());
            metrics.put(
                "outboxDeadLetters", metricsSnapshot.deadOutbox()
            );
            metrics.put(
                "consumerDeadLetters", metricsSnapshot.consumerDeadLetters()
            );
            metrics.put(
                "recoveryCandidates",
                metricsSnapshot.expiredClaims() + metricsSnapshot.retriesDue()
            );
            metrics.put("workerLog", worker.log().toString());
        } catch (Exception failure) {
            passed[0] = false;
            record(
                steps, passed, "scenario_error", false,
                Map.of(
                    "type", failure.getClass().getSimpleName(),
                    "message", String.valueOf(failure.getMessage())
                ),
                "The evidence scenario could not be completed"
            );
            System.err.println("evidence: " + failure);
        } finally {
            commandsClearQuietly(dataSource);
            stopQuietly(worker);
            markWorkerStoppedQuietly(dataSource, config.workerId);
            closeQuietly(observer);
            closeQuietly(admin);
            closeQuietly(dataSource);
        }

        String verdict = passed[0]
            ? EvidenceReport.PASS
            : EvidenceReport.FAIL;
        EvidenceReport report = new EvidenceReport(
            "real-process-failure-recovery",
            startedAt,
            Instant.now(),
            verdict,
            summary,
            metrics,
            steps
        );

        try {
            List<Path> written = report.write(
                Path.of(config.reportDir), config.reportName
            );
            System.out.println("Evidence verdict: " + verdict);
            for (Path path : written) {
                System.out.println("Evidence written: " + path);
            }
        } catch (IOException failure) {
            System.err.println("evidence: could not write report: " + failure);
            return 1;
        }

        return passed[0] ? 0 : 1;
    }

    private static void printUsage() {
        System.out.println("""
            Usage: ReliabilityEvidenceCli [options]

            Options:
              --events N            baseline events (default 6)
              --failure-events N    events published during broker-failure simulation (default 3)
              --restart-events N    events queued while worker is down (default 3)
              --fault-duration-ms N bounded fault duration (default 4000)
              --timeout-seconds N   per-phase verification timeout (default 60)
              --report-dir PATH     output directory (default reports/evidence)
              --report-name NAME    output basename (default real-process-failure-recovery)
              --classpath CP        JVM classpath for worker subprocesses
              --worker-id ID        logical worker id (default lyapunov-evidence-worker)
              --topic TOPIC         Kafka topic (default generated per run)
            """);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String token = args[i];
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

    private static HikariDataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Env.jdbcUrl());
        config.setUsername(Env.required("LYAPUNOV_DB_USER"));
        config.setPassword(Env.required("LYAPUNOV_DB_PASSWORD"));
        config.setMaximumPoolSize(4);
        config.setPoolName("lyapunov-evidence-pool");
        return new HikariDataSource(config);
    }

    private static AdminClient adminClient(String bootstrapServers) {
        Properties properties = new Properties();
        properties.put(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers
        );
        properties.put(
            AdminClientConfig.CLIENT_ID_CONFIG,
            "lyapunov-evidence-admin-" + UUID.randomUUID()
        );
        return AdminClient.create(properties);
    }

    private static ManagedProcess startWorker(Config config)
        throws IOException {
        String java = Path.of(
            System.getProperty("java.home"),
            "bin",
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT)
                .contains("win") ? "java.exe" : "java"
        ).toString();

        ProcessBuilder builder = new ProcessBuilder(
            java,
            "-cp",
            config.classpath,
            "com.lyapunov.cli.OutboxRelayWorkerCli"
        );

        Map<String, String> environment = builder.environment();
        environment.put("LYAPUNOV_JDBC_URL", config.jdbcUrl);
        environment.put("LYAPUNOV_DB_USER", config.dbUser);
        environment.put("LYAPUNOV_DB_PASSWORD", config.dbPassword);
        environment.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers);
        environment.put("LYAPUNOV_KAFKA_TOPIC", config.topic);
        environment.put("LYAPUNOV_WORKER_ID", config.workerId);
        environment.put("LYAPUNOV_WORKER_BATCH_SIZE", "50");
        environment.put("LYAPUNOV_WORKER_MAX_RETRIES", "8");
        environment.put("LYAPUNOV_WORKER_LEASE_SECONDS", "10");
        environment.put("LYAPUNOV_WORKER_POLL_MILLIS", "50");
        environment.put("LYAPUNOV_WORKER_BASE_RETRY_DELAY_MILLIS", "100");
        environment.put("LYAPUNOV_WORKER_MAX_RETRY_DELAY_SECONDS", "2");
        environment.put("LYAPUNOV_WORKER_HEARTBEAT_SECONDS", "1");

        Path log = workerLogPath(config);
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));

        return new ManagedProcess(builder.start(), log);
    }

    private static Path workerLogPath(Config config) {
        return Path.of(config.reportDir).resolve(
            config.reportName + "-worker.log"
        );
    }

    private static List<OutboxEvent> enqueue(
        OutboxRepository repository,
        String phase,
        int count
    ) throws SQLException {
        List<OutboxEvent> events = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            // A unique aggregate per event proves every injected failure is
            // independently eligible; an earlier failed sequence must not
            // hide later events from the relay's aggregate-ordering rule.
            String aggregateId = phase + "-" + i + "-" + UUID.randomUUID();
            events.add(repository.enqueue(
                "ORDER",
                aggregateId,
                "CREATED",
                "{\"phase\":\"" + phase + "\",\"item\":" + i + "}"
            ));
        }
        return events;
    }

    private static boolean awaitWorkerRunning(
        HikariDataSource dataSource,
        String workerId,
        Duration timeout
    ) throws SQLException, InterruptedException {
        return awaitHeartbeatStatus(
            dataSource, workerId, "RUNNING", timeout
        );
    }

    private static boolean awaitWorkerStopped(
        HikariDataSource dataSource,
        String workerId,
        Duration timeout
    ) throws SQLException, InterruptedException {
        return awaitHeartbeatStatus(
            dataSource, workerId, "STOPPED", timeout
        );
    }

    private static boolean awaitHeartbeatStatus(
        HikariDataSource dataSource,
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

    private static boolean awaitPublished(
        HikariDataSource dataSource,
        List<OutboxEvent> events,
        Duration timeout
    ) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (allHaveStatus(dataSource, events, "PUBLISHED")) {
                return true;
            }
            Thread.sleep(100);
        }
        return allHaveStatus(dataSource, events, "PUBLISHED");
    }

    private static Map<String, String> awaitPending(
        HikariDataSource dataSource,
        List<OutboxEvent> events,
        Duration settle
    ) throws SQLException, InterruptedException {
        Thread.sleep(settle.toMillis());
        return readStatuses(dataSource, events);
    }

    private static Map<String, String> readStatuses(
        HikariDataSource dataSource,
        List<OutboxEvent> events
    ) throws SQLException {
        Map<String, String> statuses = new LinkedHashMap<>();
        String sql = "SELECT status FROM outbox_events WHERE id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            for (OutboxEvent event : events) {
                statement.setObject(1, event.id());
                try (ResultSet result = statement.executeQuery()) {
                    statuses.put(
                        event.id().toString(),
                        result.next() ? result.getString(1) : "MISSING"
                    );
                }
            }
        }
        return statuses;
    }

    private static boolean allHaveStatus(
        HikariDataSource dataSource,
        List<OutboxEvent> events,
        String status
    ) throws SQLException {
        String sql = "SELECT status FROM outbox_events WHERE id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            for (OutboxEvent event : events) {
                statement.setObject(1, event.id());
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next() || !status.equals(result.getString(1))) {
                        return false;
                    }
                }
            }
            return true;
        }
    }

    private static RetryObservation awaitRetries(
        HikariDataSource dataSource,
        List<OutboxEvent> events,
        Duration timeout
    ) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int observed = 0;
        long maxRetry = 0;
        while (System.nanoTime() < deadline) {
            RetryObservation current = readRetries(dataSource, events);
            observed = current.eventsRetried();
            maxRetry = current.maxRetryCount();
            if (observed == events.size()) {
                return current;
            }
            Thread.sleep(100);
        }
        return new RetryObservation(observed, maxRetry);
    }

    private static RetryObservation readRetries(
        HikariDataSource dataSource,
        List<OutboxEvent> events
    ) throws SQLException {
        String sql =
            "SELECT retry_count FROM outbox_events WHERE id = ?";
        int observed = 0;
        long maxRetry = 0;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            for (OutboxEvent event : events) {
                statement.setObject(1, event.id());
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        long retries = result.getLong(1);
                        maxRetry = Math.max(maxRetry, retries);
                        if (retries > 0) {
                            observed++;
                        }
                    }
                }
            }
        }
        return new RetryObservation(observed, maxRetry);
    }

    private static int countChaosFingerprints(
        HikariDataSource dataSource,
        List<OutboxEvent> events
    ) throws SQLException {
        String sql = """
                SELECT details::text FROM event_history
                WHERE event_id = ? AND action = 'FAILURE_FINGERPRINTED'
                ORDER BY occurred_at DESC
                """;
        int count = 0;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            for (OutboxEvent event : events) {
                statement.setObject(1, event.id());
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        JsonNode details = JSON.readTree(result.getString(1));
                        if ("ChaosException".equals(
                            details.path("exceptionType").asText()
                        )) {
                            count++;
                            break;
                        }
                    }
                } catch (IOException failure) {
                    throw new SQLException(
                        "Invalid failure fingerprint details", failure
                    );
                }
            }
        }
        return count;
    }

    private static ChaosCommand arm(
        List<EvidenceStep> steps,
        boolean[] passed,
        ChaosCommandRepository commands,
        ChaosFault fault,
        Duration duration,
        String requestedBy
    ) throws SQLException {
        ChaosCommand command = commands.arm(fault, duration, requestedBy);
        record(
            steps, passed, "fault_armed_" + fault.label(),
            true,
            Map.of(
                "commandId", command.id(),
                "fault", command.fault().label(),
                "durationMillis", command.durationMillis(),
                "expiresAt", command.expiresAt().toString()
            ),
            "Fault armed through the shared PostgreSQL control channel"
        );
        return command;
    }

    private static void record(
        List<EvidenceStep> steps,
        boolean[] passed,
        String name,
        boolean succeeded,
        Map<String, Object> details,
        String note
    ) {
        steps.add(succeeded
            ? EvidenceStep.passed(name, Instant.now(), details, note)
            : EvidenceStep.failed(name, Instant.now(), details, note));
        if (!succeeded) {
            passed[0] = false;
        }
    }

    private static long elapsedMillis(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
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
                "evidence: could not mark worker heartbeat STOPPED: "
                    + failure.getMessage()
            );
        }
    }

    private static void commandsClearQuietly(HikariDataSource dataSource) {
        if (dataSource == null || dataSource.isClosed()) {
            return;
        }
        try {
            new ChaosCommandRepository(dataSource).clear();
        } catch (Exception failure) {
            System.err.println(
                "evidence: could not clear chaos commands: " + failure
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
                "evidence: cleanup failed: " + failure.getMessage()
            );
        }
    }

    private record ManagedProcess(Process process, Path log) {
    }

    private record RetryObservation(
        int eventsRetried,
        long maxRetryCount
    ) {
    }

    private static final class Config {
        private final Map<String, String> options;

        private final int events;
        private final int failureEvents;
        private final int restartEvents;
        private final Duration faultDuration;
        private final Duration timeout;
        private final Duration crashTimeout;
        private final Duration faultWindowTimeout;
        private final Duration startupTimeout;
        private final String reportDir;
        private final String reportName;
        private final String classpath;
        private final String workerId;
        private final String topic;
        private final String groupId;
        private final String jdbcUrl;
        private final String dbUser;
        private final String dbPassword;
        private final String bootstrapServers;

        private Config(Map<String, String> options) {
            this.options = options;
            this.events = integer("events", 6);
            this.failureEvents = integer("failure-events", 3);
            this.restartEvents = integer("restart-events", 3);
            this.faultDuration = Duration.ofMillis(
                integer("fault-duration-ms", 4000)
            );
            this.timeout = Duration.ofSeconds(
                integer("timeout-seconds", 60)
            );
            this.crashTimeout = Duration.ofSeconds(
                Math.max(10, timeout.toSeconds() / 2)
            );
            this.faultWindowTimeout = Duration.ofSeconds(
                Math.max(10, timeout.toSeconds() / 3)
            );
            this.startupTimeout = Duration.ofSeconds(
                Math.max(10, timeout.toSeconds() / 4)
            );
            this.reportDir = value(
                "report-dir", DEFAULT_REPORT_DIR
            );
            this.reportName = value(
                "report-name", "real-process-failure-recovery"
            );
            this.classpath = resolveClasspath();
            this.workerId = value(
                "worker-id", "lyapunov-evidence-worker"
            );
            this.topic = value(
                "topic",
                "lyapunov-evidence-" + UUID.randomUUID().toString()
                    .toLowerCase(Locale.ROOT)
            );
            this.groupId =
                "lyapunov-evidence-verifier-" + UUID.randomUUID();
            this.jdbcUrl = Env.jdbcUrl();
            this.dbUser = Env.required("LYAPUNOV_DB_USER");
            this.dbPassword = Env.required("LYAPUNOV_DB_PASSWORD");
            this.bootstrapServers = Env.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            );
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
