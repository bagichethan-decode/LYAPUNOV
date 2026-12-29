package com.lyapunov.evidence;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.config.Env;
import com.lyapunov.kafka.KafkaClientConfig;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.verifier.ReliabilityVerifier;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Phase 3 worker crash and recovery experiment using real OS child processes.
 *
 * <p>Sequence:
 * <ol>
 *   <li>Enqueue a batch of uniquely identifiable outbox rows sharing one
 *       {@code correlation_id} (one unique aggregateId per event so keys spread
 *       across all partitions of a dedicated per-run Kafka topic).</li>
 *   <li>Start the real {@code KafkaInboxConsumerCli} child JVM on that topic and
 *       consumer group.</li>
 *   <li>Start worker A ({@code OutboxRelayWorkerCli} child JVM, worker id A) with
 *       a short claim lease.</li>
 *   <li>Once at least {@code --min-published-before-kill} rows are {@code PUBLISHED}
 *       and at least {@code --min-abandoned-claimed} rows are still
 *       {@code CLAIMED} with unexpired leases, hard-kill worker A with
 *       {@link Process#destroyForcibly()} (SIGKILL on Linux; TerminateProcess on
 *       Windows — no JVM shutdown hook runs) and {@code waitFor} exit.</li>
 *   <li>Snapshot outbox state AFTER worker A is dead: rows PUBLISHED before the
 *       kill and rows abandoned in {@code CLAIMED} state with unexpired leases.
 *       Worker A's heartbeat row remains {@code RUNNING} (never marked STOPPED).</li>
 *   <li>Start worker B ({@code OutboxRelayWorkerCli}, distinct worker id B, new JVM
 *       instance id) immediately while abandoned leases are still unexpired.
 *       Worker B polls, cannot claim unexpired leases, and reclaims them via the
 *       repository's lease-expiry path once {@code lease_expires_at} passes.</li>
 *   <li>Verify recovery: per-event lease-expiry gating (no premature reclaims),
 *       new claim tokens from append-only {@code event_history} details (not
 *       {@code retry_count}, which lease reclaim intentionally does not bump),
 *       full {@code PUBLISHED} drain, exactly one consumer inbox row and one
 *       {@code consumer_processed_events} business projection row per event, and
 *       zero dead letters.</li>
 *   <li>Count physical Kafka records for the correlation id and run the Phase 1
 *       {@link ReliabilityVerifier} on the same correlation id as an honest
 *       observation (physical duplicates from kill-between-publish-and-markPublished
 *       are reported, never hidden).</li>
 * </ol>
 *
 * <p>Delivery guarantee: at-least-once Kafka delivery with transactional consumer
 * inbox deduplication. Recovery latencies measured here are local/demo wall-clock
 * measurements of one experiment run, not formal Lyapunov stability proofs. No
 * chaos control rows ({@code chaos_commands}) are written by this harness.
 */
public final class WorkerCrashRecoveryEvidenceCli {

    public static final String DEFAULT_REPORT_DIR = "reports/evidence";
    public static final String SCENARIO = "worker-crash-recovery";
    public static final String DELIVERY_GUARANTEE =
        "at-least-once Kafka delivery with transactional inbox deduplication";

    private static final Set<String> VALUE_OPTIONS = Set.of(
        "events", "min-published-before-kill", "min-abandoned-claimed",
        "worker-batch-size", "lease-seconds", "timeout-seconds", "partitions",
        "poll-millis", "heartbeat-seconds", "topic", "consumer-name",
        "group-id", "report-dir", "report-name", "classpath",
        "jdbc-url", "db-user", "db-password", "bootstrap-servers"
    );

    private static final Set<String> ALLOWED_KEYS;

    static {
        Set<String> keys = new HashSet<>(VALUE_OPTIONS);
        keys.add("help");
        keys.add("cleanup");
        ALLOWED_KEYS = Set.copyOf(keys);
    }

    public static void main(String[] args) {
        System.exit(new WorkerCrashRecoveryEvidenceCli().run(args));
    }

    public int run(String[] args) {
        return run(args, System.getenv(), System.out, System.err);
    }

    public int run(
        String[] args,
        Map<String, String> env,
        PrintStream out,
        PrintStream err
    ) {
        final Config config;
        try {
            Map<String, String> options = parse(args);
            config = new Config(options, env);
            if (config.help) {
                printUsage(out);
                return 0;
            }
            config.validateInfra();
        } catch (IllegalArgumentException failure) {
            err.println("worker-crash-evidence: " + failure.getMessage());
            printUsage(err);
            return 2;
        }

        final String classpath;
        try {
            classpath = resolveClasspath(config.classpathLookup(env));
        } catch (IllegalArgumentException failure) {
            err.println("worker-crash-evidence: " + failure.getMessage());
            return 2;
        }

        ChaosController.global().reset();

        Instant startedAt = Instant.now();
        List<EvidenceStep> steps = new ArrayList<>();
        Map<String, Object> summary = new LinkedHashMap<>();
        Map<String, Object> metrics = new LinkedHashMap<>();
        boolean[] passed = {true};

        HikariDataSource dataSource = null;
        AdminClient admin = null;
        Process workerA = null;
        Process workerB = null;
        Process consumerProcess = null;

        Path reportDir = config.reportDir;
        String reportName = config.reportName;
        Path workerALog = reportDir.resolve(reportName + "-worker-a.log");
        Path workerBLog = reportDir.resolve(reportName + "-worker-b.log");
        Path consumerLog = reportDir.resolve(reportName + "-consumer.log");

        metrics.put("correlationId", config.correlationId);
        metrics.put("workerAId", config.workerAId);
        metrics.put("workerBId", config.workerBId);
        metrics.put("consumerName", config.consumerName);
        metrics.put("consumerGroupId", config.groupId);
        metrics.put("topic", config.topic);
        metrics.put("partitions", config.partitions);
        metrics.put("batchSize", config.events);
        metrics.put("leaseSeconds", config.leaseSeconds);
        metrics.put("workerBatchSize", config.workerBatchSize);
        metrics.put("minPublishedBeforeKillThreshold", config.minPublishedBeforeKill);
        metrics.put("minAbandonedClaimedThreshold", config.minAbandonedClaimed);
        metrics.put("deliveryGuarantee", DELIVERY_GUARANTEE);

        summary.put("scenario", "worker crash and lease-based recovery of real relay processes");
        summary.put("deliveryGuarantee", DELIVERY_GUARANTEE);
        summary.put("killMechanism", "Process.destroyForcibly() (OS hard kill, no JVM shutdown hook)");
        summary.put("topic", config.topic);
        summary.put("correlationId", config.correlationId);
        summary.put("batchSize", config.events);

        boolean cleanupOk = false;
        Map<String, Object> cleanupDetails = new LinkedHashMap<>();

        try {
            Files.createDirectories(reportDir);
            HikariConfig hikari = new HikariConfig();
            hikari.setJdbcUrl(config.jdbcUrl);
            hikari.setUsername(config.dbUser);
            hikari.setPassword(config.dbPassword);
            hikari.setMaximumPoolSize(4);
            hikari.setPoolName("lyapunov-crash-harness");
            hikari.setConnectionTimeout(10_000);
            dataSource = new HikariDataSource(hikari);
            SchemaBootstrap.apply(dataSource);

            admin = adminClient(config.bootstrapServers, "crash-evidence-admin-" + config.runToken);

            long activeChaosAtStart = queryLong(
                dataSource,
                "SELECT COUNT(*) FROM chaos_commands WHERE cleared_at IS NULL AND expires_at > clock_timestamp()",
                Map.of()
            );
            metrics.put("activeChaosCommandsAtStart", activeChaosAtStart);

            createTopicIfAbsent(admin, config.topic, config.partitions);
            TopicDescription topicDesc = describeTopic(admin, config.topic);
            int actualPartitions = topicDesc.partitions().size();

            // 1. Enqueue the batch with unique aggregateIds (sequence 1 per aggregate).
            OutboxRepository repository = new OutboxRepository(dataSource);
            Set<UUID> batchIds = new java.util.LinkedHashSet<>();
            for (int i = 0; i < config.events; i++) {
                String aggregateId = "crash-agg-" + config.runToken + "-" + i;
                OutboxEvent row = repository.enqueue(
                    "CRASH_ORDER",
                    aggregateId,
                    "CRASH_ORDER_ITEM_CREATED",
                    "{\"index\":" + i + ",\"correlationId\":\"" + config.correlationId + "\"}",
                    config.correlationId
                );
                batchIds.add(row.id());
            }

            Map<String, Object> enqueueDetails = new LinkedHashMap<>();
            enqueueDetails.put("enqueuedRows", batchIds.size());
            enqueueDetails.put("topic", config.topic);
            enqueueDetails.put("topicPartitions", actualPartitions);
            enqueueDetails.put("correlationId", config.correlationId);
            enqueueDetails.put("activeChaosCommandsAtStart", activeChaosAtStart);
            boolean enqueueOk = batchIds.size() == config.events && actualPartitions == config.partitions;
            record(steps, passed, "topic_created_and_batch_enqueued", enqueueOk, enqueueDetails,
                "Enqueued batch with unique aggregate IDs on a dedicated topic");
            require(enqueueOk, "Batch enqueue or topic partition check failed");

            // 2. Start the real KafkaInboxConsumerCli child JVM.
            consumerProcess = startConsumer(config, consumerLog, classpath);
            boolean consumerBanner = awaitLogContains(
                consumerLog, "Inbox consumer started", Duration.ofSeconds(30), consumerProcess
            );
            require(consumerBanner, "Consumer child process did not start within 30s; see " + consumerLog);

            // 3. Start worker A and wait for its RUNNING heartbeat.
            workerA = startWorker(config, config.workerAId, workerALog, classpath);
            Map<String, Object> heartbeatAStart = awaitHeartbeat(dataSource, config.workerAId, "RUNNING",
                Duration.ofSeconds(30), workerA);

            Map<String, Object> workerAStartDetails = new LinkedHashMap<>();
            workerAStartDetails.put("workerId", config.workerAId);
            workerAStartDetails.put("pid", workerA.pid());
            workerAStartDetails.put("instanceId", heartbeatAStart.get("instance_id"));
            workerAStartDetails.put("alive", workerA.isAlive());
            record(steps, passed, "worker_a_started", workerA.isAlive()
                    && "RUNNING".equals(heartbeatAStart.get("status")),
                workerAStartDetails, "Real OutboxRelayWorkerCli child JVM started with RUNNING heartbeat");
            require(workerA.isAlive(), "Worker A exited before publishing started");

            // 4. Poll DB for the kill window: enough PUBLISHED and enough unexpired CLAIMED leases.
            long triggerDeadline = System.nanoTime() + Duration.ofSeconds(config.timeoutSeconds).toNanos();
            boolean triggerMet = false;
            int triggerPublished = 0;
            int triggerClaimed = 0;
            while (System.nanoTime() < triggerDeadline) {
                Map<String, Object> snap = queryTriggerCounts(dataSource, config.correlationId, config.workerAId);
                triggerPublished = ((Number) snap.get("published")).intValue();
                triggerClaimed = ((Number) snap.get("claimedUnexpired")).intValue();
                if (triggerPublished >= config.minPublishedBeforeKill
                        && triggerClaimed >= config.minAbandonedClaimed) {
                    triggerMet = true;
                    break;
                }
                if (!workerA.isAlive()) {
                    throw new IllegalStateException(
                        "Worker A exited on its own before kill trigger; see " + workerALog);
                }
                Thread.sleep(10);
            }
            require(triggerMet, "Kill trigger window not reached before timeout (published="
                + triggerPublished + ", claimedUnexpired=" + triggerClaimed + ")");

            // 5. Hard kill worker A: destroyForcibly() + waitFor (no JVM shutdown hook).
            boolean aliveAtKillTrigger = workerA.isAlive();
            long killNanos = System.nanoTime();
            if (aliveAtKillTrigger) {
                workerA.destroyForcibly();
            }
            boolean exitedAfterKill = workerA.waitFor(15, TimeUnit.SECONDS);
            long killExitNanos = System.nanoTime();
            boolean aliveAfterKill = workerA.isAlive();
            int workerAExitCode = exitedAfterKill ? workerA.exitValue() : Integer.MIN_VALUE;
            long killToExitMillis = Duration.ofNanos(killExitNanos - killNanos).toMillis();

            // Post-kill outbox snapshot: worker A is dead, so these rows cannot change due to A.
            PostKillSnapshot postKill = readPostKillSnapshot(dataSource, config.correlationId, config.workerAId);

            Map<String, Object> heartbeatAAfterKill = readHeartbeat(dataSource, config.workerAId);
            String heartbeatAStatusAfterKill = String.valueOf(heartbeatAAfterKill.get("status"));
            String workerAInstanceId = String.valueOf(heartbeatAAfterKill.get("instance_id"));
            long heartbeatALastSeenAtKill = ((Number) heartbeatAAfterKill.get("last_seen_ms")).longValue();

            metrics.put("workerAAliveAtKillTrigger", aliveAtKillTrigger);
            metrics.put("workerAAliveAfterKill", aliveAfterKill);
            metrics.put("workerAExitCode", workerAExitCode);
            metrics.put("workerAKillSignalToExitMillis", killToExitMillis);
            metrics.put("workerAHeartbeatStatusAfterKill", heartbeatAStatusAfterKill);
            metrics.put("workerAInstanceId", workerAInstanceId);
            metrics.put("workerADistinctClaimedEvents", postKill.workerADistinctClaimedEvents);
            metrics.put("publishedBeforeKill", postKill.publishedBeforeKillIds.size());
            metrics.put("abandonedClaimedAtKill", postKill.abandonedIds.size());
            metrics.put("unexpiredLeaseCountAtKill", postKill.unexpiredLeaseCountAtKill);
            metrics.put("minLeaseRemainingAtKillMillis", postKill.minLeaseRemainingAtKillMillis);

            int publishedBeforeKill = postKill.publishedBeforeKillIds.size();
            int abandonedAtKill = postKill.abandonedIds.size();

            Map<String, Object> killDetails = new LinkedHashMap<>();
            killDetails.put("aliveAtKillTrigger", aliveAtKillTrigger);
            killDetails.put("aliveAfterKill", aliveAfterKill);
            killDetails.put("exitCode", workerAExitCode);
            killDetails.put("killSignalToExitMillis", killToExitMillis);
            killDetails.put("heartbeatStatusAfterKill", heartbeatAStatusAfterKill);
            killDetails.put("publishedBeforeKill", publishedBeforeKill);
            killDetails.put("abandonedClaimedAtKill", abandonedAtKill);
            killDetails.put("unexpiredLeaseCountAtKill", postKill.unexpiredLeaseCountAtKill);
            killDetails.put("minLeaseRemainingAtKillMillis", postKill.minLeaseRemainingAtKillMillis);
            killDetails.put("allAbandonedClaimedByA", postKill.allAbandonedClaimedByA);
            killDetails.put("allAbandonedHaveClaimToken", postKill.allAbandonedHaveClaimToken);

            boolean killOk = aliveAtKillTrigger
                && !aliveAfterKill
                && exitedAfterKill
                && workerAExitCode != 0
                && killToExitMillis >= 0
                && "RUNNING".equals(heartbeatAStatusAfterKill)
                && !workerAInstanceId.isBlank()
                && !"null".equals(workerAInstanceId)
                && publishedBeforeKill >= config.minPublishedBeforeKill
                && abandonedAtKill >= config.minAbandonedClaimed
                && publishedBeforeKill + abandonedAtKill <= config.events
                && postKill.unexpiredLeaseCountAtKill == abandonedAtKill
                && postKill.minLeaseRemainingAtKillMillis > 0
                && postKill.allAbandonedClaimedByA
                && postKill.allAbandonedHaveClaimToken
                && postKill.workerADistinctClaimedEvents >= publishedBeforeKill + abandonedAtKill;
            record(steps, passed, "worker_a_hard_killed_with_unexpired_claims", killOk, killDetails,
                "Hard-killed worker A via Process.destroyForcibly() without shutdown hook while leases remained");
            require(killOk, "Hard kill did not produce expected unexpired abandoned claims");

            // 6. Start worker B immediately (distinct worker id, fresh JVM instance id).
            workerB = startWorker(config, config.workerBId, workerBLog, classpath);

            long recoveryDeadline = System.nanoTime() + Duration.ofSeconds(config.timeoutSeconds).toNanos();
            Long firstReclaimNanos = null;
            Long allPublishedNanos = null;
            int outboxPublished = 0;
            int outboxPending = 0;
            int outboxClaimed = 0;
            int outboxOther = 0;
            while (System.nanoTime() < recoveryDeadline) {
                if (!workerB.isAlive()) {
                    throw new IllegalStateException("Worker B exited during recovery; see " + workerBLog);
                }
                OutboxStatusCounts counts = readOutboxStatusCounts(dataSource, config.correlationId);
                outboxPublished = counts.published;
                outboxPending = counts.pending;
                outboxClaimed = counts.claimed;
                outboxOther = counts.other;

                if (firstReclaimNanos == null) {
                    long bClaims = queryLong(dataSource,
                        "SELECT COUNT(DISTINCT event_id) FROM event_history "
                            + "WHERE action = 'EVENT_CLAIMED' AND worker_id = ? AND correlation_id = ?",
                        Map.of("worker", config.workerBId, "correlation", config.correlationId));
                    if (bClaims > 0) {
                        firstReclaimNanos = System.nanoTime();
                    }
                }

                if (outboxPublished == config.events
                        && outboxPending == 0
                        && outboxClaimed == 0
                        && outboxOther == 0) {
                    allPublishedNanos = System.nanoTime();
                    break;
                }
                Thread.sleep(40);
            }
            require(allPublishedNanos != null,
                "Worker B did not drain outbox batch before timeout (published=" + outboxPublished + ")");
            require(firstReclaimNanos != null, "Worker B never claimed any event");

            long killToFirstReclaimMillis = Duration.ofNanos(firstReclaimNanos - killNanos).toMillis();
            long killToAllPublishedMillis = Duration.ofNanos(allPublishedNanos - killNanos).toMillis();

            // Reclaim forensics from append-only event_history (claim_token survives PUBLISHED nulling here).
            ReclaimForensics forensics = readReclaimForensics(
                dataSource, config.correlationId, config.workerBId,
                postKill
            );

            metrics.put("prematureReclaimCount", forensics.prematureReclaimCount);
            metrics.put("abandonedReclaimedByWorkerB", forensics.abandonedReclaimedByB);
            metrics.put("abandonedWithNewClaimToken", forensics.abandonedWithNewClaimToken);
            metrics.put("publishedBeforeKillReclaimedByB", forensics.publishedBeforeKillReclaimedByB);
            metrics.put("killToFirstReclaimByBMillis", killToFirstReclaimMillis);
            metrics.put("killToAllOutboxPublishedMillis", killToAllPublishedMillis);
            metrics.put("minReclaimTimestampMinusLeaseExpiryMillis",
                forensics.minReclaimTimestampMinusLeaseExpiryMillis);
            metrics.put("outboxPublishedCount", outboxPublished);
            metrics.put("outboxPendingCount", outboxPending);
            metrics.put("outboxClaimedCount", outboxClaimed);
            metrics.put("outboxOtherStatusCount", outboxOther);

            Map<String, Object> reclaimDetails = new LinkedHashMap<>();
            reclaimDetails.put("abandonedAtKill", abandonedAtKill);
            reclaimDetails.put("abandonedReclaimedByWorkerB", forensics.abandonedReclaimedByB);
            reclaimDetails.put("abandonedWithNewClaimToken", forensics.abandonedWithNewClaimToken);
            reclaimDetails.put("prematureReclaimCount", forensics.prematureReclaimCount);
            reclaimDetails.put("publishedBeforeKillReclaimedByB", forensics.publishedBeforeKillReclaimedByB);
            reclaimDetails.put("minReclaimTimestampMinusLeaseExpiryMillis",
                forensics.minReclaimTimestampMinusLeaseExpiryMillis);
            reclaimDetails.put("killToFirstReclaimByBMillis", killToFirstReclaimMillis);

            Map<String, Object> heartbeatB = awaitHeartbeat(dataSource, config.workerBId, null,
                Duration.ofSeconds(10), workerB);
            String workerBInstanceId = String.valueOf(heartbeatB.get("instance_id"));
            metrics.put("workerBInstanceId", workerBInstanceId);

            boolean reclaimOk = forensics.prematureReclaimCount == 0
                && forensics.abandonedReclaimedByB == abandonedAtKill
                && forensics.abandonedWithNewClaimToken == abandonedAtKill
                && forensics.publishedBeforeKillReclaimedByB == 0
                && killToFirstReclaimMillis >= 0
                && workerBInstanceId != null
                && !workerBInstanceId.isBlank()
                && !"null".equals(workerBInstanceId)
                && !workerBInstanceId.equals(workerAInstanceId);
            record(steps, passed, "worker_b_reclaimed_expired_leases_with_fencing_tokens", reclaimOk,
                reclaimDetails,
                "Reclaimed via lease expiry (claim token rotated, retry_count not relied upon); "
                    + "no pre-expiry steals within transaction timestamp tolerance");
            require(reclaimOk, "Lease reclaim verification failed");

            // 7. Stop worker B cleanly now that outbox is drained; check worker A heartbeat stayed frozen.
            stopProcessQuietly(workerB);
            workerB = null;

            long eventHistoryPublished = queryLong(
                dataSource,
                "SELECT COUNT(*) FROM event_history WHERE action = 'EVENT_PUBLISHED' AND correlation_id = ?",
                Map.of("correlation", config.correlationId)
            );
            int eventHistoryPublishedRows = (int) eventHistoryPublished;
            metrics.put("eventHistoryPublishedRowsForBatch", eventHistoryPublishedRows);

            Map<String, Object> heartbeatAEnd = readHeartbeat(dataSource, config.workerAId);
            long heartbeatALastSeenAtEnd = ((Number) heartbeatAEnd.get("last_seen_ms")).longValue();
            boolean heartbeatFrozen = heartbeatALastSeenAtKill == heartbeatALastSeenAtEnd;
            metrics.put("workerAHeartbeatFrozenAfterKill", heartbeatFrozen);
            metrics.put("workerAHeartbeatStatusAtEnd", String.valueOf(heartbeatAEnd.get("status")));

            Map<String, Object> drainDetails = new LinkedHashMap<>();
            drainDetails.put("outboxPublishedCount", outboxPublished);
            drainDetails.put("outboxPendingCount", outboxPending);
            drainDetails.put("outboxClaimedCount", outboxClaimed);
            drainDetails.put("outboxOtherStatusCount", outboxOther);
            drainDetails.put("eventHistoryPublishedRowsForBatch", eventHistoryPublishedRows);
            drainDetails.put("killToFirstReclaimByBMillis", killToFirstReclaimMillis);
            drainDetails.put("killToAllOutboxPublishedMillis", killToAllPublishedMillis);
            drainDetails.put("workerAHeartbeatFrozenAfterKill", heartbeatFrozen);

            boolean drainOk = outboxPublished == config.events
                && outboxPending == 0
                && outboxClaimed == 0
                && outboxOther == 0
                && eventHistoryPublishedRows == config.events
                && killToAllPublishedMillis >= killToFirstReclaimMillis - 500
                && heartbeatFrozen
                && "RUNNING".equals(String.valueOf(heartbeatAEnd.get("status")));
            record(steps, passed, "outbox_drained_and_dead_worker_heartbeat_frozen", drainOk, drainDetails,
                "All expected events reached PUBLISHED exactly once in event_history; killed worker "
                    + "heartbeat was never marked STOPPED and never updated again");
            require(drainOk, "Outbox drain or heartbeat freeze verification failed");

            // 8. Consumer business-effect convergence and consumer group offset catch-up.
            Set<TopicPartition> topicPartitions = topicPartitions(topicDesc, config.topic);
            long consumerDeadline = System.nanoTime() + Duration.ofSeconds(config.timeoutSeconds).toNanos();
            ConsumerCounts consumerCounts = null;
            int partitionsCaughtUp = 0;
            int processedMatchingBatch = 0;
            while (System.nanoTime() < consumerDeadline) {
                if (!consumerProcess.isAlive()) {
                    throw new IllegalStateException("Consumer process exited before convergence; see "
                        + consumerLog);
                }
                consumerCounts = readConsumerCounts(dataSource, config.consumerName);
                partitionsCaughtUp = countPartitionsCaughtUp(admin, config.groupId, topicPartitions);
                processedMatchingBatch = countProcessedMatchingBatch(
                    dataSource, config.consumerName, batchIds);
                if (consumerCounts.processedInboxRows == config.events
                        && consumerCounts.businessEffectRows == config.events
                        && consumerCounts.deadLetterRows == 0
                        && partitionsCaughtUp == config.partitions
                        && processedMatchingBatch == config.events) {
                    break;
                }
                Thread.sleep(100);
            }
            consumerCounts = readConsumerCounts(dataSource, config.consumerName);
            partitionsCaughtUp = countPartitionsCaughtUp(admin, config.groupId, topicPartitions);
            processedMatchingBatch = countProcessedMatchingBatch(
                dataSource, config.consumerName, batchIds);

            metrics.put("consumerBusinessEffectRows", consumerCounts.businessEffectRows);
            metrics.put("consumerDistinctBusinessEffectEventIds", consumerCounts.distinctBusinessEffectEventIds);
            metrics.put("consumerInboxRows", consumerCounts.inboxRows);
            metrics.put("consumerProcessedInboxRows", consumerCounts.processedInboxRows);
            metrics.put("consumerDeadLetterRows", consumerCounts.deadLetterRows);
            metrics.put("consumerGroupPartitionsCaughtUp", partitionsCaughtUp);
            metrics.put("consumerProcessedMatchingBatchIds", processedMatchingBatch);

            Map<String, Object> consumerDetails = new LinkedHashMap<>();
            consumerDetails.put("businessEffectRows", consumerCounts.businessEffectRows);
            consumerDetails.put("distinctBusinessEffectEventIds", consumerCounts.distinctBusinessEffectEventIds);
            consumerDetails.put("inboxRows", consumerCounts.inboxRows);
            consumerDetails.put("processedInboxRows", consumerCounts.processedInboxRows);
            consumerDetails.put("deadLetterRows", consumerCounts.deadLetterRows);
            consumerDetails.put("partitionsCaughtUp", partitionsCaughtUp);
            consumerDetails.put("partitions", config.partitions);
            consumerDetails.put("processedMatchingBatchIds", processedMatchingBatch);

            boolean consumerOk = consumerCounts.businessEffectRows == config.events
                && consumerCounts.distinctBusinessEffectEventIds == config.events
                && consumerCounts.inboxRows == config.events
                && consumerCounts.processedInboxRows == config.events
                && consumerCounts.deadLetterRows == 0
                && partitionsCaughtUp == config.partitions
                && processedMatchingBatch == config.events;
            record(steps, passed, "consumer_inbox_and_business_effects_converged_once_per_event",
                consumerOk, consumerDetails,
                "Transactional inbox guarantees one committed business projection per event_id despite any "
                    + "at-least-once Kafka duplicates produced by the crash");
            require(consumerOk, "Consumer business effects did not converge to one per event");

            // 9. Physical Kafka copies and Phase 1 ReliabilityVerifier observation.
            KafkaObservation kafkaObs = inspectPhysicalKafka(
                config, topicPartitions, batchIds, correlationHeaderValue(config.correlationId));
            metrics.put("physicalKafkaRecordsForBatch", kafkaObs.physicalRecordsForBatch);
            metrics.put("kafkaDistinctEventIds", kafkaObs.distinctEventIds);
            metrics.put("kafkaUnknownEventIdsForCorrelation", kafkaObs.unknownEventIdsForCorrelation);
            long extraCopies = kafkaObs.physicalRecordsForBatch - config.events;
            metrics.put("extraPhysicalKafkaCopies", extraCopies);

            Map<String, String> verifierFields = runPhase1Verifier(config);
            int verifierExitCode = Integer.parseInt(verifierFields.get("__exitCode"));
            int verifierExpected = parseIntField(verifierFields, "Expected events");
            int verifierMissing = parseIntField(verifierFields, "Missing");
            int verifierDuplicates = parseIntField(verifierFields, "Duplicates");
            int verifierOrdering = parseIntField(verifierFields, "Ordering issues");
            int verifierUnexpected = parseIntField(verifierFields, "Unexpected");
            int verifierOutsideRetention = parseIntField(verifierFields, "Outside Kafka retention");
            boolean verifierReliable = Boolean.parseBoolean(verifierFields.get("RELIABLE"));
            String verifierRawVerdict = verifierFields.getOrDefault("Verdict", "UNKNOWN");
            String verifierVerdict = verifierReliable ? "PASS" : "FAIL";

            metrics.put("verifierExpected", verifierExpected);
            metrics.put("verifierMissing", verifierMissing);
            metrics.put("verifierDuplicates", verifierDuplicates);
            metrics.put("verifierOrderingIssues", verifierOrdering);
            metrics.put("verifierUnexpected", verifierUnexpected);
            metrics.put("verifierOutsideRetention", verifierOutsideRetention);
            metrics.put("verifierReliable", verifierReliable);
            metrics.put("verifierExitCode", verifierExitCode);
            metrics.put("verifierVerdict", verifierVerdict);
            metrics.put("verifierRawVerdict", verifierRawVerdict);

            Map<String, Object> kafkaDetails = new LinkedHashMap<>();
            kafkaDetails.put("physicalKafkaRecordsForBatch", kafkaObs.physicalRecordsForBatch);
            kafkaDetails.put("extraPhysicalKafkaCopies", extraCopies);
            kafkaDetails.put("kafkaDistinctEventIds", kafkaObs.distinctEventIds);
            kafkaDetails.put("kafkaUnknownEventIdsForCorrelation", kafkaObs.unknownEventIdsForCorrelation);
            kafkaDetails.put("verifierRawVerdict", verifierRawVerdict);
            kafkaDetails.put("verifierReliable", verifierReliable);
            kafkaDetails.put("verifierDuplicates", verifierDuplicates);
            kafkaDetails.put("verifierMissing", verifierMissing);

            boolean kafkaOk = kafkaObs.physicalRecordsForBatch >= config.events
                && extraCopies == kafkaObs.physicalRecordsForBatch - config.events
                && kafkaObs.distinctEventIds == config.events
                && kafkaObs.unknownEventIdsForCorrelation == 0
                && verifierExpected == config.events
                && verifierMissing == 0
                && verifierUnexpected == 0
                && verifierOrdering == 0
                && verifierOutsideRetention == 0
                && verifierReliable == (verifierExitCode == 0)
                && verifierVerdict.equals(verifierReliable ? "PASS" : "FAIL")
                && (verifierDuplicates == 0) == verifierReliable;
            record(steps, passed, "physical_kafka_copies_and_live_verifier_observed", kafkaOk, kafkaDetails,
                "Observed physical Kafka copies honestly; ReliabilityVerifier PASS iff no duplicates/missing/"
                    + "unexpected/ordering issues, while inbox still yields one business effect per event");
            require(kafkaOk, "Physical Kafka / live verifier observation invariants failed");

            summary.put("publishedBeforeKill", publishedBeforeKill);
            summary.put("abandonedClaimedAtKill", abandonedAtKill);
            summary.put("abandonedReclaimedByWorkerB", forensics.abandonedReclaimedByB);
            summary.put("prematureReclaimCount", forensics.prematureReclaimCount);
            summary.put("killToFirstReclaimByBMillis", killToFirstReclaimMillis);
            summary.put("killToAllOutboxPublishedMillis", killToAllPublishedMillis);
            summary.put("physicalKafkaRecordsForBatch", kafkaObs.physicalRecordsForBatch);
            summary.put("extraPhysicalKafkaCopies", extraCopies);
            summary.put("businessEffectsPerEvent", 1);
            summary.put("verifierRawVerdict", verifierRawVerdict);
        } catch (Exception failure) {
            passed[0] = false;
            record(steps, passed, "scenario_error", false,
                Map.of(
                    "type", failure.getClass().getSimpleName(),
                    "message", String.valueOf(failure.getMessage())
                ),
                "The worker crash and recovery scenario could not be completed");
            err.println("worker-crash-evidence: " + failure);
        } finally {
            stopProcessQuietly(consumerProcess);
            stopProcessQuietly(workerB);
            stopProcessQuietly(workerA);
            if (config.cleanup && dataSource != null) {
                try {
                    cleanupDetails.putAll(cleanupRun(dataSource, admin, config));
                    cleanupOk = !cleanupDetails.containsKey("cleanupError");
                    if (!cleanupOk) {
                        passed[0] = false;
                    }
                } catch (Exception cleanupFailure) {
                    cleanupOk = false;
                    cleanupDetails.put("cleanupError", String.valueOf(cleanupFailure.getMessage()));
                    passed[0] = false;
                }
            }
            closeQuietly(admin);
            closeQuietly(dataSource);
            ChaosController.global().reset();
        }

        metrics.put("cleanupPerformed", config.cleanup && cleanupOk);
        if (config.cleanup) {
            metrics.put("cleanup", cleanupDetails);
            summary.put("cleanupPerformed", cleanupOk);
            steps.add(cleanupOk
                ? EvidenceStep.passed("cleanup", Instant.now(), cleanupDetails,
                    "Removed only this run's database rows, consumer group offsets and per-run topic")
                : EvidenceStep.failed("cleanup", Instant.now(), cleanupDetails,
                    "Scoped cleanup of this run's rows or Kafka resources failed"));
        }

        String verdict = passed[0] ? EvidenceReport.PASS : EvidenceReport.FAIL;
        EvidenceReport report = new EvidenceReport(
            SCENARIO, startedAt, Instant.now(), verdict, summary, metrics, steps
        );

        try {
            List<Path> written = report.write(config.reportDir, config.reportName);
            out.println("Evidence verdict: " + verdict);
            out.println("Worker A hard-kill: publishedBeforeKill=" + metrics.get("publishedBeforeKill")
                + ", abandonedClaimedAtKill=" + metrics.get("abandonedClaimedAtKill")
                + ", exitCode=" + metrics.get("workerAExitCode"));
            out.println("Recovery by Worker B: reclaimed=" + metrics.get("abandonedReclaimedByWorkerB")
                + ", killToFirstReclaimMs=" + metrics.get("killToFirstReclaimByBMillis")
                + ", killToAllPublishedMs=" + metrics.get("killToAllOutboxPublishedMillis"));
            out.println("Consumer business effects: rows=" + metrics.get("consumerBusinessEffectRows")
                + ", physicalKafkaCopies=" + metrics.get("physicalKafkaRecordsForBatch")
                + ", extraCopies=" + metrics.get("extraPhysicalKafkaCopies")
                + ", verifier=" + metrics.get("verifierRawVerdict"));
            for (Path path : written) {
                out.println("Evidence written: " + path);
            }
        } catch (IOException failure) {
            err.println("worker-crash-evidence: failed to write report: " + failure.getMessage());
            return 1;
        }

        return passed[0] ? 0 : 1;
    }

    // ------------------------------------------------------------------
    // Pure helpers (unit tested)
    // ------------------------------------------------------------------

    /**
     * Counts reclaims whose recorded timestamp precedes the event's lease expiry
     * by more than {@code toleranceMillis}.
     */
    static int countPrematureReclaims(
        Map<UUID, Instant> leaseExpiries,
        Map<UUID, Instant> reclaimTimestamps,
        long toleranceMillis
    ) {
        Objects.requireNonNull(leaseExpiries, "leaseExpiries must not be null");
        Objects.requireNonNull(reclaimTimestamps, "reclaimTimestamps must not be null");
        if (toleranceMillis < 0) {
            throw new IllegalArgumentException("toleranceMillis must be non-negative");
        }
        int premature = 0;
        for (Map.Entry<UUID, Instant> entry : reclaimTimestamps.entrySet()) {
            UUID eventId = entry.getKey();
            if (!leaseExpiries.containsKey(eventId)) {
                throw new IllegalArgumentException(
                    "Reclaim timestamp recorded for unknown event id: " + eventId);
            }
            Instant leaseExpiry = leaseExpiries.get(eventId);
            Instant reclaimAt = entry.getValue();
            if (leaseExpiry == null || reclaimAt == null) {
                throw new IllegalArgumentException("Lease expiry and reclaim timestamp must not be null");
            }
            Instant earliestAllowed = leaseExpiry.minusMillis(toleranceMillis);
            if (reclaimAt.isBefore(earliestAllowed)) {
                premature++;
            }
        }
        return premature;
    }

    /**
     * Resolves the classpath for child worker/consumer JVMs.
     */
    static String resolveClasspath(Map<String, String> options) {
        String explicit = options.get("classpath");
        if (explicit != null && !explicit.isBlank()) {
            return explicit;
        }
        String envCp = options.get("LYAPUNOV_CLASSPATH");
        if (envCp != null && !envCp.isBlank()) {
            return envCp;
        }

        // Surefire exposes the exact test classpath (target/classes + dependencies)
        // even when `mvn test` has not packaged a shade jar or when an older shade jar exists.
        String surefireCp = System.getProperty("surefire.test.class.path");
        if (surefireCp != null && !surefireCp.isBlank()) {
            return surefireCp;
        }

        String javaCp = System.getProperty("java.class.path", "");
        Path classesDir = Path.of("target", "classes").toAbsolutePath().normalize();
        boolean targetExists = Files.isDirectory(Path.of("target"));
        boolean javaCpHasClasses = javaCp.contains("classes");

        if (!javaCp.isBlank()) {
            if (javaCpHasClasses || !targetExists || !Files.isDirectory(classesDir)) {
                return javaCp;
            }
            if (!javaCp.endsWith("-all.jar")) {
                return classesDir + java.io.File.pathSeparator + javaCp;
            }
            return javaCp;
        }

        if (targetExists) {
            try (Stream<Path> jars = Files.list(Path.of("target"))) {
                String jar = jars
                    .filter(path -> path.getFileName().toString().endsWith("-all.jar"))
                    .sorted()
                    .reduce((first, second) -> second)
                    .map(Path::toAbsolutePath)
                    .map(Path::toString)
                    .orElse(null);
                if (jar != null) {
                    return Files.isDirectory(classesDir)
                        ? classesDir + java.io.File.pathSeparator + jar
                        : jar;
                }
            } catch (IOException failure) {
                throw new IllegalArgumentException(
                    "Unable to inspect target/ for child classpath: " + failure.getMessage(), failure);
            }
        }
        throw new IllegalArgumentException(
            "Unable to resolve child JVM classpath; pass --classpath or set LYAPUNOV_CLASSPATH");
    }

    // ------------------------------------------------------------------
    // Argument parsing and configuration
    // ------------------------------------------------------------------

    private static Map<String, String> parse(String[] args) {
        Map<String, String> options = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg == null) {
                throw new IllegalArgumentException("Arguments must not be null");
            }
            if ("--help".equals(arg) || "-h".equals(arg)) {
                putUnique(options, "help", "true");
            } else if ("--cleanup".equals(arg)) {
                putUnique(options, "cleanup", "true");
            } else if (arg.startsWith("--")) {
                String body = arg.substring(2);
                int eq = body.indexOf('=');
                String key;
                String value;
                if (eq >= 0) {
                    key = body.substring(0, eq);
                    value = body.substring(eq + 1);
                } else {
                    key = body;
                    if (!VALUE_OPTIONS.contains(key)) {
                        throw new IllegalArgumentException("Unknown option: --" + key);
                    }
                    if (i + 1 >= args.length || args[i + 1] == null || args[i + 1].startsWith("--")) {
                        throw new IllegalArgumentException("Option --" + key + " requires a value");
                    }
                    value = args[++i];
                }
                if (!ALLOWED_KEYS.contains(key) || "help".equals(key)) {
                    throw new IllegalArgumentException("Unknown or invalid option: --" + key);
                }
                if (value.isBlank()) {
                    throw new IllegalArgumentException("Option --" + key + " value must not be blank");
                }
                putUnique(options, key, value);
            } else {
                throw new IllegalArgumentException("Unexpected argument: " + arg);
            }
        }
        return options;
    }

    private static void putUnique(Map<String, String> map, String key, String value) {
        if (map.putIfAbsent(key, value) != null) {
            throw new IllegalArgumentException("Duplicate option: --" + key);
        }
    }

    private static final class Config {
        final boolean help;
        final boolean cleanup;
        final int events;
        final int minPublishedBeforeKill;
        final int minAbandonedClaimed;
        final int workerBatchSize;
        final int leaseSeconds;
        final long timeoutSeconds;
        final int partitions;
        final long pollMillis;
        final long heartbeatSeconds;
        final String topic;
        final boolean topicExplicit;
        final String consumerName;
        final String groupId;
        final Path reportDir;
        final String reportName;
        final String explicitClasspath;
        final String jdbcUrl;
        final String dbUser;
        final String dbPassword;
        final String bootstrapServers;
        final String runToken = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        final String correlationId;
        final String workerAId;
        final String workerBId;

        Config(Map<String, String> o, Map<String, String> env) {
            this.help = o.containsKey("help");
            this.cleanup = parseBooleanFlag(o.get("cleanup"), "cleanup");
            this.events = parseInt(o.get("events"), 200, "events");
            this.minPublishedBeforeKill = parseInt(o.get("min-published-before-kill"), 5,
                "min-published-before-kill");
            this.minAbandonedClaimed = parseInt(o.get("min-abandoned-claimed"), 50,
                "min-abandoned-claimed");
            this.workerBatchSize = parseInt(o.get("worker-batch-size"), 100, "worker-batch-size");
            this.leaseSeconds = parseInt(o.get("lease-seconds"), 5, "lease-seconds");
            this.timeoutSeconds = parseInt(o.get("timeout-seconds"), 90, "timeout-seconds");
            this.partitions = parseInt(o.get("partitions"), 3, "partitions");
            this.pollMillis = parseInt(o.get("poll-millis"), 50, "poll-millis");
            this.heartbeatSeconds = parseInt(o.get("heartbeat-seconds"), 1, "heartbeat-seconds");

            this.topicExplicit = o.containsKey("topic");
            this.topic = o.getOrDefault("topic", "lyapunov-crash-" + runToken);
            this.consumerName = o.getOrDefault("consumer-name", "lyapunov-crash-consumer-" + runToken);
            this.groupId = o.getOrDefault("group-id", "lyapunov-crash-group-" + runToken);
            this.reportDir = Path.of(o.getOrDefault("report-dir", DEFAULT_REPORT_DIR));
            this.reportName = o.getOrDefault("report-name", "worker-crash-recovery");
            this.explicitClasspath = o.get("classpath");

            this.jdbcUrl = o.getOrDefault("jdbc-url", Env.get(env, "LYAPUNOV_JDBC_URL",
                Env.get(env, "LYAPUNOV_DB_URL", null)));
            this.dbUser = o.getOrDefault("db-user", Env.get(env, "LYAPUNOV_DB_USER", null));
            this.dbPassword = o.getOrDefault("db-password", Env.get(env, "LYAPUNOV_DB_PASSWORD", null));
            this.bootstrapServers = o.getOrDefault("bootstrap-servers",
                Env.get(env, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));

            this.correlationId = "crash-" + UUID.randomUUID();
            this.workerAId = "lyapunov-crash-a-" + runToken;
            this.workerBId = "lyapunov-crash-b-" + runToken;

            if (events <= 0) {
                throw new IllegalArgumentException("--events must be positive");
            }
            if (minPublishedBeforeKill < 1) {
                throw new IllegalArgumentException("--min-published-before-kill must be >= 1");
            }
            if (minAbandonedClaimed < 1) {
                throw new IllegalArgumentException("--min-abandoned-claimed must be >= 1");
            }
            if (minPublishedBeforeKill + minAbandonedClaimed > events) {
                throw new IllegalArgumentException(
                    "--min-published-before-kill + --min-abandoned-claimed must not exceed --events");
            }
            if (workerBatchSize < minPublishedBeforeKill + minAbandonedClaimed) {
                throw new IllegalArgumentException(
                    "--worker-batch-size must be >= min-published-before-kill + min-abandoned-claimed "
                        + "so a single worker claim batch can hold both at once");
            }
            if (leaseSeconds < 2) {
                throw new IllegalArgumentException("--lease-seconds must be >= 2");
            }
            if (timeoutSeconds < 1) {
                throw new IllegalArgumentException("--timeout-seconds must be >= 1");
            }
            if (partitions < 1 || partitions > 100) {
                throw new IllegalArgumentException("--partitions must be between 1 and 100");
            }
            if (pollMillis < 1) {
                throw new IllegalArgumentException("--poll-millis must be positive");
            }
            if (heartbeatSeconds < 1) {
                throw new IllegalArgumentException("--heartbeat-seconds must be positive");
            }
            for (Map.Entry<String, String> entry : o.entrySet()) {
                if (entry.getValue().isBlank()) {
                    throw new IllegalArgumentException("--" + entry.getKey() + " value must not be blank");
                }
            }
            if (!reportName.matches("[A-Za-z0-9][A-Za-z0-9._-]*")) {
                throw new IllegalArgumentException(
                    "--report-name must be a simple file base name ([A-Za-z0-9._-]) without path separators");
            }
        }

        void validateInfra() {
            if (jdbcUrl == null || jdbcUrl.isBlank()) {
                throw new IllegalArgumentException(
                    "Missing JDBC URL: set LYAPUNOV_JDBC_URL (or --jdbc-url)");
            }
            if (dbUser == null || dbUser.isBlank()) {
                throw new IllegalArgumentException("Missing LYAPUNOV_DB_USER (or --db-user)");
            }
            if (dbPassword == null) {
                throw new IllegalArgumentException("Missing LYAPUNOV_DB_PASSWORD (or --db-password)");
            }
            if (bootstrapServers == null || bootstrapServers.isBlank()) {
                throw new IllegalArgumentException("Missing KAFKA_BOOTSTRAP_SERVERS");
            }
        }

        Map<String, String> classpathLookup(Map<String, String> env) {
            Map<String, String> map = new HashMap<>();
            if (explicitClasspath != null) {
                map.put("classpath", explicitClasspath);
            }
            String envCp = env.get("LYAPUNOV_CLASSPATH");
            if (envCp != null && !envCp.isBlank()) {
                map.put("LYAPUNOV_CLASSPATH", envCp);
            }
            return map;
        }
    }

    private static int parseInt(String raw, int fallback, String name) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException("--" + name + " must be an integer, got: " + raw);
        }
    }

    private static boolean parseBooleanFlag(String raw, String name) {
        if (raw == null) {
            return false;
        }
        if ("true".equalsIgnoreCase(raw.trim())) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw.trim())) {
            return false;
        }
        throw new IllegalArgumentException("--" + name + " must be true or false, got: " + raw);
    }

    private static void printUsage(PrintStream out) {
        out.println("WorkerCrashRecoveryEvidenceCli — real OS-process worker crash and lease recovery evidence");
        out.println("Launches OutboxRelayWorkerCli child JVMs and hard-kills worker A via Process.destroyForcibly()");
        out.println("mid-flight with unexpired CLAIMED outbox leases, then restarts a fresh worker B process.");
        out.println();
        out.println("Usage: java -cp <classpath> com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli [options]");
        out.println("  --events <n>                      Batch size (default 200, > 0)");
        out.println("  --min-published-before-kill <n>   Minimum PUBLISHED rows at kill trigger (default 5, >= 1)");
        out.println("  --min-abandoned-claimed <n>       Minimum unexpired CLAIMED rows at kill (default 50, >= 1)");
        out.println("  --worker-batch-size <n>           Relay claim batch size (default 100; must cover minPub+minAbandoned)");
        out.println("  --lease-seconds <n>               Outbox claim lease seconds (default 5, >= 2)");
        out.println("  --timeout-seconds <n>             Per-phase timeout seconds (default 90, >= 1)");
        out.println("  --partitions <n>                  Per-run topic partitions (default 3)");
        out.println("  --poll-millis <n>                 Worker idle poll interval ms (default 50)");
        out.println("  --heartbeat-seconds <n>           Worker heartbeat interval s (default 1)");
        out.println("  --topic <name>                    Topic (default per-run lyapunov-crash-<token>)");
        out.println("  --consumer-name <name>            Consumer inbox name (default per-run unique)");
        out.println("  --group-id <id>                   Consumer group id (default per-run unique)");
        out.println("  --cleanup[=true|false]            Delete only this run's DB rows, group offsets and");
        out.println("                                    auto-created topic afterwards (default false)");
        out.println("  --report-dir <dir>                Report/log directory (default reports/evidence)");
        out.println("  --report-name <base>              Report base name (default worker-crash-recovery)");
        out.println("  --classpath <cp>                  Child JVM classpath (or LYAPUNOV_CLASSPATH)");
        out.println("  --jdbc-url, --db-user, --db-password, --bootstrap-servers  Infra overrides");
        out.println("  --help, -h                        Print help and exit 0 without infrastructure");
        out.println();
        out.println("Environment: LYAPUNOV_JDBC_URL, LYAPUNOV_DB_USER, LYAPUNOV_DB_PASSWORD, KAFKA_BOOTSTRAP_SERVERS.");
        out.println("Exit codes: 0 PASS, 1 FAIL, 2 invalid arguments/configuration.");
    }

    // ------------------------------------------------------------------
    // Child process management
    // ------------------------------------------------------------------

    private static Process startWorker(Config config, String workerId, Path log, String classpath)
        throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
            javaExecutable(),
            "-cp",
            classpath,
            "com.lyapunov.cli.OutboxRelayWorkerCli"
        );
        Map<String, String> env = builder.environment();
        env.put("LYAPUNOV_JDBC_URL", config.jdbcUrl);
        env.put("LYAPUNOV_DB_USER", config.dbUser);
        env.put("LYAPUNOV_DB_PASSWORD", config.dbPassword);
        env.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers);
        env.put("LYAPUNOV_KAFKA_TOPIC", config.topic);
        env.put("LYAPUNOV_WORKER_ID", workerId);
        env.put("LYAPUNOV_WORKER_BATCH_SIZE", Integer.toString(config.workerBatchSize));
        env.put("LYAPUNOV_WORKER_MAX_RETRIES", "8");
        env.put("LYAPUNOV_WORKER_LEASE_SECONDS", Integer.toString(config.leaseSeconds));
        env.put("LYAPUNOV_WORKER_POLL_MILLIS", Long.toString(config.pollMillis));
        env.put("LYAPUNOV_WORKER_BASE_RETRY_DELAY_MILLIS", "200");
        env.put("LYAPUNOV_WORKER_MAX_RETRY_DELAY_SECONDS", "5");
        env.put("LYAPUNOV_WORKER_HEARTBEAT_SECONDS", Long.toString(config.heartbeatSeconds));
        env.put("LYAPUNOV_CHAOS_SYNC_MILLIS", "500");
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.to(log.toFile()));
        return builder.start();
    }

    private static Process startConsumer(Config config, Path log, String classpath)
        throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
            javaExecutable(),
            "-cp",
            classpath,
            "com.lyapunov.cli.KafkaInboxConsumerCli"
        );
        Map<String, String> env = builder.environment();
        env.put("LYAPUNOV_JDBC_URL", config.jdbcUrl);
        env.put("LYAPUNOV_DB_USER", config.dbUser);
        env.put("LYAPUNOV_DB_PASSWORD", config.dbPassword);
        env.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers);
        env.put("LYAPUNOV_KAFKA_TOPIC", config.topic);
        env.put("LYAPUNOV_CONSUMER_GROUP_ID", config.groupId);
        env.put("LYAPUNOV_CONSUMER_NAME", config.consumerName);
        env.put("LYAPUNOV_CONSUMER_POLL_TIMEOUT_MS", "200");
        env.put("LYAPUNOV_CONSUMER_MAX_POLL_RECORDS", "100");
        env.put("LYAPUNOV_CHAOS_SYNC_MILLIS", "500");
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.to(log.toFile()));
        return builder.start();
    }

    private static String javaExecutable() {
        return Path.of(
            System.getProperty("java.home"),
            "bin",
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")
                ? "java.exe" : "java"
        ).toString();
    }

    private static void stopProcessQuietly(Process process) {
        if (process == null) {
            return;
        }
        try {
            if (process.isAlive()) {
                process.destroy();
                if (!process.waitFor(3, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(10, TimeUnit.SECONDS);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }

    private static boolean awaitLogContains(Path log, String marker, Duration timeout, Process process)
        throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(log) && Files.readString(log, StandardCharsets.UTF_8).contains(marker)) {
                return true;
            }
            if (!process.isAlive()) {
                return false;
            }
            Thread.sleep(50);
        }
        return false;
    }

    // ------------------------------------------------------------------
    // SQL observations
    // ------------------------------------------------------------------

    private static Map<String, Object> awaitHeartbeat(
        javax.sql.DataSource dataSource,
        String workerId,
        String requiredStatus,
        Duration timeout,
        Process process
    ) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        Map<String, Object> last = null;
        while (System.nanoTime() < deadline) {
            last = readHeartbeat(dataSource, workerId);
            if (!"missing".equals(last.get("status"))) {
                if (requiredStatus == null || requiredStatus.equals(last.get("status"))) {
                    return last;
                }
            }
            if (!process.isAlive()) {
                throw new IllegalStateException("Process for worker " + workerId + " exited before heartbeat");
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("Timed out waiting for heartbeat of worker " + workerId
            + "; last=" + last);
    }

    private static Map<String, Object> readHeartbeat(javax.sql.DataSource dataSource, String workerId)
        throws SQLException {
        String sql = "SELECT status, instance_id, last_seen_at FROM worker_heartbeats WHERE worker_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, workerId);
            try (ResultSet rs = ps.executeQuery()) {
                Map<String, Object> map = new LinkedHashMap<>();
                if (rs.next()) {
                    map.put("status", rs.getString("status"));
                    map.put("instance_id", rs.getString("instance_id"));
                    Timestamp ts = rs.getTimestamp("last_seen_at");
                    map.put("last_seen_ms", ts == null ? 0L : ts.getTime());
                } else {
                    map.put("status", "missing");
                    map.put("instance_id", "");
                    map.put("last_seen_ms", 0L);
                }
                return map;
            }
        }
    }

    private static Map<String, Object> queryTriggerCounts(
        javax.sql.DataSource dataSource, String correlationId, String workerId
    ) throws SQLException {
        String sql = """
            SELECT
                COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS published,
                COUNT(*) FILTER (
                    WHERE status = 'CLAIMED' AND claimed_by = ? AND lease_expires_at > clock_timestamp()
                ) AS claimed_unexpired
            FROM outbox_events
            WHERE correlation_id = ?
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, workerId);
            ps.setString(2, correlationId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                Map<String, Object> map = new HashMap<>();
                map.put("published", rs.getInt("published"));
                map.put("claimedUnexpired", rs.getInt("claimed_unexpired"));
                return map;
            }
        }
    }

    private static final class PostKillSnapshot {
        final List<UUID> publishedBeforeKillIds = new ArrayList<>();
        final List<UUID> abandonedIds = new ArrayList<>();
        final Map<UUID, String> abandonedTokensAtKill = new HashMap<>();
        final Map<UUID, Instant> abandonedLeaseExpiriesAtKill = new HashMap<>();
        int unexpiredLeaseCountAtKill;
        long minLeaseRemainingAtKillMillis = Long.MAX_VALUE;
        boolean allAbandonedClaimedByA = true;
        boolean allAbandonedHaveClaimToken = true;
        int workerADistinctClaimedEvents;
    }

    private static PostKillSnapshot readPostKillSnapshot(
        javax.sql.DataSource dataSource, String correlationId, String workerAId
    ) throws SQLException {
        PostKillSnapshot snap = new PostKillSnapshot();
        String sql = """
            SELECT id, status, claimed_by, claim_token, lease_expires_at,
                   clock_timestamp() AS db_now
            FROM outbox_events
            WHERE correlation_id = ?
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, correlationId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    UUID id = (UUID) rs.getObject("id");
                    String status = rs.getString("status");
                    if ("PUBLISHED".equals(status)) {
                        snap.publishedBeforeKillIds.add(id);
                    } else if ("CLAIMED".equals(status)) {
                        snap.abandonedIds.add(id);
                        String claimedBy = rs.getString("claimed_by");
                        String token = rs.getString("claim_token");
                        Timestamp expiryTs = rs.getTimestamp("lease_expires_at");
                        Timestamp dbNowTs = rs.getTimestamp("db_now");
                        if (!workerAId.equals(claimedBy)) {
                            snap.allAbandonedClaimedByA = false;
                        }
                        if (token == null || token.isBlank()) {
                            snap.allAbandonedHaveClaimToken = false;
                        }
                        if (token != null) {
                            snap.abandonedTokensAtKill.put(id, token);
                        }
                        if (expiryTs != null && dbNowTs != null) {
                            Instant expiry = expiryTs.toInstant();
                            Instant dbNow = dbNowTs.toInstant();
                            snap.abandonedLeaseExpiriesAtKill.put(id, expiry);
                            if (expiry.isAfter(dbNow)) {
                                snap.unexpiredLeaseCountAtKill++;
                            }
                            long remainingMs = Duration.between(dbNow, expiry).toMillis();
                            snap.minLeaseRemainingAtKillMillis =
                                Math.min(snap.minLeaseRemainingAtKillMillis, remainingMs);
                        } else {
                            snap.unexpiredLeaseCountAtKill = -1;
                        }
                    }
                }
            }
        }
        if (snap.minLeaseRemainingAtKillMillis == Long.MAX_VALUE) {
            snap.minLeaseRemainingAtKillMillis = 0;
        }
        snap.workerADistinctClaimedEvents = (int) queryLong(
            dataSource,
            "SELECT COUNT(DISTINCT event_id) FROM event_history "
                + "WHERE action = 'EVENT_CLAIMED' AND worker_id = ? AND correlation_id = ?",
            Map.of("worker", workerAId, "correlation", correlationId)
        );
        return snap;
    }

    private record OutboxStatusCounts(int published, int pending, int claimed, int other) {}

    private static OutboxStatusCounts readOutboxStatusCounts(
        javax.sql.DataSource dataSource, String correlationId
    ) throws SQLException {
        String sql = """
            SELECT
                COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS published,
                COUNT(*) FILTER (WHERE status = 'PENDING') AS pending,
                COUNT(*) FILTER (WHERE status = 'CLAIMED') AS claimed,
                COUNT(*) FILTER (WHERE status NOT IN ('PUBLISHED', 'PENDING', 'CLAIMED') OR status IS NULL) AS other
            FROM outbox_events
            WHERE correlation_id = ?
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, correlationId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new OutboxStatusCounts(
                    rs.getInt("published"), rs.getInt("pending"),
                    rs.getInt("claimed"), rs.getInt("other"));
            }
        }
    }

    private static final class ReclaimForensics {
        int prematureReclaimCount;
        int abandonedReclaimedByB;
        int abandonedWithNewClaimToken;
        int publishedBeforeKillReclaimedByB;
        long minReclaimTimestampMinusLeaseExpiryMillis;
    }

    private static ReclaimForensics readReclaimForensics(
        javax.sql.DataSource dataSource,
        String correlationId,
        String workerBId,
        PostKillSnapshot postKill
    ) throws SQLException {
        Map<UUID, Instant> firstReclaimByB = new HashMap<>();
        Map<UUID, List<String>> tokensByEventB = new HashMap<>();

        String sql = """
            SELECT event_id, occurred_at, details->>'claimToken' AS claim_token
            FROM event_history
            WHERE action = 'EVENT_CLAIMED' AND worker_id = ? AND correlation_id = ?
            ORDER BY occurred_at ASC
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, workerBId);
            ps.setString(2, correlationId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    UUID eventId = (UUID) rs.getObject("event_id");
                    Instant occurredAt = rs.getTimestamp("occurred_at").toInstant();
                    firstReclaimByB.putIfAbsent(eventId, occurredAt);
                    String token = rs.getString("claim_token");
                    tokensByEventB.computeIfAbsent(eventId, k -> new ArrayList<>()).add(token);
                }
            }
        }

        Set<UUID> bClaimedIds = firstReclaimByB.keySet();
        ReclaimForensics f = new ReclaimForensics();

        Map<UUID, Instant> reclaimsForAbandoned = new LinkedHashMap<>();
        long minDelta = Long.MAX_VALUE;
        for (UUID id : postKill.abandonedIds) {
            Instant firstReclaim = firstReclaimByB.get(id);
            if (firstReclaim != null) {
                f.abandonedReclaimedByB++;
                reclaimsForAbandoned.put(id, firstReclaim);
                Instant leaseExpiry = postKill.abandonedLeaseExpiriesAtKill.get(id);
                if (leaseExpiry != null) {
                    minDelta = Math.min(minDelta,
                        Duration.between(leaseExpiry, firstReclaim).toMillis());
                }
                List<String> bTokens = tokensByEventB.getOrDefault(id, List.of());
                String aToken = postKill.abandonedTokensAtKill.get(id);
                boolean rotated = bTokens.stream().anyMatch(t -> t != null && !t.equals(aToken));
                if (rotated) {
                    f.abandonedWithNewClaimToken++;
                }
            }
        }
        for (UUID id : postKill.publishedBeforeKillIds) {
            if (bClaimedIds.contains(id)) {
                f.publishedBeforeKillReclaimedByB++;
            }
        }

        f.prematureReclaimCount = countPrematureReclaims(
            postKill.abandonedLeaseExpiriesAtKill, reclaimsForAbandoned, 100);
        f.minReclaimTimestampMinusLeaseExpiryMillis = minDelta == Long.MAX_VALUE ? 0 : minDelta;
        return f;
    }

    private record ConsumerCounts(
        int businessEffectRows,
        int distinctBusinessEffectEventIds,
        int inboxRows,
        int processedInboxRows,
        int deadLetterRows
    ) {}

    private static ConsumerCounts readConsumerCounts(
        javax.sql.DataSource dataSource, String consumerName
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            int businessRows = 0;
            int distinctBusiness = 0;
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) AS c, COUNT(DISTINCT event_id) AS d "
                        + "FROM consumer_processed_events WHERE consumer_name = ?")) {
                ps.setString(1, consumerName);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    businessRows = rs.getInt("c");
                    distinctBusiness = rs.getInt("d");
                }
            }
            int inboxRows = 0;
            int processedInbox = 0;
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) AS c, COUNT(*) FILTER (WHERE processed_at IS NOT NULL) AS p "
                        + "FROM consumer_inbox WHERE consumer_name = ?")) {
                ps.setString(1, consumerName);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    inboxRows = rs.getInt("c");
                    processedInbox = rs.getInt("p");
                }
            }
            int deadLetters = 0;
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM consumer_dead_letters WHERE consumer_name = ?")) {
                ps.setString(1, consumerName);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    deadLetters = rs.getInt(1);
                }
            }
            return new ConsumerCounts(businessRows, distinctBusiness, inboxRows, processedInbox, deadLetters);
        }
    }

    private static int countProcessedMatchingBatch(
        javax.sql.DataSource dataSource, String consumerName, Set<UUID> batchIds
    ) throws SQLException {
        if (batchIds.isEmpty()) {
            return 0;
        }
        int count = 0;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT event_id FROM consumer_processed_events WHERE consumer_name = ?")) {
            ps.setString(1, consumerName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    UUID id = (UUID) rs.getObject(1);
                    if (batchIds.contains(id)) {
                        count++;
                    }
                }
            }
        }
        return count;
    }

    private static long queryLong(
        javax.sql.DataSource dataSource, String sql, Map<String, Object> namedParams
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            if (namedParams.containsKey("worker")) {
                ps.setString(1, (String) namedParams.get("worker"));
                ps.setString(2, (String) namedParams.get("correlation"));
            } else if (namedParams.containsKey("correlation")) {
                ps.setString(1, (String) namedParams.get("correlation"));
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    // ------------------------------------------------------------------
    // Kafka admin, physical record scan, live verifier
    // ------------------------------------------------------------------

    private static AdminClient adminClient(String bootstrapServers, String clientId) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, clientId);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000");
        KafkaClientConfig.applySecurity(props);
        return AdminClient.create(props);
    }

    private static void createTopicIfAbsent(AdminClient admin, String topic, int partitions)
        throws Exception {
        try {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                .all().get(20, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (!(failure.getCause()
                    instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                throw failure;
            }
        }
    }

    private static TopicDescription describeTopic(AdminClient admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(20, TimeUnit.SECONDS).get(topic);
    }

    private static Set<TopicPartition> topicPartitions(TopicDescription desc, String topic) {
        return desc.partitions().stream()
            .map(p -> new TopicPartition(topic, p.partition()))
            .collect(Collectors.toCollection(java.util.LinkedHashSet::new));
    }

    private static int countPartitionsCaughtUp(
        AdminClient admin, String groupId, Set<TopicPartition> partitions
    ) throws Exception {
        Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
        for (TopicPartition tp : partitions) {
            latestSpec.put(tp, OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResultInfo> endOffsets = admin.listOffsets(latestSpec)
            .all().get(15, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
            .partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS);

        int caughtUp = 0;
        for (TopicPartition tp : partitions) {
            ListOffsetsResultInfo end = endOffsets.get(tp);
            OffsetAndMetadata committedOffset = committed.get(tp);
            if (end != null && end.offset() > 0
                    && committedOffset != null
                    && committedOffset.offset() >= end.offset()) {
                caughtUp++;
            }
        }
        return caughtUp;
    }

    private static String correlationHeaderValue(String correlationId) {
        return correlationId;
    }

    private static final class KafkaObservation {
        long physicalRecordsForBatch;
        int distinctEventIds;
        int unknownEventIdsForCorrelation;
    }

    private static KafkaObservation inspectPhysicalKafka(
        Config config,
        Set<TopicPartition> partitions,
        Set<UUID> batchIds,
        String correlationId
    ) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "lyapunov-crash-inspect-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaClientConfig.applySecurity(props);

        Set<String> distinctIds = new HashSet<>();
        long physical = 0;
        int unknown = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            long deadline = System.nanoTime() + Duration.ofSeconds(config.timeoutSeconds).toNanos();
            boolean caughtUp = false;
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> record : records) {
                    String corrHeader = header(record, "lyapunov-correlation-id");
                    if (!correlationId.equals(corrHeader)) {
                        continue;
                    }
                    physical++;
                    String eventIdHeader = header(record, "lyapunov-event-id");
                    UUID eventId = null;
                    try {
                        eventId = eventIdHeader == null ? null : UUID.fromString(eventIdHeader);
                    } catch (IllegalArgumentException ignored) {
                        eventId = null;
                    }
                    if (eventId == null || !batchIds.contains(eventId)) {
                        unknown++;
                    } else {
                        distinctIds.add(eventId.toString());
                    }
                }
                boolean allReachedEnd = true;
                for (TopicPartition tp : partitions) {
                    Long end = endOffsets.get(tp);
                    long pos = consumer.position(tp);
                    if (end == null || pos < end) {
                        allReachedEnd = false;
                        break;
                    }
                }
                if (allReachedEnd) {
                    caughtUp = true;
                    break;
                }
            }
            if (!caughtUp) {
                throw new IllegalStateException("Timed out reading physical Kafka records for crash batch");
            }
        }

        KafkaObservation obs = new KafkaObservation();
        obs.physicalRecordsForBatch = physical;
        obs.distinctEventIds = distinctIds.size();
        obs.unknownEventIdsForCorrelation = unknown;
        return obs;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8).trim();
    }

    private static Map<String, String> runPhase1Verifier(Config config) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("LYAPUNOV_JDBC_URL", config.jdbcUrl);
        env.put("LYAPUNOV_DB_USER", config.dbUser);
        env.put("LYAPUNOV_DB_PASSWORD", config.dbPassword);
        env.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers);
        env.put("LYAPUNOV_KAFKA_TOPIC", config.topic);
        env.put("LYAPUNOV_VERIFIER_CORRELATION_ID", config.correlationId);
        env.put("LYAPUNOV_VERIFIER_GROUP_ID", "lyapunov-verifier-crash-" + UUID.randomUUID());
        env.put("LYAPUNOV_VERIFIER_TIMEOUT_SECONDS", "30");

        java.io.ByteArrayOutputStream outBytes = new java.io.ByteArrayOutputStream();
        java.io.ByteArrayOutputStream errBytes = new java.io.ByteArrayOutputStream();
        int exitCode;
        try (PrintStream vOut = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
             PrintStream vErr = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            exitCode = ReliabilityVerifier.run(new String[0], env, vOut, vErr);
        }

        Map<String, String> fields = new LinkedHashMap<>();
        String text = outBytes.toString(StandardCharsets.UTF_8);
        for (String line : text.split("\\R")) {
            int colon = line.indexOf(':');
            if (colon <= 0) {
                continue;
            }
            String key = line.substring(0, colon).trim();
            String value = line.substring(colon + 1).trim();
            fields.putIfAbsent(key, value);
        }
        fields.put("__exitCode", Integer.toString(exitCode));
        fields.put("__stderr", errBytes.toString(StandardCharsets.UTF_8));
        return fields;
    }

    private static int parseIntField(Map<String, String> fields, String key) {
        String raw = fields.get(key);
        if (raw == null) {
            throw new IllegalStateException("Verifier report missing field: " + key);
        }
        return Integer.parseInt(raw.trim());
    }

    // ------------------------------------------------------------------
    // Scoped cleanup
    // ------------------------------------------------------------------

    private static Map<String, Object> cleanupRun(
        javax.sql.DataSource dataSource,
        AdminClient admin,
        Config config
    ) throws Exception {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("correlationId", config.correlationId);
        details.put("consumerName", config.consumerName);
        details.put("topicExplicitlyProvided", config.topicExplicit);

        String[] deletes = {
            "DELETE FROM consumer_dead_letters WHERE consumer_name = ?",
            "DELETE FROM consumer_inbox WHERE consumer_name = ?",
            "DELETE FROM consumer_processed_events WHERE consumer_name = ?",
            "DELETE FROM event_history WHERE correlation_id = ?",
            "DELETE FROM api_idempotency_keys WHERE event_id IN "
                + "(SELECT id FROM outbox_events WHERE correlation_id = ?)",
            "DELETE FROM outbox_events WHERE correlation_id = ?"
        };

        try (Connection conn = dataSource.getConnection()) {
            boolean originalAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                for (String sql : deletes) {
                    try (PreparedStatement ps = conn.prepareStatement(sql)) {
                        if (sql.contains("consumer_name = ?")) {
                            ps.setString(1, config.consumerName);
                        } else {
                            ps.setString(1, config.correlationId);
                        }
                        ps.executeUpdate();
                    }
                }
                try (PreparedStatement ps = conn.prepareStatement(
                        "DELETE FROM worker_heartbeats WHERE worker_id IN (?, ?)")) {
                    ps.setString(1, config.workerAId);
                    ps.setString(2, config.workerBId);
                    ps.executeUpdate();
                }
                conn.commit();
            } catch (SQLException failure) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                    // keep original failure
                }
                throw failure;
            } finally {
                conn.setAutoCommit(originalAutoCommit);
            }
        }

        if (admin != null) {
            // 1. Delete per-run topic first (when auto-created). Broker-side offset cleanup
            //    for deleted topic partitions does not require waiting for consumer group
            //    session timeout, and cannot hit GroupSubscribedToTopicException.
            if (!config.topicExplicit) {
                try {
                    admin.deleteTopics(List.of(config.topic)).all().get(20, TimeUnit.SECONDS);
                    details.put("deletedTopic", config.topic);
                } catch (ExecutionException failure) {
                    if (!(failure.getCause()
                            instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException)) {
                        throw failure;
                    }
                }
            }

            // 2. Best-effort group removal.
            deleteGroupBestEffort(admin, config.groupId);

            // 3. If topic was explicitly supplied (kept), offsets may remain while group members
            //    are not yet expired; retry deletion/offset cleanup until offsets are gone.
            long offsetsDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (true) {
                Map<TopicPartition, OffsetAndMetadata> remaining = remainingGroupOffsets(admin, config.groupId);
                if (remaining.isEmpty()) {
                    details.put("remainingGroupOffsets", 0);
                    break;
                }
                if (!config.topicExplicit) {
                    // Offsets for deleted topics are purged asynchronously by the group coordinator.
                    if (System.nanoTime() > offsetsDeadline) {
                        throw new IllegalStateException(
                            "Group offsets not purged after topic deletion: " + remaining.size());
                    }
                    deleteGroupBestEffort(admin, config.groupId);
                    Thread.sleep(250);
                    continue;
                }

                Set<TopicPartition> tps = describeTopicPartitionsSafe(admin, config.topic);
                if (!tps.isEmpty()) {
                    try {
                        admin.deleteConsumerGroupOffsets(config.groupId, tps).all().get(10, TimeUnit.SECONDS);
                    } catch (ExecutionException failure) {
                        Throwable cause = failure.getCause();
                        if (cause instanceof org.apache.kafka.common.errors.GroupSubscribedToTopicException
                                || cause instanceof org.apache.kafka.common.errors.GroupNotEmptyException) {
                            deleteGroupBestEffort(admin, config.groupId);
                        } else if (!(cause instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)) {
                            throw failure;
                        }
                    }
                }
                if (System.nanoTime() > offsetsDeadline) {
                    throw new IllegalStateException(
                        "Consumer group offsets still present after cleanup deadline: " + remaining.size());
                }
                Thread.sleep(500);
            }
        }

        details.put("deletedDatabaseRowsScope", "correlation_id and consumer_name and worker ids of this run");
        return details;
    }

    private static void deleteGroupBestEffort(AdminClient admin, String groupId) throws Exception {
        try {
            admin.deleteConsumerGroups(List.of(groupId)).all().get(10, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (!(cause instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)
                    && !(cause instanceof org.apache.kafka.common.errors.GroupNotEmptyException)) {
                throw failure;
            }
        }
    }

    private static Map<TopicPartition, OffsetAndMetadata> remainingGroupOffsets(
        AdminClient admin, String groupId
    ) throws Exception {
        try {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            return offsets == null ? Map.of() : offsets;
        } catch (ExecutionException failure) {
            if (failure.getCause()
                    instanceof org.apache.kafka.common.errors.GroupIdNotFoundException) {
                return Map.of();
            }
            throw failure;
        }
    }

    private static Set<TopicPartition> describeTopicPartitionsSafe(AdminClient admin, String topic) {
        try {
            TopicDescription desc = describeTopic(admin, topic);
            return desc == null ? Set.of() : topicPartitions(desc, topic);
        } catch (Exception failure) {
            return Set.of();
        }
    }

    // ------------------------------------------------------------------
    // Misc helpers
    // ------------------------------------------------------------------

    private static void record(
        List<EvidenceStep> steps,
        boolean[] passed,
        String name,
        boolean ok,
        Map<String, Object> details,
        String note
    ) {
        if (ok) {
            steps.add(EvidenceStep.passed(name, Instant.now(), details, note));
        } else {
            passed[0] = false;
            steps.add(EvidenceStep.failed(name, Instant.now(), details, note));
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // best effort
        }
    }
}
