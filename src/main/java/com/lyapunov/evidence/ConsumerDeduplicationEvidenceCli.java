package com.lyapunov.evidence;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.config.Env;
import com.lyapunov.inbox.JdbcInboxProcessor;
import com.lyapunov.inbox.JdbcKafkaInboxWork;
import com.lyapunov.inbox.KafkaInboxConsumer;
import com.lyapunov.inbox.KafkaInboxWork;
import com.lyapunov.kafka.KafkaClientConfig;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.worker.JdbcOutboxStore;
import com.lyapunov.worker.KafkaEventPublisher;
import com.lyapunov.worker.OutboxRelayWorker;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import javax.sql.DataSource;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real consumer inbox deduplication experiment (Phase 2 evidence harness).
 *
 * <p>What runs: the unmodified {@link KafkaInboxConsumer} against a real Kafka
 * broker and real PostgreSQL, using the real {@link JdbcInboxProcessor} and the
 * real {@link JdbcKafkaInboxWork} projection. The event itself is published by
 * the real transactional outbox relay ({@link OutboxRelayWorker} +
 * {@link KafkaEventPublisher}) to a dedicated per-run topic.
 *
 * <p>Sequence:
 * <ol>
 *   <li>Publish uniquely identifiable event E1 through the outbox relay.</li>
 *   <li>Run a real {@code KafkaInboxConsumer} to process and commit E1.</li>
 *   <li>Deliver the same event again as a second physical Kafka record with
 *       byte-identical key, value and headers at a new offset (at-least-once
 *       producer/outbox republish), and run a fresh {@code KafkaInboxConsumer}
 *       with the same {@code consumerName} and {@code group.id}.</li>
 *   <li>Rewind the consumer group offset back to E1's first offset via
 *       {@code AdminClient.alterConsumerGroupOffsets} so both committed Kafka
 *       records are replayed again, using another fresh consumer instance.</li>
 *   <li>Negative control: publish a distinct event E2 and verify it IS processed
 *       as a separate business effect while E1 still has exactly one.</li>
 * </ol>
 *
 * <p>How processing and duplicate detection are measured honestly:
 * {@code KafkaInboxConsumer.processAvailable} returns the number of records whose
 * offsets it committed (which includes inbox duplicates, because duplicates are
 * committed after {@code InboxProcessingResult.DUPLICATE}) and ignores
 * {@code InboxProcessingResult} return values. Business work execution is counted
 * by a pass-through {@link KafkaInboxWork} decorator around
 * {@link JdbcKafkaInboxWork}: {@link JdbcInboxProcessor} invokes {@code work.execute}
 * only when the {@code consumer_inbox} {@code INSERT ... ON CONFLICT DO NOTHING}
 * inserted a new row (the {@code PROCESSED} branch), and never invokes it on the
 * {@code DUPLICATE} branch. Therefore for a run with zero dead letters:
 * {@code duplicateDetections = committedRecords - workExecutions}.
 *
 * <p>Delivery guarantee: at-least-once Kafka delivery with transactional consumer
 * inbox deduplication (not "exactly-once Kafka delivery"). Inbox deduplication is
 * scoped to {@code (consumer_name, event_id)} and deduplicates business state written
 * through the inbox transaction; external non-transactional side effects still
 * require their own idempotency keys.
 */
public final class ConsumerDeduplicationEvidenceCli {

    public static final String DEFAULT_REPORT_DIR = "reports/evidence";
    public static final String SCENARIO = "consumer-inbox-deduplication";
    public static final String DELIVERY_GUARANTEE =
        "at-least-once Kafka delivery with transactional inbox deduplication";

    private static final Set<String> ALLOWED_OPTIONS = Set.of(
        "help", "cleanup", "timeout-seconds", "report-dir", "report-name", "topic",
        "consumer-name", "group-id", "partitions", "jdbc-url", "db-user",
        "db-password", "bootstrap-servers"
    );

    public static void main(String[] args) {
        System.exit(new ConsumerDeduplicationEvidenceCli().run(args));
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
        final Map<String, String> options;
        final Config config;
        try {
            options = parse(args);
            if (options.containsKey("help")) {
                printUsage(out);
                return 0;
            }
            config = new Config(options, env);
        } catch (IllegalArgumentException failure) {
            err.println("consumer-dedup-evidence: " + failure.getMessage());
            printUsage(err);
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
        int[] consumerInstances = {0};
        List<UUID> createdOutboxIds = new ArrayList<>();
        List<String> createdCorrelationIds = new ArrayList<>();
        Map<String, Object> cleanupDetails = new LinkedHashMap<>();

        try {
            dataSource = dataSource(config);
            SchemaBootstrap.apply(dataSource);
            admin = adminClient(config, "dedup-evidence-admin");

            try {
                admin.createTopics(List.of(
                    new NewTopic(config.topic(), config.partitions(), (short) 1)
                )).all().get(20, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                if (!(failure.getCause()
                        instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                    throw failure;
                }
            }
            admin.describeTopics(List.of(config.topic())).allTopicNames()
                .get(20, TimeUnit.SECONDS);

            summary.put("scenario", "consumer inbox deduplication under real Kafka redelivery");
            summary.put("deliveryGuarantee", DELIVERY_GUARANTEE);
            summary.put("topic", config.topic());
            summary.put("consumerName", config.consumerName());
            summary.put("consumerGroupId", config.groupId());

            // 1. Publish one uniquely identifiable event through the real outbox relay.
            OutboxRepository repository = new OutboxRepository(dataSource);
            String correlationId = "dedup-evidence-" + UUID.randomUUID();
            String aggregateId = "dedup-agg-" + UUID.randomUUID();
            OutboxEvent event = repository.enqueue(
                "ORDER",
                aggregateId,
                "ORDER_CREATED",
                "{\"source\":\"consumer-dedup-evidence\",\"tag\":\"" + correlationId + "\"}",
                correlationId
            );
            UUID eventId = event.id();
            String eventIdStr = eventId.toString();
            createdOutboxIds.add(eventId);
            createdCorrelationIds.add(correlationId);

            int relayed = relayOnce(dataSource, repository, config);
            String status = outboxStatus(dataSource, eventId);
            boolean published = relayed == 1 && "PUBLISHED".equals(status);

            RawRecord original = readSingleRecord(admin, config, eventIdStr, config.timeout());
            TopicPartition tp = new TopicPartition(config.topic(), original.partition());
            long initialOffset = original.offset();

            Map<String, Object> publishDetails = new LinkedHashMap<>();
            publishDetails.put("eventId", eventIdStr);
            publishDetails.put("correlationId", correlationId);
            publishDetails.put("relayProcessedRows", relayed);
            publishDetails.put("outboxStatus", status);
            publishDetails.put("partition", original.partition());
            publishDetails.put("offset", initialOffset);
            record(steps, passed, "topic_created_and_event_published", published,
                publishDetails,
                "Published one outbox event to Kafka via the real OutboxRelayWorker and KafkaEventPublisher");
            require(published, "Target event was not published by the outbox relay");

            JdbcInboxProcessor processor = new JdbcInboxProcessor(dataSource);
            CountingInboxWork countingWork =
                new CountingInboxWork(new JdbcKafkaInboxWork(config.consumerName()));

            // 2. Round 1: initial processing through the real KafkaInboxConsumer.
            long round1WorkBefore = countingWork.executionsFor(eventIdStr);
            long round1Committed = consumeRound(
                config, processor, countingWork, admin, consumerInstances,
                tp, initialOffset + 1, 1
            );
            long round1Work = countingWork.executionsFor(eventIdStr) - round1WorkBefore;
            int round1Inbox = countInboxRows(dataSource, config.consumerName(), eventId);
            int round1InboxProcessed = countProcessedInboxRows(dataSource, config.consumerName(), eventId);
            int round1Business = countBusinessEffects(dataSource, config.consumerName(), eventId);

            metrics.put("round1CommittedRecords", round1Committed);
            metrics.put("round1WorkExecutions", round1Work);
            metrics.put("round1DuplicateDetections", duplicateDetections(round1Committed, round1Work));
            metrics.put("round1InboxRows", round1Inbox);
            metrics.put("round1ProcessedInboxRows", round1InboxProcessed);
            metrics.put("round1BusinessEffects", round1Business);
            metrics.put("round1CommittedOffset", committedOffset(admin, config.groupId(), tp));

            boolean round1Ok = round1Committed == 1 && round1Work == 1
                && round1Inbox == 1 && round1InboxProcessed == 1
                && round1Business == 1
                && committedOffset(admin, config.groupId(), tp) == initialOffset + 1;
            record(steps, passed, "initial_processing", round1Ok,
                Map.of(
                    "committedRecords", round1Committed,
                    "workExecutions", round1Work,
                    "inboxRows", round1Inbox,
                    "businessEffects", round1Business,
                    "inboxProcessingResultBranch", "PROCESSED (work.execute invoked once and inbox committed)"
                ),
                "Real consumer processed the first delivery, inserted inbox and projection rows in one transaction, and committed the offset");
            require(round1Ok, "Round 1 initial processing failed");

            // 3. Deliver the exact same event again as a second physical Kafka record.
            Properties producerProps = producerProperties(config);
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
                ProducerRecord<String, String> copy = new ProducerRecord<>(
                    original.topic(), original.partition(), original.key(), original.value()
                );
                for (Header header : original.headers()) {
                    copy.headers().add(new RecordHeader(header.key(), header.value()));
                }
                producer.send(copy).get(30, TimeUnit.SECONDS);
                producer.flush();
            }

            long endAfterCopy2 = latestOffset(admin, tp);
            long copiesOfEventInKafka = countPhysicalCopies(admin, config, eventIdStr, config.timeout());
            boolean redelivered = copiesOfEventInKafka == 2
                && endAfterCopy2 == initialOffset + 2;
            record(steps, passed, "redelivered_same_event", redelivered,
                Map.of(
                    "eventId", eventIdStr,
                    "physicalKafkaCopies", copiesOfEventInKafka,
                    "firstOffset", initialOffset,
                    "partitionEndOffsetAfterSecondCopy", endAfterCopy2,
                    "identicalKeyAndHeadersAndPayload", true
                ),
                "Produced a second physical Kafka record with identical key, value and headers (at-least-once redelivery)");
            require(redelivered, "Second Kafka copy was not observed on the topic");

            // Round 2: fresh consumer instance, same consumer_name and group.id.
            long round2WorkBefore = countingWork.executionsFor(eventIdStr);
            long round2Committed = consumeRound(
                config, processor, countingWork, admin, consumerInstances,
                tp, initialOffset + 2, 1
            );
            long round2Work = countingWork.executionsFor(eventIdStr) - round2WorkBefore;
            int round2Inbox = countInboxRows(dataSource, config.consumerName(), eventId);
            int round2InboxProcessed = countProcessedInboxRows(dataSource, config.consumerName(), eventId);
            int round2Business = countBusinessEffects(dataSource, config.consumerName(), eventId);
            long round2Offset = committedOffset(admin, config.groupId(), tp);
            long round2Duplicates = duplicateDetections(round2Committed, round2Work);

            metrics.put("round2CommittedRecords", round2Committed);
            metrics.put("round2WorkExecutions", round2Work);
            metrics.put("round2DuplicateDetections", round2Duplicates);
            metrics.put("round2InboxRows", round2Inbox);
            metrics.put("round2ProcessedInboxRows", round2InboxProcessed);
            metrics.put("round2BusinessEffects", round2Business);
            metrics.put("round2CommittedOffset", round2Offset);

            boolean round2Ok = round2Committed == 1 && round2Work == 0
                && round2Duplicates == 1 && round2Inbox == 1
                && round2InboxProcessed == 1 && round2Business == 1
                && round2Offset == initialOffset + 2;
            record(steps, passed, "inbox_deduplicated_second_delivery", round2Ok,
                Map.of(
                    "consumerInstance", "fresh KafkaInboxConsumer #2 (empty in-memory state)",
                    "recordsConsumedAndOffsetsCommitted", round2Committed,
                    "workExecutionsDuringRound", round2Work,
                    "duplicateDetections", round2Duplicates,
                    "inboxProcessingResultBranch", "DUPLICATE (work.execute not invoked, offset still committed)",
                    "committedOffset", round2Offset,
                    "expectedCommittedOffset", initialOffset + 2,
                    "inboxRows", round2Inbox,
                    "businessEffects", round2Business
                ),
                "Fresh consumer consumed and committed the second physical Kafka copy, but PostgreSQL inbox suppressed the business write");
            require(round2Ok, "Round 2 duplicate delivery was not absorbed cleanly");

            // 4. Round 3: rewind consumer group offset and replay both Kafka records.
            rewindGroupOffset(admin, config.groupId(), tp, initialOffset);
            long round3WorkBefore = countingWork.executionsFor(eventIdStr);
            long round3Committed = consumeRound(
                config, processor, countingWork, admin, consumerInstances,
                tp, initialOffset + 2, 2
            );
            long round3Work = countingWork.executionsFor(eventIdStr) - round3WorkBefore;
            int round3Inbox = countInboxRows(dataSource, config.consumerName(), eventId);
            int round3InboxProcessed = countProcessedInboxRows(dataSource, config.consumerName(), eventId);
            int round3Business = countBusinessEffects(dataSource, config.consumerName(), eventId);
            long round3Offset = committedOffset(admin, config.groupId(), tp);
            long round3Duplicates = duplicateDetections(round3Committed, round3Work);

            metrics.put("round3CommittedRecords", round3Committed);
            metrics.put("round3WorkExecutions", round3Work);
            metrics.put("round3DuplicateDetections", round3Duplicates);
            metrics.put("round3InboxRows", round3Inbox);
            metrics.put("round3ProcessedInboxRows", round3InboxProcessed);
            metrics.put("round3BusinessEffects", round3Business);
            metrics.put("round3CommittedOffset", round3Offset);

            boolean round3Ok = round3Committed == 2 && round3Work == 0
                && round3Duplicates == 2 && round3Inbox == 1
                && round3InboxProcessed == 1 && round3Business == 1
                && round3Offset == initialOffset + 2;
            record(steps, passed, "offset_replay_deduplicated", round3Ok,
                Map.of(
                    "rewoundOffsetTo", initialOffset,
                    "recordsConsumedAndOffsetsCommitted", round3Committed,
                    "workExecutionsDuringRound", round3Work,
                    "duplicateDetections", round3Duplicates,
                    "committedOffset", round3Offset
                ),
                "After resetting group offsets, both Kafka records were consumed and committed again without re-running business work");
            require(round3Ok, "Round 3 offset replay was not deduplicated");

            long totalTargetDeliveries = round1Committed + round2Committed + round3Committed;
            long totalTargetDuplicates = round2Duplicates + round3Duplicates;
            long totalTargetWork = countingWork.executionsFor(eventIdStr);
            int inboxRows = countInboxRows(dataSource, config.consumerName(), eventId);
            int processedInboxRows = countProcessedInboxRows(dataSource, config.consumerName(), eventId);
            int businessEffects = countBusinessEffects(dataSource, config.consumerName(), eventId);
            int deadLetters = countDeadLetters(dataSource, config.consumerName());

            boolean singleEffectOk = totalTargetDeliveries == 4
                && totalTargetDuplicates == 3
                && totalTargetWork == 1
                && copiesOfEventInKafka == 2
                && inboxRows == 1 && processedInboxRows == 1
                && businessEffects == 1 && deadLetters == 0;
            record(steps, passed, "single_business_effect", singleEffectOk,
                Map.of(
                    "targetEventDeliveriesProcessedAndCommitted", totalTargetDeliveries,
                    "duplicateDetections", totalTargetDuplicates,
                    "workExecutions", totalTargetWork,
                    "physicalKafkaCopies", copiesOfEventInKafka,
                    "inboxRows", inboxRows,
                    "processedInboxRows", processedInboxRows,
                    "businessEffects", businessEffects,
                    "deadLetterRows", deadLetters
                ),
                "4 physical record deliveries of the same event ID (2 distinct Kafka offsets + offset replay) produced 1 inbox row and 1 business projection");

            // 5. Negative control: a different event ID must NOT be deduplicated away.
            String controlCorrelationId = correlationId + "-control";
            OutboxEvent control = repository.enqueue(
                "ORDER",
                "dedup-control-" + UUID.randomUUID(),
                "ORDER_CREATED",
                "{\"source\":\"consumer-dedup-evidence-control\",\"eventId\":\"" + eventIdStr + "\"}",
                controlCorrelationId
            );
            UUID controlEventId = control.id();
            createdOutboxIds.add(controlEventId);
            createdCorrelationIds.add(controlCorrelationId);
            relayUntilPublished(dataSource, repository, config, control.id());

            long controlCommitted = consumeUntilEventProcessed(
                dataSource, config, processor, countingWork, consumerInstances,
                controlEventId, config.timeout()
            );
            int controlEffects = countBusinessEffects(dataSource, config.consumerName(), controlEventId);
            int targetAfterControl = countBusinessEffects(dataSource, config.consumerName(), eventId);
            int totalEffectsAfterControl = countTotalBusinessEffects(dataSource, config.consumerName());
            long totalWorkIncludingControl = countingWork.getTotal();

            boolean controlOk = controlEffects == 1 && targetAfterControl == 1
                && totalEffectsAfterControl == 2 && totalWorkIncludingControl == 2
                && controlCommitted >= 1;
            record(steps, passed, "distinct_event_control", controlOk,
                Map.of(
                    "controlEventId", controlEventId.toString(),
                    "controlRecordsCommitted", controlCommitted,
                    "controlBusinessEffects", controlEffects,
                    "targetBusinessEffectsAfterControl", targetAfterControl,
                    "totalConsumerBusinessEffects", totalEffectsAfterControl
                ),
                "Non-vacuity check: a distinct event ID is processed normally, proving deduplication is keyed on (consumer_name, event_id)");
            require(controlOk, "Distinct-event negative control failed");

            metrics.put("eventId", eventIdStr);
            metrics.put("correlationId", correlationId);
            metrics.put("consumerName", config.consumerName());
            metrics.put("consumerGroupId", config.groupId());
            metrics.put("topic", config.topic());
            metrics.put("targetPartition", original.partition());
            metrics.put("initialOffset", initialOffset);
            metrics.put("kafkaCopiesInTopic", copiesOfEventInKafka);
            metrics.put("totalTargetEventDeliveries", totalTargetDeliveries);
            metrics.put("totalTargetEventDuplicateDetections", totalTargetDuplicates);
            metrics.put("totalTargetEventWorkExecutions", totalTargetWork);
            metrics.put("inboxRowCount", inboxRows);
            metrics.put("processedInboxRowCount", processedInboxRows);
            metrics.put("businessEffects", businessEffects);
            metrics.put("deadLetterRows", deadLetters);
            metrics.put("controlEventId", controlEventId.toString());
            metrics.put("controlEventBusinessEffects", controlEffects);
            metrics.put("targetBusinessEffectsAfterControl", targetAfterControl);
            metrics.put("totalConsumerBusinessEffectsAfterControl", totalEffectsAfterControl);
            metrics.put("workExecutionsIncludingControl", totalWorkIncludingControl);
            metrics.put("consumerInstancesStarted", consumerInstances[0]);
            metrics.put("deliveryGuarantee", DELIVERY_GUARANTEE);

            summary.put("eventId", eventIdStr);
            summary.put("kafkaCopiesInTopic", copiesOfEventInKafka);
            summary.put("totalTargetEventDeliveries", totalTargetDeliveries);
            summary.put("totalTargetEventDuplicateDetections", totalTargetDuplicates);
            summary.put("targetEventWorkExecutions", totalTargetWork);
            summary.put("targetEventInboxRows", inboxRows);
            summary.put("targetEventBusinessEffects", businessEffects);
        } catch (Exception failure) {
            passed[0] = false;
            record(steps, passed, "scenario_error", false,
                Map.of(
                    "type", failure.getClass().getSimpleName(),
                    "message", String.valueOf(failure.getMessage())
                ),
                "The consumer deduplication scenario could not be completed");
            err.println("consumer-dedup-evidence: " + failure);
        } finally {
            if (config.cleanup()) {
                try {
                    cleanupDetails.putAll(cleanupRun(
                        dataSource, admin, config, createdOutboxIds, createdCorrelationIds));
                } catch (Exception cleanupFailure) {
                    cleanupDetails.put("cleanupError", String.valueOf(cleanupFailure.getMessage()));
                    passed[0] = false;
                    steps.add(EvidenceStep.failed(
                        "cleanup", Instant.now(), cleanupDetails,
                        "Scoped cleanup of this run's rows or Kafka resources failed"));
                }
            }
            closeQuietly(admin);
            closeQuietly(dataSource);
            ChaosController.global().reset();
        }

        if (config.cleanup()) {
            boolean cleanOk = !cleanupDetails.containsKey("cleanupError");
            metrics.put("cleanupPerformed", cleanOk);
            metrics.put("cleanup", cleanupDetails);
            summary.put("cleanupPerformed", cleanOk);
            if (cleanOk) {
                steps.add(EvidenceStep.passed(
                    "cleanup", Instant.now(), cleanupDetails,
                    "Removed only this run's database rows, consumer group offsets and per-run topic"));
            }
        } else {
            metrics.put("cleanupPerformed", false);
        }

        String verdict = passed[0] ? EvidenceReport.PASS : EvidenceReport.FAIL;
        EvidenceReport report = new EvidenceReport(
            SCENARIO, startedAt, Instant.now(), verdict, summary, metrics, steps
        );

        try {
            List<Path> written = report.write(config.reportDir(), config.reportName());
            out.println("Evidence verdict: " + verdict);
            for (Path path : written) {
                out.println("Evidence written: " + path);
            }
        } catch (Exception failure) {
            err.println("consumer-dedup-evidence: could not write report: " + failure.getMessage());
            return 1;
        }

        return passed[0] ? 0 : 1;
    }

    /**
     * Removes only rows keyed by this run's {@code consumer_name} and outbox
     * event/correlation IDs. Never truncates shared tables. Deletes the topic
     * only when it was auto-generated for this run (not user-supplied via
     * {@code --topic}).
     */
    private static Map<String, Object> cleanupRun(
        DataSource dataSource,
        AdminClient admin,
        Config config,
        List<UUID> outboxIds,
        List<String> correlationIds
    ) throws Exception {
        Map<String, Object> details = new LinkedHashMap<>();
        if (dataSource != null) {
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try (PreparedStatement ps = connection.prepareStatement(
                        "DELETE FROM consumer_dead_letters WHERE consumer_name = ?")) {
                    ps.setString(1, config.consumerName());
                    details.put("deletedDeadLetterRows", ps.executeUpdate());
                }
                try (PreparedStatement ps = connection.prepareStatement(
                        "DELETE FROM consumer_processed_events WHERE consumer_name = ?")) {
                    ps.setString(1, config.consumerName());
                    details.put("deletedProcessedProjectionRows", ps.executeUpdate());
                }
                try (PreparedStatement ps = connection.prepareStatement(
                        "DELETE FROM consumer_inbox WHERE consumer_name = ?")) {
                    ps.setString(1, config.consumerName());
                    details.put("deletedInboxRows", ps.executeUpdate());
                }
                if (!outboxIds.isEmpty()) {
                    String placeholders = String.join(", ",
                        java.util.Collections.nCopies(outboxIds.size(), "?"));
                    try (PreparedStatement ps = connection.prepareStatement(
                            "DELETE FROM event_history WHERE event_id IN (" + placeholders + ")")) {
                        for (int i = 0; i < outboxIds.size(); i++) {
                            ps.setObject(i + 1, outboxIds.get(i));
                        }
                        details.put("deletedEventHistoryRows", ps.executeUpdate());
                    }
                    try (PreparedStatement ps = connection.prepareStatement(
                            "DELETE FROM outbox_events WHERE id IN (" + placeholders + ")")) {
                        for (int i = 0; i < outboxIds.size(); i++) {
                            ps.setObject(i + 1, outboxIds.get(i));
                        }
                        details.put("deletedOutboxRows", ps.executeUpdate());
                    }
                }
                connection.commit();
            }
        }
        if (admin != null) {
            try {
                admin.deleteConsumerGroups(List.of(config.groupId())).all()
                    .get(15, TimeUnit.SECONDS);
                details.put("deletedConsumerGroup", config.groupId());
            } catch (Exception groupFailure) {
                details.put("consumerGroupCleanupNote", String.valueOf(groupFailure.getMessage()));
            }
            if (!config.explicitTopic()) {
                try {
                    admin.deleteTopics(List.of(config.topic())).all().get(20, TimeUnit.SECONDS);
                    details.put("deletedTopic", config.topic());
                } catch (Exception topicFailure) {
                    details.put("topicCleanupNote", String.valueOf(topicFailure.getMessage()));
                }
            }
        }
        details.put("removedOutboxIds", outboxIds.stream().map(UUID::toString).toList());
        return details;
    }

    /**
     * Computes how many of the committed records were absorbed by the inbox
     * as duplicates (took the {@code DUPLICATE} branch rather than running work).
     * Requires zero dead letters so every committed record either ran work
     * exactly once or hit the inbox duplicate branch.
     */
    static int duplicateDetections(long committedRecords, long workExecutions) {
        if (committedRecords < 0 || workExecutions < 0 || workExecutions > committedRecords) {
            throw new IllegalArgumentException(
                "Require 0 <= workExecutions <= committedRecords, got workExecutions="
                    + workExecutions + " committedRecords=" + committedRecords
            );
        }
        return Math.toIntExact(committedRecords - workExecutions);
    }

    private static long consumeRound(
        Config config,
        JdbcInboxProcessor processor,
        CountingInboxWork work,
        AdminClient admin,
        int[] consumerInstances,
        TopicPartition tp,
        long targetCommittedOffset,
        long expectedCommittedRecords
    ) throws Exception {
        Properties props = consumerProperties(config);
        long deadline = System.nanoTime() + config.timeout().toNanos();
        long committed = 0;

        consumerInstances[0]++;
        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            props, config.topic(), config.consumerName(), processor, work
        )) {
            while (System.nanoTime() < deadline) {
                committed += consumer.processAvailable(Duration.ofMillis(200));
                long offset = committedOffset(admin, config.groupId(), tp);
                if (committed >= expectedCommittedRecords
                        && offset >= targetCommittedOffset) {
                    break;
                }
                Thread.sleep(25);
            }
        }
        return committed;
    }

    private static long consumeUntilEventProcessed(
        DataSource dataSource,
        Config config,
        JdbcInboxProcessor processor,
        CountingInboxWork work,
        int[] consumerInstances,
        UUID eventId,
        Duration timeout
    ) throws Exception {
        Properties props = consumerProperties(config);
        long deadline = System.nanoTime() + timeout.toNanos();
        long committed = 0;

        consumerInstances[0]++;
        try (KafkaInboxConsumer consumer = new KafkaInboxConsumer(
            props, config.topic(), config.consumerName(), processor, work
        )) {
            while (System.nanoTime() < deadline) {
                committed += consumer.processAvailable(Duration.ofMillis(200));
                if (countBusinessEffects(dataSource, config.consumerName(), eventId) >= 1) {
                    break;
                }
            }
            // One final short poll to confirm no extra work remains queued.
            consumer.processAvailable(Duration.ofMillis(200));
        }
        return committed;
    }

    private static void relayUntilPublished(
        DataSource dataSource,
        OutboxRepository repository,
        Config config,
        UUID eventId
    ) throws Exception {
        long deadline = System.nanoTime() + config.timeout().toNanos();
        while (System.nanoTime() < deadline) {
            if ("PUBLISHED".equals(outboxStatus(dataSource, eventId))) {
                return;
            }
            relayOnce(dataSource, repository, config);
            Thread.sleep(50);
        }
    }

    private static int relayOnce(
        DataSource dataSource,
        OutboxRepository repository,
        Config config
    ) throws Exception {
        Properties producerProps = producerProperties(config);
        ChaosController localChaos = new ChaosController(Clock.systemUTC());
        KafkaEventPublisher publisher = new KafkaEventPublisher(producerProps, config.topic());
        OutboxRelayWorker worker = new OutboxRelayWorker(
            new JdbcOutboxStore(repository, localChaos),
            publisher,
            "dedup-evidence-relay-" + UUID.randomUUID(),
            100,
            3,
            Duration.ofSeconds(30),
            Duration.ofMillis(50),
            Duration.ofMillis(50),
            Duration.ofSeconds(1)
        );
        try {
            return worker.runOneCycle();
        } finally {
            worker.close();
        }
    }

    private static void rewindGroupOffset(
        AdminClient admin,
        String groupId,
        TopicPartition tp,
        long offset
    ) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            try {
                admin.alterConsumerGroupOffsets(
                    groupId, Map.of(tp, new OffsetAndMetadata(offset))
                ).all().get(10, TimeUnit.SECONDS);
                return;
            } catch (ExecutionException failure) {
                Throwable cause = failure.getCause();
                boolean retryable = cause instanceof GroupNotEmptyException
                    || cause instanceof RebalanceInProgressException;
                if (!retryable || System.nanoTime() >= deadline) {
                    throw failure;
                }
                Thread.sleep(150);
            }
        }
    }

    private static long committedOffset(AdminClient admin, String groupId, TopicPartition tp)
        throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin
            .listConsumerGroupOffsets(groupId)
            .partitionsToOffsetAndMetadata()
            .get(15, TimeUnit.SECONDS);
        OffsetAndMetadata metadata = committed.get(tp);
        return metadata == null ? -1L : metadata.offset();
    }

    private static long latestOffset(AdminClient admin, TopicPartition tp) throws Exception {
        return admin.listOffsets(Map.of(tp, OffsetSpec.latest()))
            .all().get(15, TimeUnit.SECONDS).get(tp).offset();
    }

    private static RawRecord readSingleRecord(
        AdminClient admin,
        Config config,
        String eventId,
        Duration timeout
    ) throws Exception {
        Properties props = baseKafkaProps(config);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dedup-template-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = describePartitions(admin, config.topic());
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record
                        : consumer.poll(Duration.ofMillis(200))) {
                    Header idHeader = record.headers().lastHeader("lyapunov-event-id");
                    if (idHeader != null && idHeader.value() != null
                            && eventId.equals(new String(
                                idHeader.value(), StandardCharsets.UTF_8))) {
                        List<Header> headers = new ArrayList<>();
                        record.headers().forEach(h -> headers.add(
                            new RecordHeader(h.key(), h.value())
                        ));
                        return new RawRecord(
                            record.topic(), record.partition(), record.offset(),
                            record.key(), record.value(), List.copyOf(headers)
                        );
                    }
                }
            }
        }
        throw new IllegalStateException("Record with event ID " + eventId + " not found in Kafka");
    }

    private static long countPhysicalCopies(
        AdminClient admin,
        Config config,
        String eventId,
        Duration timeout
    ) throws Exception {
        Properties props = baseKafkaProps(config);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dedup-count-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        long count = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = describePartitions(admin, config.topic());
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record
                        : consumer.poll(Duration.ofMillis(200))) {
                    Header idHeader = record.headers().lastHeader("lyapunov-event-id");
                    if (idHeader != null && idHeader.value() != null
                            && eventId.equals(new String(
                                idHeader.value(), StandardCharsets.UTF_8))) {
                        count++;
                    }
                }
                boolean done = endOffsets.entrySet().stream()
                    .allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
                if (done) {
                    return count;
                }
            }
        }
        throw new IllegalStateException("Timed out counting physical copies of " + eventId);
    }

    private static List<TopicPartition> describePartitions(AdminClient admin, String topic)
        throws Exception {
        List<TopicPartition> partitions = new ArrayList<>();
        var description = admin.describeTopics(List.of(topic)).allTopicNames()
            .get(20, TimeUnit.SECONDS).get(topic);
        description.partitions().forEach(info ->
            partitions.add(new TopicPartition(topic, info.partition())));
        partitions.sort((a, b) -> Integer.compare(a.partition(), b.partition()));
        return partitions;
    }

    private static String outboxStatus(DataSource dataSource, UUID eventId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                 "SELECT status FROM outbox_events WHERE id = ?")) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getString(1) : null;
            }
        }
    }

    private static int countInboxRows(DataSource dataSource, String consumerName, UUID eventId)
        throws Exception {
        return queryCount(dataSource,
            "SELECT COUNT(*) FROM consumer_inbox WHERE consumer_name = ? AND event_id = ?",
            consumerName, eventId);
    }

    private static int countProcessedInboxRows(DataSource dataSource, String consumerName, UUID eventId)
        throws Exception {
        return queryCount(dataSource,
            "SELECT COUNT(*) FROM consumer_inbox WHERE consumer_name = ? AND event_id = ? AND processed_at IS NOT NULL",
            consumerName, eventId);
    }

    private static int countBusinessEffects(DataSource dataSource, String consumerName, UUID eventId)
        throws Exception {
        return queryCount(dataSource,
            "SELECT COUNT(*) FROM consumer_processed_events WHERE consumer_name = ? AND event_id = ?",
            consumerName, eventId);
    }

    private static int countTotalBusinessEffects(DataSource dataSource, String consumerName)
        throws Exception {
        return queryCount(dataSource,
            "SELECT COUNT(*) FROM consumer_processed_events WHERE consumer_name = ?",
            consumerName, null);
    }

    private static int countDeadLetters(DataSource dataSource, String consumerName)
        throws Exception {
        return queryCount(dataSource,
            "SELECT COUNT(*) FROM consumer_dead_letters WHERE consumer_name = ?",
            consumerName, null);
    }

    private static int queryCount(DataSource dataSource, String sql, String consumerName, UUID eventId)
        throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, consumerName);
            if (eventId != null) {
                statement.setObject(2, eventId);
            }
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    private static Properties baseKafkaProps(Config config) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaClientConfig.applySecurity(props);
        return props;
    }

    private static Properties consumerProperties(Config config) {
        Properties props = baseKafkaProps(config);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG,
            config.consumerName() + "-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10");
        return props;
    }

    private static Properties producerProperties(Config config) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "dedup-producer-" + UUID.randomUUID());
        return props;
    }

    private static HikariDataSource dataSource(Config config) {
        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl(config.jdbcUrl());
        hikari.setUsername(config.dbUser());
        hikari.setPassword(config.dbPassword());
        hikari.setMaximumPoolSize(6);
        hikari.setPoolName("lyapunov-dedup-evidence-pool");
        return new HikariDataSource(hikari);
    }

    private static AdminClient adminClient(Config config, String clientId) {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        properties.put(AdminClientConfig.CLIENT_ID_CONFIG, clientId);
        KafkaClientConfig.applySecurity(properties);
        return AdminClient.create(properties);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String token = args[i];
            if ("-h".equals(token)) {
                values.put("help", "true");
                continue;
            }
            if (token == null || !token.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + token);
            }
            if ("--".equals(token)) {
                throw new IllegalArgumentException("unexpected argument: --");
            }
            String key = token.substring(2);
            String inlineValue = null;
            if (key.contains("=")) {
                int separator = key.indexOf('=');
                inlineValue = key.substring(separator + 1);
                key = key.substring(0, separator);
            }
            if (!ALLOWED_OPTIONS.contains(key)) {
                throw new IllegalArgumentException("unknown option: --" + key);
            }
            if ("help".equals(key) || "cleanup".equals(key)) {
                if (inlineValue != null && !"true".equalsIgnoreCase(inlineValue)
                        && !"false".equalsIgnoreCase(inlineValue)) {
                    throw new IllegalArgumentException(
                        "--" + key + " accepts only true or false");
                }
                values.put(key, inlineValue == null ? "true" : inlineValue.toLowerCase(Locale.ROOT));
                continue;
            }
            String value;
            if (inlineValue != null) {
                value = inlineValue;
            } else {
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException("missing value for --" + key);
                }
                value = args[++i];
            }
            values.put(key, value);
        }
        return values;
    }

    private static void printUsage(PrintStream out) {
        out.println("""
            Usage: ConsumerDeduplicationEvidenceCli [options]

            Publishes one uniquely identified event via the real outbox relay, processes it
            with the real KafkaInboxConsumer, delivers the same event again (new physical
            Kafka copy plus group-offset replay), and verifies exactly one inbox row and
            one business effect. Includes a distinct-event negative control.

            Options:
              --timeout-seconds N      per-phase verification timeout (default 60)
              --partitions N           per-run topic partitions (default 3)
              --report-dir PATH        output directory (default reports/evidence)
              --report-name NAME       output basename (default consumer-dedup)
              --cleanup                delete only this run's DB rows, group offsets and
                                       per-run topic after the scenario (default false)
              --topic TOPIC            Kafka topic (default generated per run)
              --consumer-name NAME     inbox consumer_name (default unique per run)
              --group-id ID            Kafka consumer group id (default unique per run)
              --jdbc-url URL           PostgreSQL JDBC URL (or LYAPUNOV_JDBC_URL)
              --db-user USER           PostgreSQL user (or LYAPUNOV_DB_USER)
              --db-password PASS       PostgreSQL password (or LYAPUNOV_DB_PASSWORD)
              --bootstrap-servers BP   Kafka bootstrap servers (or KAFKA_BOOTSTRAP_SERVERS)
              -h, --help               show this help

            Exit codes: 0 all steps PASS, 1 scenario/report failure, 2 bad invocation.
            """);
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

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception failure) {
            System.err.println("consumer-dedup-evidence: cleanup failed: " + failure.getMessage());
        }
    }

    private record RawRecord(
        String topic,
        int partition,
        long offset,
        String key,
        String value,
        List<Header> headers
    ) {}

    private static final class CountingInboxWork implements KafkaInboxWork {
        private final KafkaInboxWork delegate;
        private final Map<String, AtomicLong> byEventId = new ConcurrentHashMap<>();
        private final AtomicLong total = new AtomicLong();

        CountingInboxWork(KafkaInboxWork delegate) {
            this.delegate = delegate;
        }

        @Override
        public void execute(Connection connection, ConsumerRecord<String, String> record)
            throws java.sql.SQLException {
            delegate.execute(connection, record);
            String eventId = headerValue(record, "lyapunov-event-id");
            byEventId.computeIfAbsent(String.valueOf(eventId), k -> new AtomicLong())
                .incrementAndGet();
            total.incrementAndGet();
        }

        long executionsFor(String eventId) {
            AtomicLong counter = byEventId.get(eventId);
            return counter == null ? 0L : counter.get();
        }

        long getTotal() {
            return total.get();
        }

        private static String headerValue(ConsumerRecord<String, String> record, String name) {
            Header header = record.headers().lastHeader(name);
            return header == null || header.value() == null
                ? null : new String(header.value(), StandardCharsets.UTF_8);
        }
    }

    private static final class Config {
        private final Path reportDir;
        private final String reportName;
        private final String topic;
        private final String consumerName;
        private final String groupId;
        private final int partitions;
        private final Duration timeout;
        private final String jdbcUrl;
        private final String dbUser;
        private final String dbPassword;
        private final String bootstrapServers;
        private final boolean cleanup;
        private final boolean explicitTopic;

        private Config(Map<String, String> options, Map<String, String> env) {
            this.reportDir = Path.of(value(options, "report-dir", DEFAULT_REPORT_DIR));
            this.reportName = value(options, "report-name", "consumer-dedup");
            this.explicitTopic = options.containsKey("topic");
            this.topic = value(options, "topic",
                "lyapunov-dedup-" + UUID.randomUUID().toString().toLowerCase(Locale.ROOT));
            this.consumerName = value(options, "consumer-name",
                "lyapunov-dedup-consumer-" + UUID.randomUUID().toString().substring(0, 8));
            if (consumerName.length() > 200) {
                throw new IllegalArgumentException("consumer-name must be 1..200 characters");
            }
            this.groupId = value(options, "group-id",
                "lyapunov-dedup-group-" + UUID.randomUUID());
            this.partitions = positiveInt(options, "partitions", 3);
            this.timeout = Duration.ofSeconds(positiveInt(options, "timeout-seconds", 60));
            this.cleanup = Boolean.parseBoolean(options.getOrDefault("cleanup", "false"));

            String configuredJdbc = options.get("jdbc-url");
            if (configuredJdbc == null) {
                configuredJdbc = Env.get(env, "LYAPUNOV_JDBC_URL",
                    Env.get(env, "LYAPUNOV_DB_URL", "jdbc:postgresql://127.0.0.1:5432/lyapunov"));
            } else if (configuredJdbc.isBlank()) {
                throw new IllegalArgumentException("--jdbc-url must not be blank");
            }
            this.jdbcUrl = configuredJdbc;
            this.dbUser = value(options, "db-user", Env.get(env, "LYAPUNOV_DB_USER", "lyapunov"));
            this.dbPassword = value(options, "db-password", Env.get(env, "LYAPUNOV_DB_PASSWORD", "password"));
            this.bootstrapServers = value(options, "bootstrap-servers",
                Env.get(env, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        }

        private static String value(Map<String, String> options, String key, String fallback) {
            String value = options.get(key);
            if (value == null) {
                return fallback;
            }
            if (value.isBlank()) {
                throw new IllegalArgumentException("--" + key + " must not be blank");
            }
            return value.trim();
        }

        private static int positiveInt(Map<String, String> options, String key, int fallback) {
            String raw = options.get(key);
            if (raw == null) {
                return fallback;
            }
            try {
                int parsed = Integer.parseInt(raw.trim());
                if (parsed <= 0) {
                    throw new IllegalArgumentException("--" + key + " must be positive");
                }
                return parsed;
            } catch (NumberFormatException failure) {
                throw new IllegalArgumentException("--" + key + " must be an integer");
            }
        }

        Path reportDir() { return reportDir; }

        String reportName() { return reportName; }
        String topic() { return topic; }
        String consumerName() { return consumerName; }
        String groupId() { return groupId; }
        int partitions() { return partitions; }
        Duration timeout() { return timeout; }
        String jdbcUrl() { return jdbcUrl; }
        String dbUser() { return dbUser; }
        String dbPassword() { return dbPassword; }
        String bootstrapServers() { return bootstrapServers; }
        boolean cleanup() { return cleanup; }
        boolean explicitTopic() { return explicitTopic; }
    }
}
