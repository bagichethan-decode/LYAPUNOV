package com.lyapunov.verifier;

import com.lyapunov.config.Env;
import com.lyapunov.kafka.KafkaClientConfig;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;

import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Retention-aware end-to-end reliability check against a running LYAPUNOV
 * deployment.
 *
 * <p>Expected events are read from PostgreSQL {@code outbox_events}; observed
 * events are consumed from the real Kafka topic and parsed from the
 * {@code lyapunov-*} headers written by {@code KafkaEventPublisher}. Unlike
 * {@link ExperimentRunner}, nothing here is simulated.
 *
 * <p>Verification scope is <strong>retained Kafka history only</strong>:
 * historical outbox rows that are unobserved solely because Kafka retention has
 * deleted them from the partition they map to are counted separately as
 * {@code Outside Kafka retention}, never as {@code Missing}. Unobserved
 * {@code PENDING}/{@code CLAIMED}/{@code DEAD} rows and rows whose confirmed
 * publish time is inside the retained window remain expected and are counted
 * {@code Missing}. If a trustworthy retention boundary cannot be established
 * for unobserved {@code PUBLISHED} rows (or topic compaction cannot be ruled out
 * in automatic mode), the verdict is {@code INCONCLUSIVE}, never a false PASS.
 *
 * <p>Exit codes: {@code 0} only when reliable ({@code Verdict : PASS},
 * {@code RELIABLE : true}); {@code 1} for {@code FAIL}, {@code INCONCLUSIVE},
 * unmatched correlation scope, or failed Kafka/DB reads during verification;
 * {@code 2} for invalid CLI arguments or invalid/missing configuration.
 *
 * <p>Options and environment variables:
 * <ul>
 *   <li>{@code --since <ISO-8601>} (overrides {@code LYAPUNOV_VERIFIER_SINCE}):
 *       explicit publish-time cutoff. Unobserved {@code PUBLISHED} rows with
 *       {@code lastPublishedAt < since} count as outside the verification window
 *       and Kafka timestamp boundaries are not required.</li>
 *   <li>{@code LYAPUNOV_JDBC_URL} (fallback {@code LYAPUNOV_DB_URL}),
 *       {@code LYAPUNOV_DB_USER}, {@code LYAPUNOV_DB_PASSWORD}</li>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} (default {@code localhost:9092})</li>
 *   <li>{@code LYAPUNOV_KAFKA_TOPIC} (default {@code lyapunov.events})</li>
 *   <li>{@code LYAPUNOV_VERIFIER_GROUP_ID} (default unique per run)</li>
 *   <li>{@code LYAPUNOV_VERIFIER_TIMEOUT_SECONDS} (default {@code 30})</li>
 *   <li>{@code LYAPUNOV_VERIFIER_CORRELATION_ID} (optional; scopes both the
 *       outbox query and the {@code lyapunov-correlation-id} Kafka header)</li>
 *   <li>{@code LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS} (fallback
 *       {@code LYAPUNOV_VERIFIER_RETENTION_SKEW_SECONDS}; default {@code 60}):
 *       non-negative decimal seconds added to {@code lastPublishedAt} when
 *       comparing against a Kafka-derived timestamp boundary</li>
 * </ul>
 */
public class ReliabilityVerifier {

    public static void main(String[] args) {
        int exitCode = run(args, System.getenv(), System.out, System.err);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    public static int run(
        String[] args,
        Map<String, String> env,
        PrintStream out,
        PrintStream err
    ) {
        String jdbcUrl;
        String username;
        String password;
        String bootstrapServers;
        String topic;
        String groupId;
        String correlationId;
        long timeoutSeconds;
        Duration clockSkew;
        Instant since;

        try {
            since = parseSince(args, env);
            clockSkew = parseClockSkew(env);
            timeoutSeconds = parsePositiveLong(env, "LYAPUNOV_VERIFIER_TIMEOUT_SECONDS", 30L);
            jdbcUrl = Env.jdbcUrl(env);
            username = Env.required(env, "LYAPUNOV_DB_USER");
            password = Env.required(env, "LYAPUNOV_DB_PASSWORD");
            bootstrapServers = Env.get(env, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
            topic = Env.get(env, "LYAPUNOV_KAFKA_TOPIC", "lyapunov.events");
            groupId = Env.get(
                env, "LYAPUNOV_VERIFIER_GROUP_ID", "lyapunov-verifier-" + UUID.randomUUID()
            );
            correlationId = normalizeScope(Env.get(env, "LYAPUNOV_VERIFIER_CORRELATION_ID", null));
        } catch (IllegalArgumentException invalidConfig) {
            err.println("ERROR : " + invalidConfig.getMessage());
            return 2;
        }

        String scopeDescription = correlationId == null
            ? "whole table" : "correlation_id=" + correlationId;

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        config.setPoolName("lyapunov-verifier-pool");
        config.setConnectionTimeout(5000);

        try (HikariDataSource dataSource = new HikariDataSource(config)) {
            SchemaBootstrap.apply(dataSource);

            ExpectedEventRepository repository = new ExpectedEventRepository(dataSource);
            List<ExpectedOutboxEvent> rows;
            try {
                // Read the DB snapshot before fetching Kafka end offsets so any row
                // already marked PUBLISHED has its Kafka record at offset < endOffset.
                rows = repository.findDetailedByCorrelationId(correlationId);
            } catch (IllegalStateException scopeFailure) {
                err.println("ERROR : " + scopeFailure.getMessage());
                out.print(formatReport(
                    new ReliabilityReport(0, 0, List.of(), List.of(), List.of(), List.of()),
                    0,
                    List.of(),
                    topic,
                    scopeDescription,
                    boundaryDescription(since, clockSkew),
                    List.of(),
                    List.of("Verification scope could not be established: "
                        + scopeFailure.getMessage()),
                    "INCONCLUSIVE"
                ));
                return 1;
            }

            List<String> topicPolicyReasons = since == null
                ? inspectTopicPolicy(bootstrapServers, topic)
                : List.of();

            KafkaEventObserver.RetainedRead read;
            try (KafkaEventObserver observer = new KafkaEventObserver(
                    bootstrapServers, groupId, topic, correlationId)) {
                read = observer.readRetainedHistory(Duration.ofSeconds(timeoutSeconds));
            } catch (Exception kafkaFailure) {
                err.println("ERROR : Kafka retained-history read failed: "
                    + kafkaFailure.getMessage());
                List<EventVerifier.ExpectedEvent> allUnverified = rows.stream()
                    .map(ExpectedOutboxEvent::toExpectedEvent).toList();
                List<String> missingIds = allUnverified.stream()
                    .map(EventVerifier.ExpectedEvent::eventId).toList();
                ReliabilityReport unverifiedReport = new ReliabilityReport(
                    allUnverified.size(), 0, missingIds, List.of(), List.of(), List.of()
                );
                List<String> reasons = new ArrayList<>(topicPolicyReasons);
                reasons.add("Kafka read did not complete to end offsets within timeout: "
                    + kafkaFailure.getClass().getSimpleName() + ": " + kafkaFailure.getMessage());
                out.print(formatReport(
                    unverifiedReport,
                    0,
                    List.of(),
                    topic,
                    scopeDescription,
                    boundaryDescription(since, clockSkew),
                    List.of(),
                    reasons,
                    "INCONCLUSIVE"
                ));
                return 1;
            }

            RetentionScopeResolver.Result scope = new RetentionScopeResolver(clockSkew).resolve(
                rows,
                read.observedEvents(),
                read.partitions(),
                since,
                Instant.now()
            );

            ReliabilityReport report = new EventVerifier().verify(
                scope.expected(), read.observedEvents()
            );

            List<String> reasons = new ArrayList<>(scope.inconclusiveReasons());
            reasons.addAll(topicPolicyReasons);
            String verdict = determineVerdict(!reasons.isEmpty(), report);

            List<String> partitionSummaries = new ArrayList<>();
            for (KafkaEventObserver.PartitionRetention pr : read.partitions()) {
                String minTs = pr.minRetainedTimestampMs() == null
                    ? "none"
                    : Instant.ofEpochMilli(pr.minRetainedTimestampMs()).toString();
                partitionSummaries.add(
                    "partition " + pr.partition()
                        + ": offsets [" + pr.beginningOffset() + ", " + pr.endOffset() + ")"
                        + ", retained=" + pr.retainedRecordCount()
                        + ", minRetainedTimestamp=" + minTs
                        + ", timestampsValid=" + pr.timestampsValid()
                );
            }

            out.print(formatReport(
                report,
                scope.outsideRetentionCount(),
                scope.outsideRetentionEventIds(),
                topic,
                scopeDescription,
                boundaryDescription(since, clockSkew),
                partitionSummaries,
                reasons,
                verdict
            ));

            return "PASS".equals(verdict) ? 0 : 1;
        } catch (SQLException | RuntimeException failure) {
            err.println("ERROR : Verifier execution failed: " + failure.getMessage());
            out.print(formatReport(
                new ReliabilityReport(0, 0, List.of(), List.of(), List.of(), List.of()),
                0,
                List.of(),
                topic,
                scopeDescription,
                boundaryDescription(since, clockSkew),
                List.of(),
                List.of("Verifier could not complete verification: "
                    + failure.getClass().getSimpleName() + ": " + failure.getMessage()),
                "INCONCLUSIVE"
            ));
            return 1;
        }
    }

    static String determineVerdict(boolean inconclusive, ReliabilityReport report) {
        if (inconclusive) {
            return "INCONCLUSIVE";
        }
        return report.isReliable() ? "PASS" : "FAIL";
    }

    static String formatReport(
        ReliabilityReport report,
        int outsideRetentionCount,
        List<String> outsideRetentionIds,
        String topic,
        String scopeDescription,
        String boundaryDescription,
        List<String> partitionSummaries,
        List<String> inconclusiveReasons,
        String verdict
    ) {
        String effectiveVerdict = "PASS".equals(verdict) && !report.isReliable()
            ? "FAIL"
            : verdict;
        boolean reliable = "PASS".equals(effectiveVerdict)
            && report.isReliable()
            && inconclusiveReasons.isEmpty();

        List<String> lines = new ArrayList<>();
        // Exact required block: labels padded to 24 chars before ": ", fixed order.
        lines.add("=== LYAPUNOV RELIABILITY REPORT ===");
        lines.add("");
        lines.add(row("Mode", "live"));
        lines.add(row("Topic", topic));
        lines.add(row("Expected events", Integer.toString(report.expectedCount())));
        lines.add(row("Observed events", Integer.toString(report.observedCount())));
        lines.add(row("Missing", Integer.toString(report.missingEventIds().size())));
        lines.add(row("Duplicates", Integer.toString(report.duplicateEventIds().size())));
        lines.add(row("Ordering issues", Integer.toString(report.orderingViolations().size())));
        lines.add(row("Unexpected", Integer.toString(report.unexpectedEventIds().size())));
        lines.add(row("Outside Kafka retention", Integer.toString(outsideRetentionCount)));
        lines.add("");
        lines.add(row("Verification scope", "Retained Kafka history only"));
        lines.add("");
        lines.add(row("RELIABLE", Boolean.toString(reliable)));

        // Supplementary diagnostics strictly after the required block.
        lines.add("");
        lines.add(row("Verdict", effectiveVerdict));
        lines.add(row("Scope", scopeDescription));
        lines.add(row("Retention boundary", boundaryDescription));
        for (String summary : partitionSummaries) {
            lines.add(row("Partition retention", summary));
        }
        for (String reason : inconclusiveReasons) {
            lines.add(row("Inconclusive reason", reason));
        }
        lines.add(row("Missing event IDs", summarizeIds(report.missingEventIds())));
        lines.add(row("Duplicate event IDs", summarizeIds(report.duplicateEventIds())));
        lines.add(row("Ordering details", summarizeIds(report.orderingViolations())));
        lines.add(row("Unexpected event IDs", summarizeIds(report.unexpectedEventIds())));
        lines.add(row("Outside retention IDs", summarizeIds(outsideRetentionIds)));

        return String.join("\n", lines) + "\n";
    }

    private static String summarizeIds(List<String> ids) {
        if (ids.size() <= 20) {
            return ids.toString();
        }
        return ids.subList(0, 20).toString() + " ... (" + ids.size() + " total)";
    }

    private static String row(String label, String value) {
        return String.format(Locale.ROOT, "%-24s: %s", label, value);
    }

    static Instant parseSince(String[] args, Map<String, String> env) {
        String cliValue = null;
        boolean seenSince = false;
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--since".equals(arg)) {
                if (seenSince) {
                    throw new IllegalArgumentException("--since specified more than once");
                }
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException(
                        "--since requires an ISO-8601 instant argument (e.g. 2026-12-01T00:00:00Z)"
                    );
                }
                cliValue = args[++i];
                seenSince = true;
            } else if (arg != null && arg.startsWith("--since=")) {
                if (seenSince) {
                    throw new IllegalArgumentException("--since specified more than once");
                }
                cliValue = arg.substring("--since=".length());
                seenSince = true;
            } else {
                throw new IllegalArgumentException(
                    "Unknown argument: " + arg + " (supported: --since <ISO-8601-instant>)"
                );
            }
        }

        String raw;
        String sourceLabel;
        if (cliValue != null) {
            raw = cliValue;
            sourceLabel = "--since";
        } else {
            String fromEnv = env.get("LYAPUNOV_VERIFIER_SINCE");
            if (fromEnv == null || fromEnv.isBlank()) {
                return null;
            }
            raw = fromEnv;
            sourceLabel = "LYAPUNOV_VERIFIER_SINCE";
        }

        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(sourceLabel + " must not be blank");
        }
        try {
            return Instant.parse(trimmed);
        } catch (DateTimeParseException failure) {
            throw new IllegalArgumentException(
                sourceLabel + " must be an ISO-8601 instant (e.g. 2026-12-01T00:00:00Z), got: "
                    + trimmed,
                failure
            );
        }
    }

    static Duration parseClockSkew(Map<String, String> env) {
        String raw = env.get("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS");
        if (raw == null || raw.isBlank()) {
            raw = env.get("LYAPUNOV_VERIFIER_RETENTION_SKEW_SECONDS");
        }
        if (raw == null || raw.isBlank()) {
            return Duration.ofSeconds(60);
        }
        String label = env.get("LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS") != null
            ? "LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS"
            : "LYAPUNOV_VERIFIER_RETENTION_SKEW_SECONDS";
        try {
            BigDecimal seconds = new BigDecimal(raw.trim());
            if (seconds.signum() < 0) {
                throw new IllegalArgumentException(label + " must not be negative: " + raw);
            }
            long millis = seconds.multiply(BigDecimal.valueOf(1000))
                .setScale(0, RoundingMode.HALF_UP)
                .longValueExact();
            return Duration.ofMillis(millis);
        } catch (NumberFormatException | ArithmeticException failure) {
            throw new IllegalArgumentException(
                label + " must be a non-negative number of seconds, got: " + raw,
                failure
            );
        }
    }

    private static long parsePositiveLong(Map<String, String> env, String key, long fallback) {
        String raw = env.get(key);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            long value = Long.parseLong(raw.trim());
            if (value <= 0) {
                throw new NumberFormatException("not positive");
            }
            return value;
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(key + " must be a positive integer, got: " + raw);
        }
    }

    private static String normalizeScope(String correlationId) {
        return correlationId == null || correlationId.isBlank()
            ? null : correlationId.trim();
    }

    private static String boundaryDescription(Instant since, Duration clockSkew) {
        if (since != null) {
            return "explicit --since cutoff " + since + " on last_published_at";
        }
        return "Kafka per-partition minimum retained timestamp (clock skew allowance "
            + clockSkew.toMillis() + "ms on last_published_at)";
    }

    private static List<String> inspectTopicPolicy(String bootstrapServers, String topic) {
        List<String> reasons = new ArrayList<>();
        java.util.Properties adminProps = new java.util.Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        KafkaClientConfig.applySecurity(adminProps);

        try (AdminClient admin = AdminClient.create(adminProps)) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Map<ConfigResource, Config> configs = admin.describeConfigs(List.of(resource))
                .all().get(15, TimeUnit.SECONDS);
            Config config = configs.get(resource);
            if (config == null) {
                reasons.add("Topic config for " + topic + " not returned by broker; "
                    + "cannot confirm cleanup.policy=delete");
            } else {
                ConfigEntry policy = config.get("cleanup.policy");
                String policyValue = policy == null ? null : policy.value();
                if (policyValue == null || policyValue.isBlank()) {
                    reasons.add("Topic " + topic + " cleanup.policy is unknown; "
                        + "cannot rule out log compaction");
                } else if (policyValue.toLowerCase(Locale.ROOT).contains("compact")) {
                    reasons.add("Topic " + topic + " has cleanup.policy=" + policyValue
                        + "; log compaction deletes individual keys independent of time "
                        + "and is not verifiable with a retention timestamp boundary");
                }
            }
        } catch (Exception failure) {
            reasons.add("Could not inspect topic cleanup.policy via AdminClient ("
                + failure.getClass().getSimpleName() + ": " + failure.getMessage()
                + "); cannot rule out log compaction");
        }
        return reasons;
    }
}
