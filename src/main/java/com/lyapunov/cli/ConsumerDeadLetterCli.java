package com.lyapunov.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.config.Env;
import com.lyapunov.inbox.ConsumerDeadLetterService;
import com.lyapunov.model.ConsumerDeadLetter;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.util.Properties;
import java.util.concurrent.Callable;

/**
 * Operator CLI for inspecting, replaying and skipping consumer dead letters.
 *
 * <p>Required environment:
 * LYAPUNOV_JDBC_URL (fallback LYAPUNOV_DB_URL), LYAPUNOV_DB_USER, LYAPUNOV_DB_PASSWORD.
 * Replay also uses KAFKA_BOOTSTRAP_SERVERS (default localhost:9092).
 */
@Command(
    name = "consumer-dead-letters",
    mixinStandardHelpOptions = true,
    description = "Inspect, replay or skip consumer dead letters",
    subcommands = {
        ConsumerDeadLetterCli.ListCommand.class,
        ConsumerDeadLetterCli.ShowCommand.class,
        ConsumerDeadLetterCli.ReplayCommand.class,
        ConsumerDeadLetterCli.SkipCommand.class
    }
)
public final class ConsumerDeadLetterCli implements Runnable {

    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) {
        int exitCode = new CommandLine(new ConsumerDeadLetterCli()).execute(args);
        System.exit(exitCode);
    }

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    @Command(name = "list", description = "List consumer dead letters, newest first")
    static final class ListCommand implements Callable<Integer> {

        @Option(
            names = "--status",
            description = "Filter by status: OPEN, REPLAYED, SKIPPED (default: all)"
        )
        private ConsumerDeadLetter.Status status;

        @Option(names = "--limit", defaultValue = "50", description = "Page size (1-500)")
        private int limit;

        @Option(names = "--offset", defaultValue = "0", description = "Zero-based page offset")
        private int offset;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource()) {
                var rows = new ConsumerDeadLetterRepository(dataSource)
                    .list(status, limit, offset);

                var out = JSON.createObjectNode();
                out.put("statusFilter", status == null ? "ALL" : status.name());
                out.put("limit", limit);
                out.put("offset", offset);
                var items = JSON.createArrayNode();
                for (ConsumerDeadLetter row : rows) {
                    items.add(toJson(row));
                }
                out.set("items", items);
                print(out);
                return 0;
            } catch (IllegalArgumentException invalid) {
                System.err.println("consumer-dead-letters list: " + invalid.getMessage());
                return 2;
            }
        }
    }

    @Command(name = "show", description = "Show one consumer dead letter by ID")
    static final class ShowCommand implements Callable<Integer> {

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource()) {
                var row = new ConsumerDeadLetterRepository(dataSource).findById(id);
                if (row.isEmpty()) {
                    System.err.println("consumer-dead-letters show: no dead letter with id=" + id);
                    return 1;
                }
                print(toJson(row.get()));
                return 0;
            }
        }
    }

    @Command(
        name = "replay",
        description = "Republish an OPEN dead letter to Kafka and mark it REPLAYED"
    )
    static final class ReplayCommand implements Callable<Integer> {

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Option(names = "--operator", required = true, description = "Operator identity for audit")
        private String operator;

        @Option(names = "--reason", required = true, description = "Reason for replay")
        private String reason;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource();
                 KafkaProducer<String, String> producer = producer()) {

                var service = new ConsumerDeadLetterService(
                    new ConsumerDeadLetterRepository(dataSource),
                    producer
                );

                var outcome = service.replay(id, operator, reason);
                var out = JSON.createObjectNode();
                out.put("action", "REPLAYED");
                out.put("deadLetterId", id);
                out.put("consumerName", outcome.deadLetter().consumerName());
                out.put("topic", outcome.deadLetter().topic());
                out.put("partition", outcome.deadLetter().partitionId());
                out.put("publishedOffset", outcome.publishedOffset());
                out.put("statusUpdated", outcome.resolved());
                if (!outcome.resolved()) {
                    out.put(
                        "warning",
                        "Dead letter was resolved concurrently after publish; "
                            + "inbox deduplication protects against duplicate effects"
                    );
                }
                print(out);
                return 0;
            } catch (IllegalArgumentException invalid) {
                System.err.println("consumer-dead-letters replay: " + invalid.getMessage());
                return 2;
            } catch (IllegalStateException conflict) {
                System.err.println("consumer-dead-letters replay: " + conflict.getMessage());
                return 1;
            }
        }
    }

    @Command(
        name = "skip",
        description = "Mark an OPEN dead letter SKIPPED without republishing"
    )
    static final class SkipCommand implements Callable<Integer> {

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Option(names = "--operator", required = true, description = "Operator identity for audit")
        private String operator;

        @Option(names = "--reason", required = true, description = "Reason for skipping")
        private String reason;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource()) {
                var service = new ConsumerDeadLetterService(
                    new ConsumerDeadLetterRepository(dataSource),
                    null
                );
                var letter = service.skip(id, operator, reason);

                var out = JSON.createObjectNode();
                out.put("action", "SKIPPED");
                out.put("deadLetterId", id);
                out.put("consumerName", letter.consumerName());
                out.put("status", letter.status().name());
                out.put("resolutionOperator", letter.resolutionOperator());
                print(out);
                return 0;
            } catch (IllegalArgumentException invalid) {
                System.err.println("consumer-dead-letters skip: " + invalid.getMessage());
                return 2;
            } catch (IllegalStateException conflict) {
                System.err.println("consumer-dead-letters skip: " + conflict.getMessage());
                return 1;
            }
        }
    }

    public static ObjectNode toJson(
        ConsumerDeadLetter row
    ) {
        var json = JSON.createObjectNode();
        json.put("id", row.id());
        json.put("consumerName", row.consumerName());
        json.put("topic", row.topic());
        json.put("partitionId", row.partitionId());
        json.put("messageOffset", row.messageOffset());
        json.put("recordKey", row.recordKey());
        json.put("recordValue", row.recordValue());
        json.set("recordHeaders", JSON.valueToTree(row.recordHeaders()));
        json.put("errorType", row.errorType());
        json.put("errorMessage", row.errorMessage());
        json.put("attempts", row.attempts());
        json.put("status", row.status().name());
        json.put("resolutionOperator", row.resolutionOperator());
        json.put("resolutionReason", row.resolutionReason());
        json.put("createdAt", row.createdAt().toString());
        json.put("lastAttemptAt", row.lastAttemptAt().toString());
        json.put("resolvedAt", row.resolvedAt() == null
            ? null : row.resolvedAt().toString());
        return json;
    }

    private static void print(Object value) throws Exception {
        System.out.println(JSON.writerWithDefaultPrettyPrinter()
            .writeValueAsString(value));
    }

    private static HikariDataSource dataSource() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Env.jdbcUrl());
        config.setUsername(Env.required("LYAPUNOV_DB_USER"));
        config.setPassword(Env.required("LYAPUNOV_DB_PASSWORD"));
        config.setMaximumPoolSize(2);
        config.setPoolName("lyapunov-consumer-dlq-cli");
        HikariDataSource dataSource = new HikariDataSource(config);
        try {
            SchemaBootstrap.apply(dataSource);
            return dataSource;
        } catch (Exception failure) {
            dataSource.close();
            throw failure;
        }
    }

    private static KafkaProducer<String, String> producer() {
        Properties properties = new Properties();
        properties.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            Env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        );
        properties.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        properties.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        com.lyapunov.kafka.KafkaClientConfig.applySecurity(properties);
        return new KafkaProducer<>(properties);
    }
}
