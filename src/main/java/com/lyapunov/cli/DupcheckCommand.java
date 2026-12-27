package com.lyapunov.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.config.Env;
import com.lyapunov.kafka.KafkaClientConfig;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;

/**
 * {@code lyapunov dupcheck}: republish one Kafka record and compare the result of
 * one caller-supplied read-only query before and after the consumer group commits.
 *
 * <p>Brokers are restricted to localhost in this first version. The password is
 * read only from an environment variable (default {@code LYAPUNOV_DB_PASSWORD}).
 */
@Command(
    name = "dupcheck",
    description = "Check idempotency by replaying one Kafka record against one read-only SQL query (localhost brokers only).",
    mixinStandardHelpOptions = true
)
public final class DupcheckCommand implements Callable<Integer> {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String DEFAULT_PASSWORD_ENV = "LYAPUNOV_DB_PASSWORD";
    private static final Set<String> LOCAL_HOSTS =
        Set.of("localhost", "127.0.0.1", "::1");

    @Option(names = "--bootstrap-servers", description = "Comma-separated Kafka bootstrap servers (localhost only).")
    private String bootstrapServers = Env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

    @Option(names = "--topic", required = true, description = "Kafka topic containing the record.")
    private String topic;

    @Option(names = "--partition", required = true, description = "Partition of the record.")
    private int partition;

    @Option(names = "--offset", required = true, description = "Offset of the record.")
    private long offset;

    @Option(names = "--group", required = true, description = "Consumer group expected to process the duplicate.")
    private String group;

    @Option(names = "--jdbc-url", required = true, description = "PostgreSQL JDBC URL.")
    private String jdbcUrl;

    @Option(names = "--db-user", required = true, description = "Database user.")
    private String dbUser;

    @Option(names = "--password-env", description = "Environment variable holding the database password (default: ${DEFAULT-VALUE}).")
    private String passwordEnv = DEFAULT_PASSWORD_ENV;

    @Option(names = "--query", required = true, description = "One deterministic, read-only SELECT statement.")
    private String query;

    @Option(names = "--commit-timeout-seconds", description = "Seconds to wait for the group to commit past the duplicate (default: ${DEFAULT-VALUE}).")
    private long commitTimeoutSeconds = 20;

    @Option(names = "--settle-millis", description = "Milliseconds to wait after the commit before re-running the query (default: ${DEFAULT-VALUE}).")
    private long settleMillis = 500;

    @Spec
    private CommandSpec spec;

    private Map<String, String> environment = System.getenv();

    /** Test hook for supplying an explicit environment map. */
    void useEnvironment(Map<String, String> environment) {
        this.environment = java.util.Objects.requireNonNull(environment);
    }

    @Override
    public Integer call() {
        try {
            requireLocalBootstrapServers(bootstrapServers);
            DupcheckRunner.Config config = new DupcheckRunner.Config(
                bootstrapServers, topic, partition, offset, group,
                jdbcUrl, dbUser, passwordEnv, query,
                Duration.ofSeconds(commitTimeoutSeconds),
                Duration.ofMillis(settleMillis)
            );

            try (HikariDataSource dataSource = openDataSource(config, environment);
                 AdminClient admin = admin(config);
                 Consumer<String, String> reader = reader(config);
                 Producer<String, String> producer = producer(config)) {
                DupcheckRunner.Result result = new DupcheckRunner(
                    config, dataSource, admin, reader, producer
                ).run();
                spec.commandLine().getOut().println(
                    JSON.writeValueAsString(result.toJson())
                );
                return switch (result.verdict()) {
                    case PASS -> 0;
                    case FAIL -> 1;
                    case INCONCLUSIVE -> 3;
                };
            }
        } catch (IllegalArgumentException failure) {
            spec.commandLine().getErr().println(
                "dupcheck: " + failure.getMessage()
            );
            return 2;
        } catch (Exception failure) {
            spec.commandLine().getErr().println(
                "dupcheck error: " + failure.getClass().getSimpleName()
                    + ": " + failure.getMessage()
            );
            return 2;
        }
    }

    /** Opens a small, read-write JDBC pool; queries are still forced read-only. */
    public static HikariDataSource openDataSource(
        DupcheckRunner.Config config, Map<String, String> environment
    ) {
        String password = Env.required(environment, config.passwordEnv());
        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl(config.jdbcUrl());
        hikari.setUsername(config.dbUser());
        hikari.setPassword(password);
        hikari.setMaximumPoolSize(2);
        hikari.setConnectionTimeout(10_000);
        return new HikariDataSource(hikari);
    }

    /** Refuses any bootstrap host that is not explicitly local. */
    public static void requireLocalBootstrapServers(String bootstrapServers) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException(
                "bootstrap servers must not be blank; localhost is required"
            );
        }
        for (String entry : bootstrapServers.split(",")) {
            String host = hostOf(entry.trim());
            if (!LOCAL_HOSTS.contains(host)) {
                throw new IllegalArgumentException(
                    "dupcheck only supports localhost Kafka brokers (got: "
                        + host + "); refusing remote bootstrap server"
                );
            }
        }
    }

    private static String hostOf(String entry) {
        if (entry.isEmpty()) {
            throw new IllegalArgumentException(
                "invalid bootstrap server entry; localhost is required"
            );
        }
        String host;
        if (entry.startsWith("[")) {
            int close = entry.indexOf(']');
            if (close < 0) {
                throw new IllegalArgumentException(
                    "invalid IPv6 bootstrap server: " + entry
                );
            }
            host = entry.substring(1, close);
        } else if (entry.indexOf(':') != entry.lastIndexOf(':')) {
            host = entry;
        } else {
            int colon = entry.indexOf(':');
            host = colon < 0 ? entry : entry.substring(0, colon);
        }
        return host.toLowerCase(Locale.ROOT);
    }

    private static Properties kafkaProperties(DupcheckRunner.Config config) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", config.bootstrapServers());
        KafkaClientConfig.applySecurity(properties);
        return properties;
    }

    private static AdminClient admin(DupcheckRunner.Config config) {
        return AdminClient.create(kafkaProperties(config));
    }

    private static Consumer<String, String> reader(DupcheckRunner.Config config) {
        Properties properties = kafkaProperties(config);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG,
            "dupcheck-reader-" + UUID.randomUUID());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(properties);
    }

    private static Producer<String, String> producer(DupcheckRunner.Config config) {
        Properties properties = kafkaProperties(config);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return new KafkaProducer<>(properties);
    }
}
