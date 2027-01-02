package com.lyapunov.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Replays one Kafka record and checks whether a caller-supplied read-only query
 * observes a duplicate effect.
 *
 * <p>Limits: only state visible to the query is checked, and a consumer that
 * commits offsets before completing its work can produce a false PASS.
 * Conversely, an observable change after republishing is FAIL even when the
 * group commit past the new offset could not be confirmed. The
 * caller must supply a deterministic query and a local Kafka broker. Queries
 * run in read-only, non-auto-commit transactions that are rolled back. Before
 * republishing, the query must return at least one non-zero, non-null value and
 * the group must have committed past the original offset.
 */
public final class DupcheckRunner {

    private static final ObjectMapper JSON = new ObjectMapper();

    public enum Verdict {
        PASS, FAIL, INCONCLUSIVE
    }

    public record Config(
        String bootstrapServers,
        String topic,
        int partition,
        long offset,
        String groupId,
        String jdbcUrl,
        String dbUser,
        String passwordEnv,
        String query,
        Duration commitTimeout,
        Duration settle
    ) {
        public Config {
            requireText(bootstrapServers, "bootstrapServers");
            requireText(topic, "topic");
            requireText(groupId, "groupId");
            requireText(jdbcUrl, "jdbcUrl");
            requireText(dbUser, "dbUser");
            requireText(passwordEnv, "passwordEnv");
            validateReadOnlyQuery(query);
            if (partition < 0) {
                throw new IllegalArgumentException("partition must not be negative");
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must not be negative");
            }
            if (commitTimeout == null || commitTimeout.isZero()
                    || commitTimeout.isNegative()) {
                throw new IllegalArgumentException("commitTimeout must be positive");
            }
            if (settle == null || settle.isNegative()) {
                throw new IllegalArgumentException("settle must be non-negative");
            }
        }
    }

    public record QueryResult(List<String> columns, List<List<String>> rows) {
        public QueryResult {
            // Values may legitimately be SQL NULL, so avoid List.copyOf here.
            columns = Collections.unmodifiableList(new ArrayList<>(columns));
            List<List<String>> copy = new ArrayList<>();
            for (List<String> row : rows) {
                copy.add(Collections.unmodifiableList(new ArrayList<>(row)));
            }
            rows = Collections.unmodifiableList(copy);
        }
    }

    public record Result(
        Verdict verdict,
        String reason,
        String topic,
        int partition,
        long offset,
        String group,
        Long newOffset,
        Long committedOffset,
        boolean commitPassedNewOffset,
        QueryResult before,
        QueryResult after
    ) {
        public ObjectNode toJson() {
            ObjectNode out = JSON.createObjectNode();
            out.put("verdict", verdict.name());
            if (reason == null) {
                out.putNull("reason");
            } else {
                out.put("reason", reason);
            }
            out.put("topic", topic);
            out.put("partition", partition);
            out.put("offset", offset);
            out.put("group", group);
            if (newOffset == null) {
                out.putNull("newOffset");
            } else {
                out.put("newOffset", newOffset);
            }
            if (committedOffset == null) {
                out.putNull("committedOffset");
            } else {
                out.put("committedOffset", committedOffset);
            }
            out.put("commitPassedNewOffset", commitPassedNewOffset);
            out.set("before", queryResultJson(before));
            out.set("after", queryResultJson(after));
            return out;
        }
    }

    private record CommitStatus(boolean passed, Long offset) {
    }

    private final Config config;
    private final DataSource dataSource;
    private final AdminClient admin;
    private final Consumer<String, String> reader;
    private final Producer<String, String> producer;

    public DupcheckRunner(
        Config config,
        DataSource dataSource,
        AdminClient admin,
        Consumer<String, String> reader,
        Producer<String, String> producer
    ) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.admin = Objects.requireNonNull(admin, "admin must not be null");
        this.reader = Objects.requireNonNull(reader, "reader must not be null");
        this.producer = Objects.requireNonNull(producer, "producer must not be null");
    }

    /** Rejects anything other than one SELECT statement with no semicolons. */
    public static void validateReadOnlyQuery(String query) {
        requireText(query, "query");
        String normalized = query.trim();
        if (!normalized.toLowerCase(java.util.Locale.ROOT).startsWith("select ")
                && !normalized.toLowerCase(java.util.Locale.ROOT).equals("select")) {
            throw new IllegalArgumentException("query must be a single SELECT statement");
        }
        if (normalized.contains(";")) {
            throw new IllegalArgumentException("query must contain only one SELECT statement (no semicolons)");
        }
    }

    public Result run() throws Exception {
        QueryResult before = executeQuery();
        if (before.rows().isEmpty()) {
            return new Result(
                Verdict.INCONCLUSIVE, "query returned no rows",
                config.topic(), config.partition(), config.offset(), config.groupId(),
                null, null, false, before, before
            );
        }
        if (allZeroOrNull(before)) {
            return new Result(
                Verdict.INCONCLUSIVE,
                "before query returned only 0 or null values; no observable baseline effect",
                config.topic(), config.partition(), config.offset(), config.groupId(),
                null, null, false, before, before
            );
        }

        Long initialCommitted = readCommittedOffset();
        if (initialCommitted == null || initialCommitted <= config.offset()) {
            return new Result(
                Verdict.INCONCLUSIVE,
                "consumer group " + config.groupId() + " commit offset (" + initialCommitted
                    + ") is not greater than original offset " + config.offset(),
                config.topic(), config.partition(), config.offset(), config.groupId(),
                null, initialCommitted, false, before, before
            );
        }

        ConsumerRecord<String, String> source = readRecord();
        if (source == null) {
            return new Result(
                Verdict.INCONCLUSIVE,
                "record is missing at " + config.topic() + "[" + config.partition()
                    + "]@" + config.offset(),
                config.topic(), config.partition(), config.offset(), config.groupId(),
                null, initialCommitted, false, before, before
            );
        }

        long newOffset = republish(source);
        CommitStatus commit = awaitCommitPast(newOffset);
        Thread.sleep(config.settle().toMillis());
        QueryResult after = executeQuery();

        if (!commit.passed()) {
            if (!before.equals(after)) {
                return new Result(
                    Verdict.FAIL,
                    "duplicate effect observed after republishing, but consumer group "
                        + config.groupId() + " commit past offset " + newOffset
                        + " was not observed within "
                        + config.commitTimeout().getSeconds() + "s"
                        + " (committedOffset=" + commit.offset() + ")",
                    config.topic(), config.partition(), config.offset(), config.groupId(),
                    newOffset, commit.offset(), false, before, after
                );
            }
            return new Result(
                Verdict.INCONCLUSIVE,
                "consumer group " + config.groupId()
                    + " did not commit past offset " + newOffset
                    + " within " + config.commitTimeout().getSeconds() + "s",
                config.topic(), config.partition(), config.offset(), config.groupId(),
                newOffset, commit.offset(), false, before, after
            );
        }

        Verdict verdict = before.equals(after) ? Verdict.PASS : Verdict.FAIL;
        return new Result(
            verdict, null,
            config.topic(), config.partition(), config.offset(), config.groupId(),
            newOffset, commit.offset(), true, before, after
        );
    }

    private Long readCommittedOffset() throws Exception {
        TopicPartition partition = new TopicPartition(
            config.topic(), config.partition()
        );
        try {
            Map<TopicPartition, OffsetAndMetadata> committed = admin
                .listConsumerGroupOffsets(config.groupId())
                .partitionsToOffsetAndMetadata()
                .get(30, TimeUnit.SECONDS);
            OffsetAndMetadata metadata = committed.get(partition);
            return metadata == null ? null : metadata.offset();
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof GroupIdNotFoundException) {
                return null;
            }
            throw failure;
        }
    }

    private static boolean allZeroOrNull(QueryResult result) {
        for (List<String> row : result.rows()) {
            for (String value : row) {
                if (!isZeroOrNull(value)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isZeroOrNull(String value) {
        if (value == null) {
            return true;
        }
        try {
            return new BigDecimal(value.trim()).compareTo(BigDecimal.ZERO) == 0;
        } catch (NumberFormatException notNumeric) {
            return false;
        }
    }

    private QueryResult executeQuery() throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            conn.setReadOnly(true);
            try {
                return query(conn);
            } finally {
                conn.rollback();
            }
        }
    }

    private QueryResult query(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(config.query())) {
            ResultSetMetaData meta = rs.getMetaData();
            List<String> columns = new ArrayList<>();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                columns.add(meta.getColumnLabel(i));
            }
            List<List<String>> rows = new ArrayList<>();
            while (rs.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    row.add(rs.getString(i));
                }
                rows.add(row);
            }
            return new QueryResult(columns, rows);
        }
    }

    private ConsumerRecord<String, String> readRecord() {
        TopicPartition partition = new TopicPartition(
            config.topic(), config.partition()
        );
        Map<TopicPartition, Long> ends = reader.endOffsets(Set.of(partition));
        Long end = ends.get(partition);
        if (end == null || config.offset() >= end) {
            return null;
        }

        reader.assign(List.of(partition));
        reader.seek(partition, config.offset());
        long deadline = System.nanoTime() + config.commitTimeout().toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record
                    : reader.poll(Duration.ofMillis(200))) {
                if (record.offset() == config.offset()) {
                    return record;
                }
                if (record.offset() > config.offset()) {
                    return null;
                }
            }
        }
        return null;
    }

    private long republish(ConsumerRecord<String, String> source) throws Exception {
        ProducerRecord<String, String> copy = new ProducerRecord<>(
            config.topic(), config.partition(),
            source.key(), source.value(), source.headers()
        );
        RecordMetadata metadata = producer.send(copy).get(30, TimeUnit.SECONDS);
        producer.flush();
        return metadata.offset();
    }

    private CommitStatus awaitCommitPast(long newOffset) {
        TopicPartition partition = new TopicPartition(
            config.topic(), config.partition()
        );
        long target = newOffset + 1;
        long deadline = System.nanoTime() + config.commitTimeout().toNanos();
        Long observed = null;

        while (System.nanoTime() < deadline) {
            long remainingMillis = Math.max(
                1, (deadline - System.nanoTime()) / 1_000_000L
            );
            try {
                Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets(config.groupId())
                    .partitionsToOffsetAndMetadata()
                    .get(remainingMillis, TimeUnit.MILLISECONDS);
                OffsetAndMetadata metadata = committed.get(partition);
                observed = metadata == null ? null : metadata.offset();
                if (observed != null && observed >= target) {
                    return new CommitStatus(true, observed);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while awaiting commit", interrupted);
            } catch (TimeoutException | ExecutionException retryable) {
                // Coordinator or request timeout: keep polling until the deadline.
            }
        }
        return new CommitStatus(false, observed);
    }

    private static ObjectNode queryResultJson(QueryResult result) {
        ObjectNode out = JSON.createObjectNode();
        out.set("columns", JSON.valueToTree(result.columns()));
        ArrayNode rows = JSON.createArrayNode();
        for (List<String> row : result.rows()) {
            ArrayNode values = JSON.createArrayNode();
            for (String value : row) {
                if (value == null) {
                    values.addNull();
                } else {
                    values.add(value);
                }
            }
            rows.add(values);
        }
        out.set("rows", rows);
        return out;
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
