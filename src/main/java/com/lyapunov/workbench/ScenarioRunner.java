package com.lyapunov.workbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.chaos.ChaosCommand;
import com.lyapunov.chaos.ChaosCommandRepository;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.repository.OutboxRepository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Executes declarative reliability scenarios against the existing PostgreSQL
 * outbox, Kafka relay worker and consumer inbox.
 *
 * <p>Assertions are evaluated from observed database state after a bounded
 * observation window; injected faults are the same application-level chaos
 * commands used by the CLI. This is a reproducible experiment runner, not a
 * formal proof of distributed-system properties.
 */
public final class ScenarioRunner {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_EVENTS = 50;
    private static final long MAX_WAIT_MILLIS = 60_000L;
    private static final long POLL_INTERVAL_MILLIS = 100L;

    private static final Set<String> ASSERTIONS = Set.of(
        "all_events_published",
        "no_missing_events",
        "no_duplicate_database_effects",
        "no_dead_letters",
        "aggregate_sequence_preserved"
    );

    private final DataSource dataSource;
    private final OutboxRepository outboxRepository;
    private final ChaosCommandRepository chaosRepository;
    private final String consumerName = com.lyapunov.config.Env.get(
        "LYAPUNOV_CONSUMER_NAME", "lyapunov-consumer"
    );

    public ScenarioRunner(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.outboxRepository = new OutboxRepository(dataSource);
        this.chaosRepository = new ChaosCommandRepository(dataSource);
    }

    public ObjectNode run(
        String principal,
        String scenarioName,
        UUID scenarioId,
        String correlationId,
        JsonNode definition
    ) throws Exception {
        if (definition == null || !definition.isObject()) {
            throw new IllegalArgumentException("Scenario definition must be an object");
        }
        JsonNode eventsNode = definition.get("events");
        if (eventsNode == null || !eventsNode.isArray()
            || eventsNode.isEmpty() || eventsNode.size() > MAX_EVENTS) {
            throw new IllegalArgumentException(
                "events must be an array with 1 to " + MAX_EVENTS + " items"
            );
        }

        List<ScenarioEvent> events = new ArrayList<>();
        for (JsonNode item : eventsNode) {
            events.add(parseEvent(item));
        }
        JsonNode faults = validateFaults(definition.get("faults"));
        List<String> assertions = validateAssertions(definition.get("assertions"));
        long waitMillis = definition.path("waitTimeoutMillis").isMissingNode()
            ? 10_000L : definition.path("waitTimeoutMillis").asLong();
        if (waitMillis < 100 || waitMillis > MAX_WAIT_MILLIS) {
            throw new IllegalArgumentException(
                "waitTimeoutMillis must be between 100 and " + MAX_WAIT_MILLIS
            );
        }

        long startedNanos = System.nanoTime();
        ChaosCommand armed = null;
        Map<UUID, String> enqueued = new LinkedHashMap<>();
        try {
            JsonNode faultNode = faults.isEmpty() ? null : faults.get(0);
            if (faultNode != null) {
                ChaosFault fault = ChaosFault.parse(
                    faultNode.get("fault").asText()
                );
                long duration = faultNode.get("durationMillis").asLong();
                armed = chaosRepository.arm(
                    fault, Duration.ofMillis(duration), principal
                );
            }

            try (Connection conn = dataSource.getConnection()) {
                conn.setAutoCommit(false);
                for (ScenarioEvent event : events) {
                    // Use the repository's transactional enqueue; callers own the
                    // transaction so the entire scenario batch commits atomically.
                    com.lyapunov.model.OutboxEvent outboxEvent =
                        outboxRepository.enqueue(
                            conn,
                            null,
                            event.aggregateType(),
                            event.aggregateId(),
                            event.eventType(),
                            event.payload(),
                            correlationId
                        );
                    enqueued.put(outboxEvent.id(), event.eventType());
                }
                conn.commit();
            }

            List<ObjectNode> observed = awaitObservation(
                new ArrayList<>(enqueued.keySet()), waitMillis
            );
            long durationMillis = (System.nanoTime() - startedNanos) / 1_000_000L;

            ObjectNode report = JSON.createObjectNode();
            report.put("scenarioName", scenarioName);
            if (scenarioId != null) {
                report.put("scenarioId", scenarioId.toString());
            }
            report.put("principal", principal);
            report.put("correlationId", correlationId);
            report.set("events", eventsArray(events));
            report.set("faults", faults);
            report.set("requestedAssertions", stringsArray(assertions));

            ObjectNode metrics = report.putObject("metrics");
            metrics.put("enqueuedCount", observed.size());
            long published = observed.stream()
                .filter(row -> "PUBLISHED".equals(row.path("status").asText()))
                .count();
            long dead = observed.stream()
                .filter(row -> {
                    String status = row.path("status").asText();
                    return "DEAD".equals(status) || "FAILED".equals(status)
                        || "SKIPPED".equals(status);
                })
                .count();
            metrics.put("publishedCount", published);
            metrics.put("pendingCount", observed.size() - published - dead);
            metrics.put("terminalFailureCount", dead);
            metrics.put("durationMillis", durationMillis);
            metrics.put("drainRateEventsPerSecond",
                durationMillis == 0 ? published : round(published * 1000.0 / durationMillis));
            if (armed != null) {
                ObjectNode faultInfo = metrics.putObject("faultInjected");
                faultInfo.put("fault", armed.fault().name());
                faultInfo.put("durationMillis", armed.durationMillis());
            } else {
                metrics.putNull("faultInjected");
            }

            List<ObjectNode> assertionResults = evaluate(
                assertions, events, observed, correlationId, durationMillis
            );
            ArrayNode assertionNodes = report.putArray("assertions");
            boolean allPassed = true;
            for (ObjectNode result : assertionResults) {
                assertionNodes.add(result);
                allPassed &= result.path("passed").asBoolean();
            }
            report.put("verdict", allPassed ? "PASS" : "FAIL");
            report.set("observedEvents", observedArray(observed));
            return report;
        } finally {
            if (armed != null) {
                chaosRepository.clear();
            }
        }
    }

    private static ScenarioEvent parseEvent(JsonNode item) {
        if (item == null || !item.isObject()) {
            throw new IllegalArgumentException("Each event must be a JSON object");
        }
        String aggregateType = text(item, "aggregateType", 255);
        String aggregateId = text(item, "aggregateId", 255);
        String eventType = text(item, "eventType", 255);
        JsonNode payloadNode = item.get("payload");
        if (payloadNode == null || payloadNode.isNull()) {
            throw new IllegalArgumentException("Event payload is required");
        }
        String payload;
        try {
            payload = payloadNode.isTextual()
                ? payloadNode.textValue()
                : JSON.writeValueAsString(payloadNode);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Event payload cannot be serialized");
        }
        if (payload.isBlank() || payload.length() > 1_048_576) {
            throw new IllegalArgumentException("Event payload is blank or too large");
        }
        return new ScenarioEvent(aggregateType, aggregateId, eventType, payload);
    }

    private static String text(JsonNode node, String field, int max) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException(field + " must be a non-blank string");
        }
        String result = value.asText().trim();
        if (result.length() > max) {
            throw new IllegalArgumentException(field + " exceeds " + max + " characters");
        }
        return result;
    }

    private static ArrayNode validateFaults(JsonNode faultsNode) {
        ArrayNode result = JSON.createArrayNode();
        if (faultsNode == null || faultsNode.isNull()) {
            return result;
        }
        if (!faultsNode.isArray() || faultsNode.size() > 1) {
            throw new IllegalArgumentException(
                "faults must be an array with at most one concurrent fault"
            );
        }
        for (JsonNode fault : faultsNode) {
            if (!fault.isObject()) {
                throw new IllegalArgumentException("Each fault must be a JSON object");
            }
            String name = text(fault, "fault", 64);
            try {
                ChaosFault.parse(name);
            } catch (IllegalArgumentException exception) {
                throw new IllegalArgumentException("Unknown chaos fault: " + name);
            }
            if (ChaosFault.NONE.name().equals(name)) {
                throw new IllegalArgumentException("fault must not be NONE");
            }
            long duration = fault.path("durationMillis").asLong(-1);
            if (duration < 1 || duration > 3_600_000L) {
                throw new IllegalArgumentException(
                    "durationMillis must be between 1 and 3600000"
                );
            }
            ObjectNode copy = result.addObject();
            copy.put("fault", name);
            copy.put("durationMillis", duration);
        }
        return result;
    }

    private static List<String> validateAssertions(JsonNode assertionsNode) {
        List<String> assertions = new ArrayList<>();
        if (assertionsNode == null || assertionsNode.isNull()) {
            assertions.add("no_missing_events");
            assertions.add("no_duplicate_database_effects");
            return assertions;
        }
        if (!assertionsNode.isArray()) {
            throw new IllegalArgumentException("assertions must be an array of strings");
        }
        for (JsonNode item : assertionsNode) {
            if (!item.isTextual()) {
                throw new IllegalArgumentException("Each assertion must be a string");
            }
            String name = item.asText().trim().toLowerCase(Locale.ROOT);
            if (name.startsWith("max_recovery_ms:")) {
                long budget;
                try {
                    budget = Long.parseLong(name.substring("max_recovery_ms:".length()));
                } catch (NumberFormatException exception) {
                    throw new IllegalArgumentException(
                        "max_recovery_ms requires an integer millisecond budget"
                    );
                }
                if (budget < 1 || budget > MAX_WAIT_MILLIS) {
                    throw new IllegalArgumentException(
                        "max_recovery_ms budget must be between 1 and " + MAX_WAIT_MILLIS
                    );
                }
                assertions.add(name);
                continue;
            }
            if (!ASSERTIONS.contains(name)) {
                throw new IllegalArgumentException("Unsupported assertion: " + name);
            }
            assertions.add(name);
        }
        return assertions;
    }

    private List<ObjectNode> awaitObservation(List<UUID> ids, long waitMillis)
        throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + Duration.ofMillis(waitMillis).toNanos();
        while (true) {
            List<ObjectNode> observed = readEvents(ids);
            Set<UUID> processed = processedIds(ids);
            boolean settled = observed.size() == ids.size()
                && observed.stream().allMatch(row -> {
                    String status = row.path("status").asText();
                    // PUBLISHED alone is not done: the consumer must process it.
                    return ("PUBLISHED".equals(status)
                            && processed.contains(UUID.fromString(row.path("id").asText())))
                        || "DEAD".equals(status)
                        || "FAILED".equals(status)
                        || "SKIPPED".equals(status);
                });
            if (settled || System.nanoTime() >= deadline) {
                return observed;
            }
            Thread.sleep(POLL_INTERVAL_MILLIS);
        }
    }

    private Set<UUID> processedIds(List<UUID> ids) throws SQLException {
        Set<UUID> processed = new java.util.HashSet<>();
        String sql = "SELECT event_id FROM consumer_processed_events "
            + "WHERE consumer_name = ? AND event_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            for (UUID id : ids) {
                statement.setString(1, consumerName);
                statement.setObject(2, id);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        processed.add(id);
                    }
                }
            }
        }
        return processed;
    }

    private List<ObjectNode> readEvents(List<UUID> ids) throws SQLException {
        if (ids.isEmpty()) {
            return List.of();
        }
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) placeholders.append(", ");
            placeholders.append("?");
        }
        String sql = """
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   status, retry_count, created_at, updated_at, correlation_id
            FROM outbox_events
            WHERE id IN (""" + placeholders + ")";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            for (int i = 0; i < ids.size(); i++) {
                statement.setObject(i + 1, ids.get(i));
            }
            try (ResultSet result = statement.executeQuery()) {
                List<ObjectNode> rows = new ArrayList<>();
                while (result.next()) {
                    ObjectNode row = JSON.createObjectNode();
                    row.put("id", result.getString("id"));
                    row.put("aggregateType", result.getString("aggregate_type"));
                    row.put("aggregateId", result.getString("aggregate_id"));
                    row.put("sequenceNumber", result.getLong("sequence_number"));
                    row.put("eventType", result.getString("event_type"));
                    row.put("status", result.getString("status"));
                    row.put("retryCount", result.getInt("retry_count"));
                    Timestamp created = result.getTimestamp("created_at");
                    Timestamp updated = result.getTimestamp("updated_at");
                    row.put("createdAt", created == null ? null : created.toInstant().toString());
                    row.put("updatedAt", updated == null ? null : updated.toInstant().toString());
                    row.put("correlationId", result.getString("correlation_id"));
                    rows.add(row);
                }
                return rows;
            }
        }
    }

    private List<ObjectNode> evaluate(
        List<String> assertions,
        List<ScenarioEvent> events,
        List<ObjectNode> observed,
        String correlationId,
        long durationMillis
    ) throws SQLException {
        Map<UUID, ObjectNode> byId = new LinkedHashMap<>();
        for (ObjectNode row : observed) {
            byId.put(UUID.fromString(row.path("id").asText()), row);
        }
        List<ObjectNode> results = new ArrayList<>();
        int processedCount = processedIds(new ArrayList<>(byId.keySet())).size();
        boolean allProcessed = processedCount == events.size();
        for (String assertion : assertions) {
            ObjectNode result = JSON.createObjectNode();
            result.put("assertion", assertion);
            boolean passed;
            String explanation;
            switch (assertion) {
                case "all_events_published" -> {
                    passed = byId.size() == events.size()
                        && byId.values().stream().allMatch(
                            row -> "PUBLISHED".equals(row.path("status").asText()));
                    explanation = passed
                        ? "All " + events.size() + " events reached PUBLISHED."
                        : "Some events did not reach PUBLISHED within the observation window.";
                }
                case "no_missing_events" -> {
                    long terminalFailures = byId.values().stream()
                        .filter(row -> {
                            String status = row.path("status").asText();
                            return "DEAD".equals(status) || "FAILED".equals(status)
                                || "SKIPPED".equals(status);
                        }).count();
                    passed = allProcessed && terminalFailures == 0;
                    explanation = passed
                        ? "Every enqueued event was processed by consumer " + consumerName + "."
                        : "Consumer " + consumerName + " processed " + processedCount
                            + " of " + events.size() + " events within the wait window.";
                }
                case "no_duplicate_database_effects" -> {
                    int duplicates = countDuplicateBusinessEffects(
                        new ArrayList<>(byId.keySet())
                    );
                    passed = allProcessed && duplicates == 0;
                    explanation = passed
                        ? "One projection row per event. This does not redeliver messages."
                        : !allProcessed
                            ? "Not verified: the consumer did not process every event."
                            : "Detected " + duplicates + " duplicate business projection row(s).";
                }
                case "no_dead_letters" -> {
                    int deadLetters = countDeadLetters(
                        new ArrayList<>(byId.keySet()), correlationId
                    );
                    passed = deadLetters == 0;
                    explanation = deadLetters == 0
                        ? "No consumer dead letters associated with this scenario."
                        : "Detected " + deadLetters + " consumer dead letter(s).";
                }
                case "aggregate_sequence_preserved" -> {
                    boolean ordered = true;
                    Map<String, List<Long>> sequences = new LinkedHashMap<>();
                    for (ObjectNode row : byId.values()) {
                        String key = row.path("aggregateType").asText()
                            + ":" + row.path("aggregateId").asText();
                        sequences.computeIfAbsent(key, ignored -> new ArrayList<>())
                            .add(row.path("sequenceNumber").asLong());
                    }
                    for (List<Long> values : sequences.values()) {
                        values.sort(Long::compareTo);
                        for (int i = 1; i < values.size(); i++) {
                            if (values.get(i) != values.get(i - 1) + 1) {
                                ordered = false;
                                break;
                            }
                        }
                    }
                    passed = ordered;
                    explanation = ordered
                        ? "Per-aggregate sequence numbers are contiguous."
                        : "A gap was detected in per-aggregate sequence numbers.";
                }
                default -> {
                    if (assertion.startsWith("max_recovery_ms:")) {
                        long budget = Long.parseLong(
                            assertion.substring("max_recovery_ms:".length())
                        );
                        passed = durationMillis <= budget;
                        explanation = passed
                            ? "Completed in " + durationMillis + " ms (budget " + budget + " ms)."
                            : "Took " + durationMillis + " ms, exceeding budget "
                                + budget + " ms.";
                    } else {
                        throw new IllegalArgumentException(
                            "Unsupported assertion: " + assertion
                        );
                    }
                }
            }
            result.put("passed", passed);
            result.put("explanation", explanation);
            results.add(result);
        }
        return results;
    }

    private int countDuplicateBusinessEffects(List<UUID> ids) throws SQLException {
        if (ids.isEmpty()) return 0;
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) placeholders.append(", ");
            placeholders.append("?");
        }
        String sql = """
            SELECT COUNT(*) FROM (
                SELECT consumer_name, event_id, COUNT(*) AS effects
                FROM consumer_processed_events
                WHERE event_id IN (""" + placeholders + """
                )
                GROUP BY consumer_name, event_id
                HAVING COUNT(*) > 1
            ) duplicates
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            for (int i = 0; i < ids.size(); i++) {
                statement.setObject(i + 1, ids.get(i));
            }
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private int countDeadLetters(List<UUID> ids, String correlationId)
        throws SQLException {
        if (ids.isEmpty()) return 0;
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) placeholders.append(", ");
            placeholders.append("?");
        }
        StringBuilder idClauses = new StringBuilder();
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) idClauses.append(" OR ");
            idClauses.append("record_value LIKE ? OR record_headers::text LIKE ?");
        }
        String sql = """
            SELECT COUNT(*) FROM consumer_dead_letters
            WHERE record_headers::text LIKE ? OR record_value LIKE ?
            """ + (idClauses.length() == 0 ? "" : " OR (" + idClauses + ")");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, "%" + correlationId + "%");
            statement.setString(2, "%" + correlationId + "%");
            int index = 3;
            for (UUID id : ids) {
                String needle = "%" + id + "%";
                statement.setString(index++, needle);
                statement.setString(index++, needle);
            }
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private static ArrayNode stringsArray(List<String> values) {
        ArrayNode items = JSON.createArrayNode();
        values.forEach(items::add);
        return items;
    }

    private static ArrayNode eventsArray(List<ScenarioEvent> values) {
        ArrayNode items = JSON.createArrayNode();
        for (ScenarioEvent value : values) {
            ObjectNode node = items.addObject();
            node.put("aggregateType", value.aggregateType());
            node.put("aggregateId", value.aggregateId());
            node.put("eventType", value.eventType());
            node.put("payload", parsePayload(value.payload()));
        }
        return items;
    }

    private static JsonNode parsePayload(String payload) {
        try {
            return JSON.readTree(payload);
        } catch (Exception ignored) {
            return JSON.getNodeFactory().textNode(payload);
        }
    }

    private static ArrayNode observedArray(List<ObjectNode> rows) {
        ArrayNode items = JSON.createArrayNode();
        rows.forEach(items::add);
        return items;
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private record ScenarioEvent(
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) {}
}
