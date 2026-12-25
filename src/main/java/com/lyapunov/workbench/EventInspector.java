package com.lyapunov.workbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Read model for the workbench Event Inspector.
 *
 * <p>Assembles the lifecycle timeline from {@code outbox_events},
 * {@code event_history}, {@code consumer_inbox},
 * {@code consumer_processed_events} and {@code consumer_dead_letters}, and
 * derives an honest delivery-guarantee assessment plus operator diagnosis.
 * No business logic is executed here: this is a strictly read-only view over
 * the existing reliability engine's state.
 */
public final class EventInspector {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final List<String> TIMELINE_STAGES = List.of(
        "OUTBOX_PERSISTED",
        "WORKER_CLAIMED",
        "KAFKA_PUBLISHED",
        "CONSUMER_RECEIVED",
        "INBOX_DEDUP_COMMITTED",
        "BUSINESS_PROJECTION_UPDATED"
    );

    private final DataSource dataSource;

    public EventInspector(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    public ObjectNode listEvents(Map<String, String> query) throws SQLException {
        int limit = parseBounded(query.getOrDefault("limit", "50"), "limit", 1, 200);
        int offset = parseBounded(query.getOrDefault("offset", "0"), "offset", 0, 1_000_000);
        String status = query.get("status");
        String aggregateType = query.get("aggregateType");
        String correlationId = query.get("correlationId");

        StringBuilder sql = new StringBuilder("""
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   payload, status, retry_count, claimed_by, claim_token,
                   lease_expires_at, created_at, updated_at, correlation_id
            FROM outbox_events
            WHERE 1 = 1
            """);
        List<Object> parameters = new ArrayList<>();
        if (status != null && !status.isBlank()) {
            sql.append(" AND status = ?");
            parameters.add(status.trim().toUpperCase(java.util.Locale.ROOT));
        }
        if (aggregateType != null && !aggregateType.isBlank()) {
            sql.append(" AND aggregate_type = ?");
            parameters.add(aggregateType.trim());
        }
        if (correlationId != null && !correlationId.isBlank()) {
            sql.append(" AND correlation_id = ?");
            parameters.add(correlationId.trim());
        }
        sql.append(" ORDER BY created_at DESC, sequence_number DESC LIMIT ? OFFSET ?");
        parameters.add(limit);
        parameters.add(offset);

        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql.toString())) {
            for (int i = 0; i < parameters.size(); i++) {
                statement.setObject(i + 1, parameters.get(i));
            }
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode events = JSON.createArrayNode();
                while (result.next()) {
                    events.add(eventJson(result));
                }
                ObjectNode response = JSON.createObjectNode();
                response.put("limit", limit);
                response.put("offset", offset);
                response.put("count", events.size());
                response.set("events", events);
                return response;
            }
        }
    }

    public Optional<ObjectNode> inspect(UUID eventId) throws SQLException {
        ObjectNode event;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                       payload, status, retry_count, claimed_by, claim_token,
                       lease_expires_at, created_at, updated_at, correlation_id
                FROM outbox_events WHERE id = ?
                """)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                event = eventJson(result);
            }
        }

        ArrayNode history = history(eventId);
        ArrayNode inbox = inbox(eventId);
        ArrayNode processed = processed(eventId);
        ArrayNode deadLetters = deadLetters(eventId);
        ArrayNode correlated = correlatedEvents(event);

        ObjectNode response = JSON.createObjectNode();
        response.set("event", event);
        response.set("timeline", timeline(event, history, inbox, processed, deadLetters));
        response.set("history", history);
        response.set("consumerInbox", inbox);
        response.set("consumerProcessing", processed);
        response.set("deadLetters", deadLetters);
        response.set("correlatedEvents", correlated);
        response.set("deliveryGuarantee",
            deliveryGuarantee(event, inbox, processed));
        response.set("diagnosis", diagnosis(event, history, deadLetters));
        return Optional.of(response);
    }

    private ArrayNode history(UUID eventId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT id, action, worker_id, details, occurred_at, correlation_id
                FROM event_history
                WHERE event_id = ?
                ORDER BY occurred_at ASC, id ASC
                """)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("id", result.getString("id"));
                    node.put("action", result.getString("action"));
                    node.put("workerId", result.getString("worker_id"));
                    JsonNode details = parseJson(result.getString("details"));
                    if (details == null) {
                        node.putNull("details");
                    } else {
                        node.set("details", details);
                    }
                    node.put("occurredAt", instant(result.getTimestamp("occurred_at")));
                    node.put("correlationId", result.getString("correlation_id"));
                }
                return items;
            }
        }
    }

    private ArrayNode inbox(UUID eventId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT consumer_name, event_id, event_type, received_at,
                       processed_at, correlation_id
                FROM consumer_inbox
                WHERE event_id = ?
                ORDER BY received_at ASC, consumer_name ASC
                """)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("consumerName", result.getString("consumer_name"));
                    node.put("eventId", result.getString("event_id"));
                    node.put("eventType", result.getString("event_type"));
                    node.put("receivedAt", instant(result.getTimestamp("received_at")));
                    node.put("processedAt", instant(result.getTimestamp("processed_at")));
                    node.put("correlationId", result.getString("correlation_id"));
                }
                return items;
            }
        }
    }

    private ArrayNode processed(UUID eventId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT consumer_name, event_id, event_type, aggregate_type,
                       aggregate_id, sequence_number, processed_at, correlation_id
                FROM consumer_processed_events
                WHERE event_id = ?
                ORDER BY processed_at ASC, consumer_name ASC
                """)) {
            statement.setObject(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("consumerName", result.getString("consumer_name"));
                    node.put("eventId", result.getString("event_id"));
                    node.put("eventType", result.getString("event_type"));
                    node.put("aggregateType", result.getString("aggregate_type"));
                    node.put("aggregateId", result.getString("aggregate_id"));
                    node.put("sequenceNumber", result.getLong("sequence_number"));
                    node.put("processedAt", instant(result.getTimestamp("processed_at")));
                    node.put("correlationId", result.getString("correlation_id"));
                }
                return items;
            }
        }
    }

    private ArrayNode deadLetters(UUID eventId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT id, consumer_name, topic, partition_id, message_offset,
                       error_type, error_message, attempts, status, created_at,
                       resolution_operator, resolution_reason
                FROM consumer_dead_letters
                WHERE record_value LIKE ? OR record_headers::text LIKE ?
                ORDER BY created_at DESC
                LIMIT 25
                """)) {
            String needle = "%" + eventId + "%";
            statement.setString(1, needle);
            statement.setString(2, needle);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("id", result.getLong("id"));
                    node.put("consumerName", result.getString("consumer_name"));
                    node.put("topic", result.getString("topic"));
                    node.put("partitionId", result.getInt("partition_id"));
                    node.put("messageOffset", result.getLong("message_offset"));
                    node.put("errorType", result.getString("error_type"));
                    node.put("errorMessage", result.getString("error_message"));
                    node.put("attempts", result.getInt("attempts"));
                    node.put("status", result.getString("status"));
                    node.put("createdAt", instant(result.getTimestamp("created_at")));
                    node.put("resolutionOperator", result.getString("resolution_operator"));
                    node.put("resolutionReason", result.getString("resolution_reason"));
                }
                return items;
            }
        }
    }

    private ArrayNode correlatedEvents(ObjectNode event) throws SQLException {
        JsonNode correlation = event.get("correlationId");
        if (correlation == null || correlation.isNull()
            || correlation.asText().isBlank()) {
            return JSON.createArrayNode();
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement("""
                SELECT id, aggregate_type, aggregate_id, sequence_number,
                       event_type, status, created_at
                FROM outbox_events
                WHERE correlation_id = ?
                ORDER BY created_at ASC, sequence_number ASC
                LIMIT 50
                """)) {
            statement.setString(1, correlation.asText());
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("id", result.getString("id"));
                    node.put("aggregateType", result.getString("aggregate_type"));
                    node.put("aggregateId", result.getString("aggregate_id"));
                    node.put("sequenceNumber", result.getLong("sequence_number"));
                    node.put("eventType", result.getString("event_type"));
                    node.put("status", result.getString("status"));
                    node.put("createdAt", instant(result.getTimestamp("created_at")));
                }
                return items;
            }
        }
    }

    private static ArrayNode timeline(
        ObjectNode event,
        ArrayNode history,
        ArrayNode inbox,
        ArrayNode processed,
        ArrayNode deadLetters
    ) {
        ArrayNode stages = JSON.createArrayNode();
        for (String stage : TIMELINE_STAGES) {
            ObjectNode entry = stages.addObject();
            entry.put("stage", stage);
            entry.put("reached", false);
            entry.put("occurredAt", (String) null);
            entry.put("details", (String) null);

            String action = switch (stage) {
                case "OUTBOX_PERSISTED" -> "EVENT_ENQUEUED";
                case "WORKER_CLAIMED" -> "EVENT_CLAIMED";
                case "KAFKA_PUBLISHED" -> "EVENT_PUBLISHED";
                default -> null;
            };
            if (action != null) {
                for (JsonNode row : history) {
                    if (action.equals(row.path("action").asText())) {
                        entry.put("reached", true);
                        entry.put("occurredAt", row.path("occurredAt").asText());
                        entry.put("details", row.path("details").toString());
                        break;
                    }
                }
                if (!entry.path("reached").asBoolean()
                    && "OUTBOX_PERSISTED".equals(stage)) {
                    entry.put("reached", true);
                    entry.put("occurredAt", event.path("createdAt").asText());
                    entry.put("details", "{\"status\":\"" + event.path("status").asText() + "\"}");
                }
            } else if ("CONSUMER_RECEIVED".equals(stage) && inbox.size() > 0) {
                entry.put("reached", true);
                entry.put("occurredAt", inbox.get(0).path("receivedAt").asText());
                entry.put("details", "{\"consumers\":" + inbox.size() + "}");
            } else if ("INBOX_DEDUP_COMMITTED".equals(stage)
                && inbox.size() > 0 && inbox.get(0).path("processedAt").isTextual()) {
                entry.put("reached", true);
                entry.put("occurredAt", inbox.get(0).path("processedAt").asText());
                entry.put("details", "{\"consumer_inbox_rows\":" + inbox.size() + "}");
            } else if ("BUSINESS_PROJECTION_UPDATED".equals(stage)
                && processed.size() > 0) {
                entry.put("reached", true);
                entry.put("occurredAt", processed.get(0).path("processedAt").asText());
                entry.put("details", "{\"consumer_processed_rows\":" + processed.size() + "}");
            }
        }

        for (JsonNode letter : deadLetters) {
            ObjectNode entry = stages.addObject();
            entry.put("stage", "DEAD_LETTERED");
            entry.put("reached", true);
            entry.put("occurredAt", letter.path("createdAt").asText());
            entry.put("details", letter.path("errorType").asText() + ": "
                + letter.path("errorMessage").asText());
        }
        return stages;
    }

    private static ObjectNode deliveryGuarantee(
        ObjectNode event,
        ArrayNode inbox,
        ArrayNode processed
    ) {
        ObjectNode node = JSON.createObjectNode();
        node.put("deliveryModel", "AT_LEAST_ONCE");
        node.put("explanation",
            "LYAPUNOV guarantees at-least-once Kafka delivery with transactional "
                + "inbox deduplication (consumer_name, event_id); exactly-once "
                + "delivery across separate systems is not possible under the "
                + "Two-Generals problem.");
        node.put("correlationId", event.path("correlationId").asText());
        node.put("outboxRecorded", true);
        node.put("inboxConsumerCount", inbox.size());
        node.put("businessEffectCount", processed.size());
        node.put("duplicateBusinessEffects",
            Math.max(0, processed.size() - distinctConsumers(processed)));
        node.put("inboxDeduplicationObserved",
            inbox.size() > 0
                && processed.size() > 0
                && processed.size() <= inbox.size());
        node.put("aggregateSequence", event.path("sequenceNumber").asLong());
        return node;
    }

    private static int distinctConsumers(ArrayNode rows) {
        java.util.Set<String> consumers = new java.util.HashSet<>();
        for (JsonNode row : rows) {
            consumers.add(row.path("consumerName").asText());
        }
        return consumers.size();
    }

    private static ObjectNode diagnosis(
        ObjectNode event,
        ArrayNode history,
        ArrayNode deadLetters
    ) {
        ObjectNode node = JSON.createObjectNode();
        String status = event.path("status").asText();
        ArrayNode suggested = node.putArray("suggestedInvestigation");
        String reason;

        if ("DEAD".equals(status) || "FAILED".equals(status)) {
            reason = "Outbox event reached terminal status " + status
                + " after " + event.path("retryCount").asInt() + " retries.";
            suggested.add("Inspect Kafka broker availability and worker logs.");
            suggested.add("Check /api/v1/workers for heartbeat and stale claim counts.");
            suggested.add("After fixing the root cause, retry the dead outbox event "
                + "through the operator CLI; the consumer inbox prevents duplicate effects.");
        } else if (deadLetters.size() > 0) {
            JsonNode last = deadLetters.get(0);
            reason = "Consumer dead letter recorded: "
                + last.path("errorType").asText() + " — "
                + last.path("errorMessage").asText();
            suggested.add("Inspect consumer database availability before replaying.");
            suggested.add("Verify the payload against the consumer schema.");
            suggested.add("Resolve via /api/v1/consumer-dead-letters/{id}/replay or /skip "
                + "with an operator reason; replay preserves inbox deduplication.");
        } else if ("PENDING".equals(status) || "CLAIMED".equals(status)) {
            reason = "Event is still in flight (" + status + "); "
                + "consumer processing has not been observed yet.";
            suggested.add("Confirm the relay worker and consumer processes are running.");
            suggested.add("Check lease expiry and retry scheduling on the event.");
            suggested.add("Refresh this inspector after the next poll cycle.");
        } else {
            reason = "Event published and no dead letter associated with this event.";
            suggested.add("Inspect the consumer inbox and processed projection rows below.");
            suggested.add("Use a scenario with duplicate delivery to verify idempotency.");
        }

        JsonNode lastFailure = null;
        for (JsonNode row : history) {
            if ("EVENT_FAILED".equals(row.path("action").asText())) {
                lastFailure = row;
            }
        }
        node.put("status", "DEAD".equals(status) || "FAILED".equals(status)
            || deadLetters.size() > 0 ? "ATTENTION" : "OK");
        node.put("reason", reason);
        if (lastFailure != null) {
            node.set("lastFailure", lastFailure);
        } else {
            node.putNull("lastFailure");
        }
        return node;
    }

    private static ObjectNode eventJson(ResultSet result) throws SQLException {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", result.getString("id"));
        node.put("aggregateType", result.getString("aggregate_type"));
        node.put("aggregateId", result.getString("aggregate_id"));
        node.put("sequenceNumber", result.getLong("sequence_number"));
        node.put("eventType", result.getString("event_type"));
        node.set("payload", parseJson(result.getString("payload")));
        node.put("status", result.getString("status"));
        node.put("retryCount", result.getInt("retry_count"));
        node.put("claimedBy", result.getString("claimed_by"));
        node.put("claimToken", result.getString("claim_token"));
        node.put("leaseExpiresAt", instant(result.getTimestamp("lease_expires_at")));
        node.put("createdAt", instant(result.getTimestamp("created_at")));
        node.put("updatedAt", instant(result.getTimestamp("updated_at")));
        node.put("correlationId", result.getString("correlation_id"));
        return node;
    }

    private static JsonNode parseJson(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return JSON.readTree(value);
        } catch (Exception ignored) {
            return JSON.getNodeFactory().textNode(value);
        }
    }

    private static String instant(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant().toString();
    }

    private static int parseBounded(String value, String field, int min, int max) {
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(field + " must be a valid integer");
        }
        if (parsed < min || parsed > max) {
            throw new IllegalArgumentException(
                field + " must be between " + min + " and " + max
            );
        }
        return parsed;
    }
}
