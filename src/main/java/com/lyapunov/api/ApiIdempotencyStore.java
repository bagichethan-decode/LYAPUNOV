package com.lyapunov.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.model.OutboxEvent;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Makes {@code POST /api/v1/events} retry-safe by recording the idempotency key
 * and the resulting response in the same PostgreSQL transaction as the outbox row.
 *
 * <p>Keys are scoped to the authenticated principal, the route scope and the
 * caller-supplied key. Concurrent retries of the same tuple are serialized by a
 * transaction-scoped advisory lock. Replaying an identical request returns the
 * original response; reusing a key with a different request body is rejected as
 * a conflict. Different principals can safely reuse the same key without
 * observing or overwriting each other's responses.
 */
public final class ApiIdempotencyStore {

    public static final String SCOPE_CREATE_EVENT = "POST /api/v1/events";

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String LOCK_SQL =
        "SELECT pg_advisory_xact_lock(hashtext(?))";

    private static final String SELECT_SQL = """
        SELECT request_hash, response_status, response_body
        FROM api_idempotency_keys
        WHERE principal = ? AND scope = ? AND idempotency_key = ?
        """;

    private static final String INSERT_SQL = """
        INSERT INTO api_idempotency_keys (
            idempotency_key, scope, request_hash, event_id,
            principal, response_status, response_body
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """;

    private final DataSource dataSource;

    public ApiIdempotencyStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /**
     * @param key caller-provided Idempotency-Key
     * @param scope route scope (for example {@link #SCOPE_CREATE_EVENT})
     * @param requestHash SHA-256 hex of the canonical request body
     * @param principal authenticated subject
     * @param inserter callback that inserts the outbox row on the given connection
     * @return original or replayed response
     */
    public IdempotencyResult execute(
        String key,
        String scope,
        String requestHash,
        String principal,
        EventInserter inserter
    ) throws SQLException {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(scope, "scope must not be null");
        Objects.requireNonNull(requestHash, "requestHash must not be null");
        Objects.requireNonNull(principal, "principal must not be null");
        Objects.requireNonNull(inserter, "inserter must not be null");

        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);

            try {
                try (PreparedStatement lock = connection.prepareStatement(LOCK_SQL)) {
                    lock.setString(1, principal + ":" + scope + ":" + key);
                    lock.execute();
                }

                String existingHash;
                int existingStatus;
                ObjectNode existingBody;
                try (PreparedStatement select = connection.prepareStatement(SELECT_SQL)) {
                    select.setString(1, principal);
                    select.setString(2, scope);
                    select.setString(3, key);
                    try (ResultSet rs = select.executeQuery()) {
                        if (rs.next()) {
                            existingHash = rs.getString("request_hash");
                            existingStatus = rs.getInt("response_status");
                            existingBody = parseBody(rs.getString("response_body"));
                            connection.commit();
                            if (!existingHash.equals(requestHash)) {
                                throw new IdempotencyConflictException(
                                    "Idempotency-Key was already used with a different request body"
                                );
                            }
                            return new IdempotencyResult(existingStatus, existingBody, true);
                        }
                    }
                }

                UUID eventId = UUID.randomUUID();
                OutboxEvent event;
                try {
                    event = inserter.insert(connection, eventId);
                } catch (SQLException failure) {
                    if ("23505".equals(failure.getSQLState())) {
                        throw new IdempotencyConflictException(
                            "An event with the requested eventId already exists", failure
                        );
                    }
                    throw failure;
                }

                ObjectNode body = eventResponse(event);
                try (PreparedStatement insert = connection.prepareStatement(INSERT_SQL)) {
                    insert.setString(1, key);
                    insert.setString(2, scope);
                    insert.setString(3, requestHash);
                    insert.setObject(4, event.id());
                    insert.setString(5, principal);
                    insert.setInt(6, 201);
                    insert.setString(7, writeBody(body));
                    if (insert.executeUpdate() != 1) {
                        throw new SQLException("Failed to persist idempotency record");
                    }
                }

                connection.commit();
                return new IdempotencyResult(201, body, false);

            } catch (SQLException | RuntimeException failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            } finally {
                try {
                    connection.setAutoCommit(originalAutoCommit);
                } catch (SQLException ignored) {
                    // Connection is about to be closed.
                }
            }
        }
    }

    /**
     * Builds the canonical 201 response body shared by fresh and replayed requests.
     */
    public static ObjectNode eventResponse(OutboxEvent event) {
        ObjectNode response = JSON.createObjectNode();
        response.put("id", event.id().toString());
        response.put("aggregateType", event.aggregateType());
        response.put("aggregateId", event.aggregateId());
        response.put("sequenceNumber", event.sequenceNumber());
        response.put("eventType", event.eventType());
        response.put("status", event.status().name());
        response.put("createdAt", event.createdAt().toString());
        return response;
    }

    /**
     * Computes a deterministic SHA-256 hex digest of a JSON request body so
     * retries with equivalent JSON (regardless of formatting or key order)
     * share the same hash.
     */
    public static String hashRequest(com.fasterxml.jackson.databind.JsonNode node)
        throws SQLException {
        try {
            String canonical = JSON.writeValueAsString(canonicalize(node));
            byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(canonical.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xf, 16));
                hex.append(Character.forDigit(b & 0xf, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException | com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new SQLException("Could not hash request body", failure);
        }
    }

    private static ObjectNode parseBody(String json) throws SQLException {
        try {
            return (ObjectNode) JSON.readTree(json);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new SQLException("Could not parse stored idempotency response", failure);
        }
    }

    private static String writeBody(ObjectNode body) throws SQLException {
        try {
            return JSON.writeValueAsString(body);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new SQLException("Could not serialize idempotency response", failure);
        }
    }

    private static Object canonicalize(com.fasterxml.jackson.databind.JsonNode node) {
        if (node.isObject()) {
            Map<String, Object> sorted = new TreeMap<>();
            node.fields().forEachRemaining(entry ->
                sorted.put(entry.getKey(), canonicalize(entry.getValue()))
            );
            return sorted;
        }
        if (node.isArray()) {
            java.util.List<Object> items = new java.util.ArrayList<>();
            for (com.fasterxml.jackson.databind.JsonNode item : node) {
                items.add(canonicalize(item));
            }
            return items;
        }
        if (node.isTextual()) {
            return node.textValue();
        }
        if (node.isNumber()) {
            return node.numberValue();
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        return null;
    }

    @FunctionalInterface
    public interface EventInserter {
        OutboxEvent insert(Connection connection, UUID eventId) throws SQLException;
    }

    public record IdempotencyResult(int status, ObjectNode body, boolean replayed) {
    }

    public static final class IdempotencyConflictException extends RuntimeException {
        public IdempotencyConflictException(String message) {
            super(message);
        }

        public IdempotencyConflictException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
