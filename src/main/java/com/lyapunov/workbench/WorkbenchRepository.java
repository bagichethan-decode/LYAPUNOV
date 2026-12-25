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
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Principal-scoped persistence for saved event collections, declarative
 * scenarios and immutable scenario execution reports.
 *
 * <p>Every query includes the authenticated principal in its predicate so
 * distinct operators or workspaces cannot read or overwrite each other's
 * workbench state.
 */
public final class WorkbenchRepository {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final DataSource dataSource;

    public WorkbenchRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    public ArrayNode listCollections(String principal) throws SQLException {
        String sql = """
            SELECT id, name, description, events, created_at, updated_at
            FROM workbench_collections
            WHERE principal = ?
            ORDER BY updated_at DESC, name ASC
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("id", result.getString("id"));
                    node.put("name", result.getString("name"));
                    node.put("description", result.getString("description"));
                    node.set("events", toNode(result.getString("events")));
                    node.put("createdAt", instant(result.getTimestamp("created_at")));
                    node.put("updatedAt", instant(result.getTimestamp("updated_at")));
                }
                return items;
            }
        }
    }

    public Optional<ObjectNode> findCollection(String principal, UUID id)
        throws SQLException {
        return findOne(principal, id, "workbench_collections",
            "SELECT id, name, description, events, created_at, updated_at "
                + "FROM workbench_collections WHERE principal = ? AND id = ?");
    }

    public ObjectNode createCollection(
        String principal,
        String name,
        String description,
        JsonNode events
    ) throws SQLException {
        String sql = """
            INSERT INTO workbench_collections (principal, name, description, events)
            VALUES (?, ?, ?, ?::jsonb)
            RETURNING id, name, description, events, created_at, updated_at
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setString(2, name);
            statement.setString(3, description);
            statement.setString(4, events.toString());
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return collectionJson(result);
            }
        }
    }

    public Optional<ObjectNode> updateCollection(
        String principal,
        UUID id,
        String name,
        String description,
        JsonNode events
    ) throws SQLException {
        String sql = """
            UPDATE workbench_collections
            SET name = ?, description = ?, events = ?::jsonb,
                updated_at = clock_timestamp()
            WHERE principal = ? AND id = ?
            RETURNING id, name, description, events, created_at, updated_at
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, name);
            statement.setString(2, description);
            statement.setString(3, events.toString());
            statement.setString(4, principal);
            statement.setObject(5, id, java.sql.Types.OTHER);
            try (ResultSet result = statement.executeQuery()) {
                return result.next()
                    ? Optional.of(collectionJson(result))
                    : Optional.empty();
            }
        }
    }

    public boolean deleteCollection(String principal, UUID id) throws SQLException {
        return deleteOne(principal, id, "workbench_collections");
    }

    public ArrayNode listScenarios(String principal) throws SQLException {
        String sql = """
            SELECT id, name, description, definition, created_at, updated_at
            FROM workbench_scenarios
            WHERE principal = ?
            ORDER BY updated_at DESC, name ASC
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = items.addObject();
                    node.put("id", result.getString("id"));
                    node.put("name", result.getString("name"));
                    node.put("description", result.getString("description"));
                    node.set("definition", toNode(result.getString("definition")));
                    node.put("createdAt", instant(result.getTimestamp("created_at")));
                    node.put("updatedAt", instant(result.getTimestamp("updated_at")));
                }
                return items;
            }
        }
    }

    public Optional<ObjectNode> findScenario(String principal, UUID id)
        throws SQLException {
        return findOne(principal, id, "workbench_scenarios",
            "SELECT id, name, description, definition, created_at, updated_at "
                + "FROM workbench_scenarios WHERE principal = ? AND id = ?");
    }

    public ObjectNode createScenario(
        String principal,
        String name,
        String description,
        JsonNode definition
    ) throws SQLException {
        String sql = """
            INSERT INTO workbench_scenarios (principal, name, description, definition)
            VALUES (?, ?, ?, ?::jsonb)
            RETURNING id, name, description, definition, created_at, updated_at
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setString(2, name);
            statement.setString(3, description);
            statement.setString(4, definition.toString());
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return scenarioJson(result);
            }
        }
    }

    public Optional<ObjectNode> updateScenario(
        String principal,
        UUID id,
        String name,
        String description,
        JsonNode definition
    ) throws SQLException {
        String sql = """
            UPDATE workbench_scenarios
            SET name = ?, description = ?, definition = ?::jsonb,
                updated_at = clock_timestamp()
            WHERE principal = ? AND id = ?
            RETURNING id, name, description, definition, created_at, updated_at
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, name);
            statement.setString(2, description);
            statement.setString(3, definition.toString());
            statement.setString(4, principal);
            statement.setObject(5, id, java.sql.Types.OTHER);
            try (ResultSet result = statement.executeQuery()) {
                return result.next()
                    ? Optional.of(scenarioJson(result))
                    : Optional.empty();
            }
        }
    }

    public boolean deleteScenario(String principal, UUID id) throws SQLException {
        return deleteOne(principal, id, "workbench_scenarios");
    }

    public ObjectNode saveRun(String principal, UUID scenarioId, ObjectNode report)
        throws SQLException {
        String sql = """
            INSERT INTO workbench_scenario_runs
                (principal, scenario_id, scenario_name, correlation_id,
                 verdict, duration_ms, report)
            VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)
            RETURNING id, started_at, finished_at
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            if (scenarioId == null) {
                statement.setNull(2, java.sql.Types.OTHER);
            } else {
                statement.setObject(2, scenarioId);
            }
            statement.setString(3, report.path("scenarioName").asText("ad-hoc"));
            statement.setString(4, report.path("correlationId").asText());
            statement.setString(5, report.path("verdict").asText());
            statement.setLong(6, report.path("metrics").path("durationMillis").asLong());
            statement.setString(7, report.toString());
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                report.put("runId", result.getString("id"));
                report.put("startedAt", instant(result.getTimestamp("started_at")));
                report.put("finishedAt", instant(result.getTimestamp("finished_at")));
                return report;
            }
        }
    }

    public ArrayNode listRuns(String principal, int limit) throws SQLException {
        String sql = """
            SELECT id, scenario_id, scenario_name, correlation_id,
                   verdict, duration_ms, report, started_at, finished_at
            FROM workbench_scenario_runs
            WHERE principal = ?
            ORDER BY finished_at DESC
            LIMIT ?
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                ArrayNode items = JSON.createArrayNode();
                while (result.next()) {
                    ObjectNode node = runJson(result);
                    node.set("report", toNode(result.getString("report")));
                    items.add(node);
                }
                return items;
            }
        }
    }

    public Optional<ObjectNode> findRun(String principal, UUID id) throws SQLException {
        String sql = """
            SELECT id, scenario_id, scenario_name, correlation_id,
                   verdict, duration_ms, report, started_at, finished_at
            FROM workbench_scenario_runs
            WHERE principal = ? AND id = ?
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setObject(2, id, java.sql.Types.OTHER);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                ObjectNode node = runJson(result);
                node.set("report", toNode(result.getString("report")));
                return Optional.of(node);
            }
        }
    }

    private static ObjectNode runJson(ResultSet result) throws SQLException {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", result.getString("id"));
        String scenarioId = result.getString("scenario_id");
        if (scenarioId == null) {
            node.putNull("scenarioId");
        } else {
            node.put("scenarioId", scenarioId);
        }
        node.put("scenarioName", result.getString("scenario_name"));
        node.put("correlationId", result.getString("correlation_id"));
        node.put("verdict", result.getString("verdict"));
        node.put("durationMillis", result.getLong("duration_ms"));
        node.put("startedAt", instant(result.getTimestamp("started_at")));
        node.put("finishedAt", instant(result.getTimestamp("finished_at")));
        return node;
    }

    private Optional<ObjectNode> findOne(
        String principal,
        UUID id,
        String table,
        String sql
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setObject(2, id, java.sql.Types.OTHER);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                ObjectNode node = JSON.createObjectNode();
                node.put("id", result.getString("id"));
                node.put("name", result.getString("name"));
                node.put("description", result.getString("description"));
                String column = table.equals("workbench_collections")
                    ? "events" : "definition";
                node.set(column.equals("events") ? "events" : "definition",
                    toNode(result.getString(column)));
                node.put("createdAt", instant(result.getTimestamp("created_at")));
                node.put("updatedAt", instant(result.getTimestamp("updated_at")));
                return Optional.of(node);
            }
        }
    }

    private boolean deleteOne(String principal, UUID id, String table)
        throws SQLException {
        String sql = "DELETE FROM " + table + " WHERE principal = ? AND id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement statement = conn.prepareStatement(sql)) {
            statement.setString(1, principal);
            statement.setObject(2, id, java.sql.Types.OTHER);
            return statement.executeUpdate() > 0;
        }
    }

    private static ObjectNode collectionJson(ResultSet result) throws SQLException {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", result.getString("id"));
        node.put("name", result.getString("name"));
        node.put("description", result.getString("description"));
        node.set("events", toNode(result.getString("events")));
        node.put("createdAt", instant(result.getTimestamp("created_at")));
        node.put("updatedAt", instant(result.getTimestamp("updated_at")));
        return node;
    }

    private static ObjectNode scenarioJson(ResultSet result) throws SQLException {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", result.getString("id"));
        node.put("name", result.getString("name"));
        node.put("description", result.getString("description"));
        node.set("definition", toNode(result.getString("definition")));
        node.put("createdAt", instant(result.getTimestamp("created_at")));
        node.put("updatedAt", instant(result.getTimestamp("updated_at")));
        return node;
    }

    private static JsonNode toNode(String json) throws SQLException {
        try {
            return JSON.readTree(json);
        } catch (Exception exception) {
            throw new SQLException("Invalid stored JSON document", exception);
        }
    }

    private static String instant(Timestamp timestamp) {
        return timestamp == null
            ? null : timestamp.toInstant().toString();
    }
}
