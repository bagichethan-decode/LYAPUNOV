package com.lyapunov.schema;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Verifies that the PostgreSQL schema matches the applied Flyway migration
 * history. Detects missing tables/columns, failed migration rows and drift
 * between expected versioned objects and the live database.
 */
public final class SchemaDriftChecker {

    private static final Map<String, List<String>> REQUIRED_COLUMNS =
        new LinkedHashMap<>();

    static {
        REQUIRED_COLUMNS.put("outbox_events", List.of(
            "id", "aggregate_type", "aggregate_id", "sequence_number", "event_type",
            "payload", "status", "retry_count", "claimed_by", "claim_token",
            "lease_expires_at", "next_attempt_at", "created_at", "updated_at",
            "correlation_id"
        ));
        REQUIRED_COLUMNS.put("event_history", List.of(
            "id", "event_id", "aggregate_type", "aggregate_id", "sequence_number",
            "event_type", "action", "worker_id", "details", "occurred_at",
            "correlation_id"
        ));
        REQUIRED_COLUMNS.put("worker_heartbeats", List.of(
            "worker_id", "instance_id", "status", "started_at", "last_seen_at",
            "last_successful_publish_at", "published_count", "failed_count",
            "stale_claim_count", "last_error"
        ));
        REQUIRED_COLUMNS.put("consumer_inbox", List.of(
            "consumer_name", "event_id", "event_type", "received_at", "processed_at",
            "correlation_id"
        ));
        REQUIRED_COLUMNS.put("consumer_dead_letters", List.of(
            "id", "consumer_name", "topic", "partition_id", "message_offset",
            "record_key", "record_value", "record_headers", "error_type",
            "error_message", "attempts", "status", "resolution_operator",
            "resolution_reason", "resolved_at", "created_at", "last_attempt_at"
        ));
        REQUIRED_COLUMNS.put("consumer_processed_events", List.of(
            "consumer_name", "event_id", "event_type", "aggregate_type",
            "aggregate_id", "sequence_number", "payload", "processed_at",
            "correlation_id"
        ));
        REQUIRED_COLUMNS.put("chaos_commands", List.of(
            "id", "fault", "duration_ms", "requested_by", "created_at",
            "expires_at", "cleared_at"
        ));
        REQUIRED_COLUMNS.put("api_idempotency_keys", List.of(
            "idempotency_key", "scope", "request_hash", "event_id", "principal",
            "response_status", "response_body", "created_at"
        ));
        REQUIRED_COLUMNS.put("lyapunov_schema_audit", List.of(
            "id", "action", "from_version", "to_version", "applied_by",
            "details", "occurred_at"
        ));
        REQUIRED_COLUMNS.put("workbench_collections", List.of(
            "id", "principal", "name", "description", "events", "created_at",
            "updated_at"
        ));
        REQUIRED_COLUMNS.put("workbench_scenarios", List.of(
            "id", "principal", "name", "description", "definition", "created_at",
            "updated_at"
        ));
        REQUIRED_COLUMNS.put("workbench_scenario_runs", List.of(
            "id", "principal", "scenario_id", "scenario_name", "correlation_id",
            "verdict", "duration_ms", "report", "started_at", "finished_at"
        ));
    }

    private SchemaDriftChecker() {
    }

    /** Throws {@link IllegalStateException} listing every detected drift. */
    public static void verify(DataSource dataSource) throws SQLException {
        List<String> drift = detect(dataSource);
        if (!drift.isEmpty()) {
            throw new IllegalStateException(
                "LYAPUNOV schema drift detected: " + String.join("; ", drift)
            );
        }
    }

    /** Returns all detected schema drift entries (empty when healthy). */
    public static List<String> detect(DataSource dataSource) throws SQLException {
        List<String> drift = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {

            for (String table : REQUIRED_COLUMNS.keySet()) {
                try (ResultSet result = statement.executeQuery(
                    "SELECT to_regclass('public." + table + "')"
                )) {
                    if (!result.next() || result.getString(1) == null) {
                        drift.add("missing table " + table);
                    }
                }
            }
            try (ResultSet result = statement.executeQuery(
                "SELECT to_regclass('public.flyway_schema_history')"
            )) {
                if (!result.next() || result.getString(1) == null) {
                    drift.add("missing flyway_schema_history");
                    return drift;
                }
            }

            try (ResultSet result = statement.executeQuery("""
                SELECT version, script, success
                FROM flyway_schema_history
                WHERE success = FALSE
                """)) {
                while (result.next()) {
                    drift.add("failed migration " + result.getString(1)
                        + " (" + result.getString(2) + ") — run repair after fixing");
                }
            }

            try (ResultSet result = statement.executeQuery("""
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                """)) {
                Map<String, List<String>> actual = new LinkedHashMap<>();
                while (result.next()) {
                    actual.computeIfAbsent(result.getString(1), key -> new ArrayList<>())
                        .add(result.getString(2));
                }
                for (var entry : REQUIRED_COLUMNS.entrySet()) {
                    List<String> columns = actual.getOrDefault(entry.getKey(), List.of());
                    for (String required : entry.getValue()) {
                        if (!columns.contains(required)) {
                            drift.add("missing column " + entry.getKey() + "." + required);
                        }
                    }
                }
            }
        }
        return drift;
    }
}
