package com.lyapunov.schema;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SchemaBootstrapTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");

    private static PGSimpleDataSource dataSource;

    @BeforeAll
    static void startDatabase() {
        POSTGRES.start();
        dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
    }

    @AfterAll
    static void stopDatabase() {
        POSTGRES.stop();
    }

    @Test
    void applyingSchemaTwiceUsesFlywayAndCreatesAllTables() throws Exception {
        SchemaBootstrap.apply(dataSource);
        SchemaBootstrap.apply(dataSource);
        SchemaMigrationRunner.validate(dataSource);

        List<String> expectedTables = List.of(
            "outbox_events",
            "event_history",
            "worker_heartbeats",
            "consumer_inbox",
            "consumer_dead_letters",
            "consumer_processed_events",
            "chaos_commands",
            "api_idempotency_keys",
            "lyapunov_schema_audit",
            "flyway_schema_history"
        );

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            for (String table : expectedTables) {
                try (ResultSet result = statement.executeQuery(
                    "SELECT to_regclass('public." + table + "')"
                )) {
                    assertTrue(result.next());
                    assertEquals(
                        table,
                        result.getString(1),
                        "Flyway migrations must create " + table
                    );
                }
            }

            try (ResultSet result = statement.executeQuery("""
                SELECT COUNT(*) FROM flyway_schema_history WHERE success = TRUE
                """)) {
                assertTrue(result.next());
                assertEquals(10, result.getInt(1), "All V001-V010 must be recorded");
            }

            try (ResultSet result = statement.executeQuery("""
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_name = 'consumer_dead_letters'
                  AND column_name IN (
                      'attempts', 'last_attempt_at', 'record_headers',
                      'status', 'resolution_operator', 'resolution_reason',
                      'resolved_at'
                  )
                """)) {
                assertTrue(result.next());
                assertEquals(7, result.getInt(1));
            }
        }
    }

    @Test
    void driftIsDetectedWhenManagedColumnIsDropped() throws Exception {
        SchemaBootstrap.apply(dataSource);
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("ALTER TABLE consumer_processed_events DROP COLUMN payload");
        }
        try {
            List<String> drift = SchemaDriftChecker.detect(dataSource);
            assertTrue(drift.contains("missing column consumer_processed_events.payload"));
            assertThrows(IllegalStateException.class,
                () -> SchemaMigrationRunner.validate(dataSource));
        } finally {
            try (Connection connection = dataSource.getConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("""
                    ALTER TABLE consumer_processed_events
                        ADD COLUMN IF NOT EXISTS payload TEXT
                    """);
            }
            SchemaMigrationRunner.validate(dataSource);
        }
    }
}
