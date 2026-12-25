package com.lyapunov.schema;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SchemaMigrationRunnerTest {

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

    @BeforeEach
    void cleanSchema() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
        }
    }

    @Test
    void rollbackRequiresExplicitDataLossAcknowledgement() {
        assertThrows(IllegalStateException.class,
            () -> SchemaMigrationRunner.rollbackTo(dataSource, "009", false));
    }

    @Test
    void rollbackAppliesReviewedDownScriptsAndUpdatesHistory() throws Exception {
        SchemaMigrationRunner.migrate(dataSource);
        assertEquals(13, appliedVersions().size());

        List<String> applied = SchemaMigrationRunner.rollbackTo(dataSource, "008", true);
        assertEquals(List.of("U013", "U012", "U011", "U010", "U009"), applied);
        assertEquals(8, appliedVersions().size());
        assertTrue(tableExists("api_idempotency_keys") == null);
        assertTrue(tableExists("chaos_commands") == null);
        assertNotNull(tableExists("consumer_processed_events"));

        // Re-applying migrations upgrades cleanly and records an audited deployment.
        SchemaMigrationRunner.migrate(dataSource);
        SchemaMigrationRunner.validate(dataSource);
        assertEquals(13, appliedVersions().size());
        assertNotNull(tableExists("api_idempotency_keys"));
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                 "SELECT action, to_version FROM lyapunov_schema_audit "
                     + "ORDER BY id DESC LIMIT 2"
             )) {
            assertTrue(result.next());
            assertEquals("migrate", result.getString(1));
            assertEquals("013", result.getString(2));
        }
    }

    @Test
    void preFlywayDatabaseCanBeBaselinedUpgradedAndValidated() throws Exception {
        // A 0.1.x volume already has the bootstrap tables but no Flyway history.
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("""
                CREATE TABLE IF NOT EXISTS outbox_events (
                    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                    aggregate_type VARCHAR(255) NOT NULL,
                    aggregate_id VARCHAR(255) NOT NULL,
                    sequence_number BIGINT NOT NULL,
                    event_type VARCHAR(255) NOT NULL,
                    payload JSONB NOT NULL,
                    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
                    retry_count INT NOT NULL DEFAULT 0,
                    claimed_by VARCHAR(255),
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    CONSTRAINT uq_aggregate_sequence UNIQUE (aggregate_type, aggregate_id, sequence_number)
                )
                """);
            statement.execute("INSERT INTO outbox_events "
                + "(aggregate_type, aggregate_id, sequence_number, event_type, payload) "
                + "VALUES ('ORDER', 'legacy-1', 1, 'CREATED', '{}'::jsonb)");
        }

        assertThrows(Exception.class, () -> SchemaMigrationRunner.migrate(dataSource));
        SchemaMigrationRunner.baseline(dataSource);
        SchemaMigrationRunner.migrate(dataSource);
        SchemaMigrationRunner.validate(dataSource);

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT COUNT(*) FROM outbox_events")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1), "Baseline upgrade must preserve existing data");
        }
        assertEquals(13, appliedVersions().size());
    }

    private List<String> appliedVersions() throws Exception {
        List<String> versions = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                 "SELECT version FROM flyway_schema_history "
                     + "WHERE success = TRUE AND version IS NOT NULL "
                     + "AND version <> '0' ORDER BY installed_rank"
             )) {
            while (result.next()) {
                versions.add(result.getString(1));
            }
        }
        return versions;
    }

    private String tableExists(String table) throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                 "SELECT to_regclass('public." + table + "')"
             )) {
            return result.next() ? result.getString(1) : null;
        }
    }
}
