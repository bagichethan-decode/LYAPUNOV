package com.lyapunov.schema;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationInfo;
import org.flywaydb.core.api.output.MigrateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Versioned, audited PostgreSQL schema migration runner backed by Flyway.
 *
 * <p>All operations are serialized across concurrently starting processes with
 * a PostgreSQL session advisory lock. {@code flyway_schema_history} is the
 * authoritative migration audit trail; {@code lyapunov_schema_audit} records
 * operator actions (baseline, migrate, repair, rollback).
 */
public final class SchemaMigrationRunner {

    private static final Logger log = LoggerFactory.getLogger(SchemaMigrationRunner.class);
    private static final String LOCATION = "classpath:db/migration";
    private static final String ADVISORY_LOCK =
        "SELECT pg_advisory_lock(hashtext('lyapunov-schema-migration'))";
    private static final String ADVISORY_UNLOCK =
        "SELECT pg_advisory_unlock(hashtext('lyapunov-schema-migration'))";

    private SchemaMigrationRunner() {
    }

    /** Applies pending versioned migrations and verifies there is no schema drift. */
    public static MigrateResult migrate(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            Flyway flyway = flyway(dataSource);
            MigrateResult result = flyway.migrate();
            SchemaDriftChecker.verify(dataSource);
            audit(dataSource, "migrate", null, latestVersion(flyway),
                "applied=" + result.migrationsExecuted);
            log.info("Flyway migration complete: applied={}, version={}",
                result.migrationsExecuted, result.targetSchemaVersion);
            return result;
        }
    }

    /** Records version 0 as a baseline for pre-Flyway databases created by 0.1.x. */
    public static void baseline(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            Flyway flyway = flyway(dataSource);
            if (flyway.info().current() != null) {
                throw new IllegalStateException(
                    "Cannot baseline a database that already has Flyway history"
                );
            }
            flyway.baseline();
            audit(dataSource, "baseline", null, "0",
                "Existing pre-Flyway schema marked as baseline version 0");
            log.info("Flyway baseline recorded at version 0");
        }
    }

    /** Validates applied checksums, pending migrations and expected schema objects. */
    public static void validate(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            flyway(dataSource).validate();
            SchemaDriftChecker.verify(dataSource);
        }
    }

    /** Returns the Flyway migration status for this database. */
    public static List<String> info(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            MigrationInfo[] infos = flyway(dataSource).info().all();
            List<String> lines = new ArrayList<>();
            for (MigrationInfo info : infos) {
                lines.add(String.format("%-6s %-10s %-55s %s",
                    info.getVersion() == null ? "BASE" : info.getVersion().getVersion(),
                    info.getState(), info.getDescription(), info.getScript()));
            }
            return lines;
        }
    }

    /** Repairs checksums and removes failed migration entries (DBA action). */
    public static void repair(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            flyway(dataSource).repair();
            audit(dataSource, "repair", null, null,
                "Flyway schema history repaired");
            log.warn("Flyway schema history repaired");
        }
    }

    /**
     * Rolls back to a target version using reviewed down scripts in
     * {@code classpath:db/rollback/}. Data loss is possible; callers must
     * explicitly acknowledge it with {@code allowDataLoss=true}.
     */
    public static List<String> rollbackTo(
        DataSource dataSource, String target, boolean allowDataLoss
    ) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        if (target == null || target.isBlank()) {
            throw new IllegalArgumentException("target version must not be blank");
        }
        if (!allowDataLoss) {
            throw new IllegalStateException(
                "Rollback drops schema objects and data. Pass "
                    + "--confirm-data-loss only after taking a verified backup."
            );
        }
        try (AdvisoryLock lock = new AdvisoryLock(dataSource)) {
            Flyway flyway = flyway(dataSource);
            List<MigrationInfo> toUndo = new ArrayList<>();
            for (MigrationInfo info : flyway.info().applied()) {
                String version = info.getVersion() == null
                    ? null : info.getVersion().getVersion();
                if (version != null && compareVersions(version, target) > 0) {
                    toUndo.add(info);
                }
            }
            toUndo.sort((a, b) -> compareVersions(
                b.getVersion().getVersion(), a.getVersion().getVersion()
            ));
            if (toUndo.isEmpty()) {
                throw new IllegalStateException(
                    "No applied migrations newer than " + target
                );
            }

            List<String> applied = new ArrayList<>();
            for (MigrationInfo info : toUndo) {
                String version = info.getVersion().getVersion();
                String sql = findRollbackScript(version);
                if (sql == null) {
                    throw new IllegalStateException(
                        "No reviewed rollback script found for version " + version
                    );
                }
                try (Connection connection = dataSource.getConnection();
                     Statement statement = connection.createStatement()) {
                    boolean originalAutoCommit = connection.getAutoCommit();
                    connection.setAutoCommit(false);
                    try {
                        statement.execute(sql);
                        connection.commit();
                    } catch (SQLException | RuntimeException failure) {
                        try {
                            connection.rollback();
                        } catch (SQLException rollbackFailure) {
                            failure.addSuppressed(rollbackFailure);
                        }
                        throw failure;
                    } finally {
                        connection.setAutoCommit(originalAutoCommit);
                    }
                }
                applied.add("U" + version);
                log.warn("Applied rollback script U{}__", version);
            }

            // Remove rolled-back history rows and compact installed_rank.
            String fromVersion = toUndo.get(toUndo.size() - 1).getVersion().getVersion();
            try (Connection connection = dataSource.getConnection()) {
                boolean originalAutoCommit = connection.getAutoCommit();
                connection.setAutoCommit(false);
                try (PreparedStatement delete = connection.prepareStatement(
                    "DELETE FROM flyway_schema_history WHERE version > ?"
                )) {
                    delete.setString(1, target);
                    delete.executeUpdate();
                }
                try (Statement statement = connection.createStatement()) {
                    statement.execute("""
                        WITH ranked AS (
                            SELECT installed_rank,
                                   ROW_NUMBER() OVER (ORDER BY installed_rank) AS new_rank
                            FROM flyway_schema_history
                        )
                        UPDATE flyway_schema_history h
                        SET installed_rank = r.new_rank
                        FROM ranked r
                        WHERE h.installed_rank = r.installed_rank
                        """);
                }
                connection.commit();
            } catch (SQLException | RuntimeException failure) {
                log.error("Rollback DDL succeeded but flyway_schema_history update failed; "
                    + "run repair and validate before restarting", failure);
                throw failure;
            }
            audit(dataSource, "rollback", fromVersion, target,
                String.join(", ", applied));
            return applied;
        }
    }

    private static Flyway flyway(DataSource dataSource) {
        return Flyway.configure()
            .dataSource(dataSource)
            .locations(LOCATION)
            .baselineVersion("0")
            .baselineDescription("Pre-Flyway bootstrap schema")
            .baselineOnMigrate(false)
            .validateOnMigrate(true)
            .cleanDisabled(true)
            .installedBy(installedBy())
            .load();
    }

    private static String installedBy() {
        String operator = System.getenv("LYAPUNOV_DEPLOY_OPERATOR");
        if (operator == null || operator.isBlank()) {
            operator = System.getenv("USERNAME");
        }
        if (operator == null || operator.isBlank()) {
            operator = System.getenv("USER");
        }
        if (operator == null || operator.isBlank()) {
            operator = "lyapunov";
        }
        return operator.length() > 255 ? operator.substring(0, 255) : operator;
    }

    private static String latestVersion(Flyway flyway) {
        MigrationInfo current = flyway.info().current();
        return current == null || current.getVersion() == null
            ? null : current.getVersion().getVersion();
    }

    private static int compareVersions(String left, String right) {
        String[] a = left.split("\\.");
        String[] b = right.split("\\.");
        int length = Math.max(a.length, b.length);
        for (int i = 0; i < length; i++) {
            int x = i < a.length ? Integer.parseInt(a[i]) : 0;
            int y = i < b.length ? Integer.parseInt(b[i]) : 0;
            if (x != y) return Integer.compare(x, y);
        }
        return 0;
    }

    private static String findRollbackScript(String version) throws SQLException {
        String prefix = "U" + version + "__";
        try (java.io.InputStream index = SchemaMigrationRunner.class
            .getClassLoader().getResourceAsStream("db/rollback/index.txt")) {
            if (index == null) {
                throw new SQLException("Rollback script index not found on classpath");
            }
            for (String name : new String(index.readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8).split("\\R")) {
                String trimmed = name.trim();
                if (trimmed.startsWith(prefix) && trimmed.endsWith(".sql")) {
                    try (java.io.InputStream sql = SchemaMigrationRunner.class
                        .getClassLoader().getResourceAsStream("db/rollback/" + trimmed)) {
                        if (sql == null) {
                            throw new SQLException("Rollback script missing: " + trimmed);
                        }
                        return new String(sql.readAllBytes(),
                            java.nio.charset.StandardCharsets.UTF_8);
                    }
                }
            }
        } catch (java.io.IOException failure) {
            throw new SQLException("Could not load rollback script for " + version, failure);
        }
        throw new SQLException("No reviewed rollback script found for version " + version);
    }

    private static void audit(
        DataSource dataSource,
        String action,
        String fromVersion,
        String toVersion,
        String details
    ) throws SQLException {
        // lyapunov_schema_audit is created in V001; a pre-Flyway database
        // being baselined does not have it yet.
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 INSERT INTO lyapunov_schema_audit
                     (action, from_version, to_version, applied_by, details)
                 VALUES (?, ?, ?, ?, ?)
                 """)) {
            statement.setString(1, action);
            statement.setString(2, fromVersion);
            statement.setString(3, toVersion);
            statement.setString(4, installedBy());
            statement.setString(5, details);
            statement.executeUpdate();
        } catch (SQLException missingAuditTable) {
            log.debug("Schema audit table not available yet: {}",
                missingAuditTable.getMessage());
        }
    }

    private static final class AdvisoryLock implements AutoCloseable {
        private final Connection connection;

        private AdvisoryLock(DataSource dataSource) throws SQLException {
            this.connection = dataSource.getConnection();
            try (Statement statement = connection.createStatement()) {
                statement.execute(ADVISORY_LOCK);
            } catch (SQLException failure) {
                connection.close();
                throw failure;
            }
        }

        @Override
        public void close() throws SQLException {
            try (Statement statement = connection.createStatement()) {
                statement.execute(ADVISORY_UNLOCK);
            } finally {
                connection.close();
            }
        }
    }
}
