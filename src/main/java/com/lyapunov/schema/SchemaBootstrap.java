package com.lyapunov.schema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;

/**
 * Applies the idempotent LYAPUNOV schema at service startup.
 *
 * <p>The SQL comes from the same {@code docker/init.sql} file that PostgreSQL
 * runs on first container creation (Maven packages it at the classpath
 * location {@code /db/init.sql}). This keeps fresh Docker volumes, existing
 * Docker volumes and Testcontainers databases on one schema definition.
 */
public final class SchemaBootstrap {

    private static final Logger log = LoggerFactory.getLogger(SchemaBootstrap.class);
    private static final String SCHEMA_RESOURCE = "/db/init.sql";
    private static final String ADVISORY_LOCK_SQL =
        "SELECT pg_advisory_xact_lock(hashtext('lyapunov-schema-bootstrap'))";

    private SchemaBootstrap() {
    }

    /**
     * Executes the schema DDL inside a transaction guarded by a PostgreSQL
     * advisory lock, so concurrently starting services do not race on
     * {@code CREATE TABLE IF NOT EXISTS}.
     */
    public static void apply(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        String sql = loadSchema();

        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (Statement statement = connection.createStatement()) {
                    statement.execute(ADVISORY_LOCK_SQL);
                    statement.execute(sql);
                }
                connection.commit();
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
        log.info("LYAPUNOV schema verified/applied from {}", SCHEMA_RESOURCE);
    }

    static String loadSchema() {
        try (InputStream input = SchemaBootstrap.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (input == null) {
                throw new IllegalStateException(
                    "Schema resource not found on classpath: " + SCHEMA_RESOURCE
                );
            }
            String sql = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            if (!sql.isEmpty() && sql.charAt(0) == '\uFEFF') {
                sql = sql.substring(1);
            }
            return sql;
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Could not read schema resource " + SCHEMA_RESOURCE, failure);
        }
    }

}
