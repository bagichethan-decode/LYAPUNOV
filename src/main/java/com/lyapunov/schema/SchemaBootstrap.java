package com.lyapunov.schema;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Startup compatibility facade: delegates to Flyway versioned migrations so
 * every LYAPUNOV process converges on the same audited schema before serving.
 *
 * <p>For explicit deployment operations (baseline, validate, info, repair,
 * rollback) use {@link SchemaMigrationRunner} or {@link SchemaMigrationCli}.
 */
public final class SchemaBootstrap {

    private SchemaBootstrap() {
    }

    /** Applies pending Flyway migrations and verifies schema integrity. */
    public static void apply(DataSource dataSource) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        SchemaMigrationRunner.migrate(dataSource);
    }
}
