package com.lyapunov.schema;

import com.lyapunov.config.Env;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import javax.sql.DataSource;
import java.util.List;

/**
 * Operator CLI for versioned schema management:
 * migrate, validate, info, baseline, repair and reviewed rollback.
 */
@Command(
    name = "lyapunov-migrations",
    description = "Manage LYAPUNOV Flyway schema migrations.",
    mixinStandardHelpOptions = true,
    subcommands = {
        SchemaMigrationCli.Migrate.class,
        SchemaMigrationCli.Validate.class,
        SchemaMigrationCli.Info.class,
        SchemaMigrationCli.Baseline.class,
        SchemaMigrationCli.Repair.class,
        SchemaMigrationCli.RollbackTo.class
    }
)
public final class SchemaMigrationCli implements Runnable {

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    public static void main(String[] args) {
        int exit = new CommandLine(new SchemaMigrationCli()).execute(args);
        System.exit(exit);
    }

    private static HikariDataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Env.jdbcUrl());
        config.setUsername(Env.required("LYAPUNOV_DB_USER"));
        config.setPassword(Env.required("LYAPUNOV_DB_PASSWORD"));
        // Flyway callbacks can open an auxiliary connection while the
        // advisory lock holds one; keep spare capacity to avoid pool starvation.
        config.setMaximumPoolSize(4);
        config.setPoolName("lyapunov-migrations");
        return new HikariDataSource(config);
    }

    @Command(name = "migrate", description = "Apply all pending Flyway migrations.")
    static final class Migrate implements java.util.concurrent.Callable<Integer> {
        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                var result = SchemaMigrationRunner.migrate((DataSource) ds);
                System.out.println("Migrations applied: " + result.migrationsExecuted
                    + ", schema version: " + result.targetSchemaVersion);
            }
            return 0;
        }
    }

    @Command(name = "validate", description = "Validate history checksums and schema objects.")
    static final class Validate implements java.util.concurrent.Callable<Integer> {
        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                SchemaMigrationRunner.validate(ds);
                System.out.println("Flyway history and LYAPUNOV schema are valid.");
            }
            return 0;
        }
    }

    @Command(name = "info", description = "Print applied and pending migration versions.")
    static final class Info implements java.util.concurrent.Callable<Integer> {
        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                List<String> lines = SchemaMigrationRunner.info(ds);
                lines.forEach(System.out::println);
                if (lines.isEmpty()) {
                    System.out.println("No Flyway migrations recorded yet.");
                }
            }
            return 0;
        }
    }

    @Command(name = "baseline", description = "Baseline a pre-Flyway database at version 0.")
    static final class Baseline implements java.util.concurrent.Callable<Integer> {
        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                SchemaMigrationRunner.baseline(ds);
                System.out.println("Baseline version 0 recorded; run migrate next.");
            }
            return 0;
        }
    }

    @Command(name = "repair", description = "Repair Flyway history checksums / failed entries.")
    static final class Repair implements java.util.concurrent.Callable<Integer> {
        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                SchemaMigrationRunner.repair(ds);
                System.out.println("Flyway schema history repaired.");
            }
            return 0;
        }
    }

    @Command(name = "rollback-to", description = "Apply reviewed down scripts to a target version.")
    static final class RollbackTo implements java.util.concurrent.Callable<Integer> {
        @Parameters(index = "0", description = "Target Flyway version, for example 009")
        private String target;

        @Option(names = "--confirm-data-loss",
            description = "Acknowledge that rollback drops schema objects and data.")
        private boolean confirmDataLoss;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource ds = dataSource()) {
                List<String> applied = SchemaMigrationRunner.rollbackTo(
                    ds, target, confirmDataLoss
                );
                System.out.println("Applied rollback scripts: " + String.join(", ", applied));
            }
            return 0;
        }
    }
}
