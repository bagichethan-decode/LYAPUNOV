package com.lyapunov.chaos;

import com.lyapunov.config.Env;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Callable;

/**
 * Operator CLI for the cross-process chaos control channel.
 *
 * <p>Example:
 * <pre>
 * chaos arm BROKER_OUTAGE 5000 --by chaos-harness
 * chaos status
 * chaos clear
 * </pre>
 */
@Command(
    name = "chaos",
    description = "Inject bounded faults into running LYAPUNOV processes",
    mixinStandardHelpOptions = true,
    subcommands = {
        ChaosCli.Arm.class,
        ChaosCli.Status.class,
        ChaosCli.Clear.class
    }
)
public final class ChaosCli implements Runnable {

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    /**
     * @param args CLI arguments
     */
    public static void main(String[] args) {
        int exitCode = new CommandLine(new ChaosCli()).execute(args);
        System.exit(exitCode);
    }

    /**
     * Arms a fault for a bounded period.
     */
    @Command(name = "arm", description = "Arm a fault in the shared control channel")
    public static final class Arm implements Callable<Integer> {

        @Parameters(index = "0", description = "Fault name, e.g. BROKER_OUTAGE")
        private String faultName;

        @Parameters(index = "1", description = "Duration in milliseconds")
        private long durationMillis;

        @Option(names = "--by", description = "Operator identity")
        private String requestedBy = "operator";

        @Override
        public Integer call() throws Exception {
            if (durationMillis <= 0) {
                System.err.println("chaos arm: duration must be positive");
                return 2;
            }

            ChaosFault fault = ChaosFault.parse(faultName);
            if (fault == ChaosFault.NONE) {
                System.err.println("chaos arm: a real fault is required");
                return 2;
            }

            try (HikariDataSource dataSource = dataSource()) {
                ChaosCommandRepository repository =
                    new ChaosCommandRepository(dataSource);
                ChaosCommand command = repository.arm(
                    fault,
                    Duration.ofMillis(durationMillis),
                    requestedBy
                );
                System.out.printf(
                    "ARMED id=%d fault=%s durationMs=%d expiresAt=%s requestedBy=%s%n",
                    command.id(),
                    command.fault().label(),
                    command.durationMillis(),
                    command.expiresAt(),
                    command.requestedBy()
                );
                return 0;
            } catch (SQLException failure) {
                System.err.println("chaos arm: " + failure.getMessage());
                return 1;
            }
        }
    }

    /**
     * Prints recent commands and active local state.
     */
    @Command(name = "status", description = "Show recent chaos commands")
    public static final class Status implements Callable<Integer> {

        @Option(names = "--limit", description = "Number of commands")
        private int limit = 10;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource()) {
                ChaosCommandRepository repository =
                    new ChaosCommandRepository(dataSource);
                for (ChaosCommand command : repository.recent(limit)) {
                    System.out.printf(
                        "%d %s %dms by=%s created=%s expires=%s%n",
                        command.id(),
                        command.fault().label(),
                        command.durationMillis(),
                        command.requestedBy(),
                        command.createdAt(),
                        command.expiresAt()
                    );
                }
                return 0;
            } catch (SQLException failure) {
                System.err.println("chaos status: " + failure.getMessage());
                return 1;
            }
        }
    }

    /**
     * Clears outstanding chaos commands.
     */
    @Command(name = "clear", description = "Clear all active chaos commands")
    public static final class Clear implements Callable<Integer> {

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = dataSource()) {
                int cleared = new ChaosCommandRepository(dataSource).clear();
                System.out.println("CLEARED " + cleared);
                return 0;
            } catch (SQLException failure) {
                System.err.println("chaos clear: " + failure.getMessage());
                return 1;
            }
        }
    }

    private static HikariDataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Env.jdbcUrl());
        config.setUsername(Env.required("LYAPUNOV_DB_USER"));
        config.setPassword(Env.required("LYAPUNOV_DB_PASSWORD"));
        config.setMaximumPoolSize(2);
        config.setPoolName("lyapunov-chaos-control");
        return new HikariDataSource(config);
    }
}
