package com.lyapunov.cli;

import com.lyapunov.config.Env;
import com.lyapunov.metrics.OperationalMetricsCollector;
import com.lyapunov.metrics.OperationalMetricsSnapshot;
import com.lyapunov.metrics.ReliabilityMetricsFormatter;
import com.lyapunov.metrics.ReliabilityMetricsSnapshot;
import com.lyapunov.repository.ReliabilityMetricsRepository;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Exports reliability metrics as a Prometheus textfile.
 *
 * <p>Usage: {@code ReliabilityMetricsCli [output.prom]}. With no argument the
 * exposition is printed to stdout.
 */
public final class ReliabilityMetricsCli {

    private ReliabilityMetricsCli() {
    }

    /**
     * @param args optional output path
     * @throws Exception when the database or file cannot be read/written
     */
    public static void main(String[] args) throws Exception {
        if (args.length > 1) {
            throw new IllegalArgumentException(
                "Usage: ReliabilityMetricsCli [output.prom]"
            );
        }

        Path output = args.length == 1
            ? Path.of(args[0]).toAbsolutePath()
            : null;

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(Env.jdbcUrl());
        config.setUsername(Env.required("LYAPUNOV_DB_USER"));
        config.setPassword(Env.required("LYAPUNOV_DB_PASSWORD"));
        config.setMaximumPoolSize(2);
        config.setPoolName("lyapunov-reliability-metrics");

        String exposition;
        try (HikariDataSource dataSource = new HikariDataSource(config)) {
            ReliabilityMetricsSnapshot snapshot =
                new ReliabilityMetricsRepository(dataSource).snapshot();
            OperationalMetricsSnapshot operational = new OperationalMetricsCollector(
                dataSource,
                Env.get("KAFKA_BOOTSTRAP_SERVERS", ""),
                Env.get("LYAPUNOV_CONSUMER_GROUP_ID", "lyapunov-consumer"),
                Env.get("LYAPUNOV_KAFKA_TOPIC", "lyapunov.events")
            ).collect();
            exposition = new ReliabilityMetricsFormatter().format(snapshot, operational, null);
        }

        if (output == null) {
            System.out.print(exposition);
            return;
        }

        writeAtomically(output, exposition);
        System.out.println(
            "Reliability metrics written to " + output
        );
    }

    private static void writeAtomically(Path output, String content)
        throws IOException {
        Path parent = output.getParent();
        if (parent == null) {
            throw new IOException("Output path must have a parent directory");
        }
        Files.createDirectories(parent);

        Path temporary = Files.createTempFile(
            parent,
            "lyapunov-reliability-",
            ".tmp"
        );
        try {
            Files.writeString(temporary, content, StandardCharsets.UTF_8);
            try {
                Files.move(
                    temporary,
                    output,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
                );
            } catch (AtomicMoveNotSupportedException unsupported) {
                Files.move(
                    temporary,
                    output,
                    StandardCopyOption.REPLACE_EXISTING
                );
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
