package com.lyapunov.schema;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    void applyingSchemaTwiceIsIdempotentAndCreatesAllTables() throws Exception {
        SchemaBootstrap.apply(dataSource);
        SchemaBootstrap.apply(dataSource);

        List<String> expectedTables = List.of(
            "outbox_events",
            "event_history",
            "worker_heartbeats",
            "consumer_inbox",
            "consumer_dead_letters",
            "consumer_processed_events"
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
                        "SchemaBootstrap must create " + table
                    );
                }
            }

            try (ResultSet result = statement.executeQuery("""
                SELECT COUNT(*)
                FROM information_schema.columns
                WHERE table_name = 'consumer_dead_letters'
                  AND column_name IN (
                      'attempts', 'last_attempt_at', 'record_headers',
                      'status', 'resolution_operator', 'resolution_reason',
                      'resolved_at'
                  )
                """)) {
                assertTrue(result.next());
                assertEquals(
                    7,
                    result.getInt(1),
                    "consumer_dead_letters must track durable attempts "
                        + "and operator resolution"
                );
            }
        }
    }

    @Test
    void packagedSchemaIsTheSingleDockerInitFile() throws Exception {
        String packaged = SchemaBootstrap.loadSchema();
        String docker = Files.readString(
            Path.of("docker", "init.sql"),
            StandardCharsets.UTF_8
        );
        if (!docker.isEmpty() && docker.charAt(0) == '\uFEFF') {
            docker = docker.substring(1);
        }
        assertNotNull(packaged);
        assertTrue(packaged.contains("consumer_processed_events"));
        assertEquals(
            docker.replace("\r\n", "\n").trim(),
            packaged.replace("\r\n", "\n").trim(),
            "Classpath /db/init.sql must be the docker/init.sql file"
        );
    }
}
