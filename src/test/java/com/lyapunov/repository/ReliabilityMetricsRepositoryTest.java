package com.lyapunov.repository;

import com.lyapunov.metrics.ReliabilityMetricsSnapshot;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReliabilityMetricsRepositoryTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("lyapunov")
            .withUsername("lyapunov")
            .withPassword("password");

    private static HikariDataSource dataSource;

    @BeforeAll
    static void startInfrastructure() {
        POSTGRES.start();
        dataSource = dataSource();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (dataSource != null) {
            dataSource.close();
        }
        POSTGRES.stop();
    }

    @Test
    void readsRetryDeadLetterLatencyAndRecoverySignals() throws Exception {
        SchemaBootstrap.apply(dataSource);
        seed(dataSource);

        ReliabilityMetricsSnapshot snapshot =
            new ReliabilityMetricsRepository(dataSource).snapshot();

        assertEquals(2, snapshot.pending());
        assertEquals(1, snapshot.published());
        assertEquals(1, snapshot.deadOutbox());
        assertEquals(9, snapshot.retriesTotal());
        assertEquals(7, snapshot.maxRetryCount());
        assertEquals(1, snapshot.consumerDeadLetters());
        assertEquals(1, snapshot.consumerInboxUnprocessed());
        assertEquals(2, snapshot.deadLettersTotal());
        assertTrue(snapshot.oldestPendingAgeSeconds() >= 0);
        assertTrue(snapshot.oldestClaimedAgeSeconds() >= 0);
        assertNotNull(snapshot.snapshotAt());
    }

    private static HikariDataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());
        config.setMaximumPoolSize(3);
        return new HikariDataSource(config);
    }

    private static void seed(HikariDataSource source) throws SQLException {
        try (Connection connection = source.getConnection();
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("""
                    INSERT INTO outbox_events
                        (aggregate_type, aggregate_id, sequence_number,
                         event_type, payload, status, retry_count)
                    VALUES
                        ('ORDER', 'o1', 1, 'CREATED', '{}'::jsonb, 'PENDING', 2),
                        ('ORDER', 'o1', 2, 'CREATED', '{}'::jsonb, 'PENDING', 0),
                        ('ORDER', 'o1', 3, 'CREATED', '{}'::jsonb, 'PUBLISHED', 0),
                        ('ORDER', 'o1', 4, 'CREATED', '{}'::jsonb, 'DEAD', 7)
                    """);
            statement.executeUpdate("""
                    INSERT INTO consumer_inbox
                        (consumer_name, event_id, event_type)
                    VALUES ('c1', gen_random_uuid(), 'CREATED')
                    """);
            statement.executeUpdate("""
                    INSERT INTO consumer_dead_letters
                        (consumer_name, topic, partition_id, message_offset, error_type)
                    VALUES
                        ('c1', 'lyapunov.events', 0, 1, 'Poison'),
                        ('c1', 'lyapunov.events', 0, 2, 'Resolved')
                    """);
            statement.executeUpdate("""
                    UPDATE consumer_dead_letters
                    SET status = 'SKIPPED'
                    WHERE message_offset = 2
                    """);
        }
    }
}
