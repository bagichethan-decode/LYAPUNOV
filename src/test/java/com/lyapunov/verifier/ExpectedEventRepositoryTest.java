package com.lyapunov.verifier;

import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpectedEventRepositoryTest {

    private static PostgreSQLContainer<?> postgres;
    private static HikariDataSource dataSource;
    private ExpectedEventRepository repository;

    @BeforeAll
    static void startDatabase() throws Exception {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);
        SchemaBootstrap.apply(dataSource);
    }

    @AfterAll
    static void stopDatabase() {
        if (dataSource != null) {
            dataSource.close();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE api_idempotency_keys, event_history, outbox_events");
        }
        repository = new ExpectedEventRepository(dataSource);
    }

    @Test
    void findAllKeepsWholeTableScopeRegardlessOfCorrelationOrStatus() throws Exception {
        insert("A", 1, "PUBLISHED", "corr-A");
        insert("A", 2, "PENDING", "corr-A");
        insert("A", 3, "DEAD", "corr-A");
        insert("B", 1, "PUBLISHED", "corr-B");
        insert("C", 1, "PUBLISHED", null);

        assertEquals(5, repository.findAll().size());
    }

    @Test
    void findByCorrelationIdReturnsOnlyMatchingRowsIncludingPendingAndDead() throws Exception {
        UUID published = insert("A", 1, "PUBLISHED", "corr-A");
        UUID pending = insert("A", 2, "PENDING", "corr-A");
        UUID dead = insert("A", 3, "DEAD", "corr-A");
        insert("B", 1, "PUBLISHED", "corr-B");
        insert("C", 1, "PUBLISHED", null);

        List<EventVerifier.ExpectedEvent> expected =
            repository.findByCorrelationId("corr-A");

        assertEquals(
            Set.of(published.toString(), pending.toString(), dead.toString()),
            expected.stream()
                .map(EventVerifier.ExpectedEvent::eventId)
                .collect(Collectors.toSet())
        );
    }

    @Test
    void findByCorrelationIdFailsWhenNoRowsMatch() {
        IllegalStateException failure = assertThrows(
            IllegalStateException.class,
            () -> repository.findByCorrelationId("missing-corr")
        );
        assertTrue(failure.getMessage().contains("missing-corr"));
    }

    private UUID insert(
        String aggregateId,
        long sequence,
        String status,
        String correlationId
    ) throws SQLException {
        String sql = """
            INSERT INTO outbox_events
                (aggregate_type, aggregate_id, sequence_number, event_type,
                 payload, status, correlation_id)
            VALUES ('Order', ?, ?, 'ORDER_UPDATED', '{}'::jsonb, ?, ?)
            RETURNING id
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, aggregateId);
            stmt.setLong(2, sequence);
            stmt.setString(3, status);
            stmt.setString(4, correlationId);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                return (UUID) rs.getObject(1);
            }
        }
    }
}
