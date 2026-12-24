package com.lyapunov.sample;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.model.OutboxEvent;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SampleOrderStoreTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static PostgreSQLContainer<?> postgres;
    private static HikariDataSource dataSource;
    private static SampleOrderStore store;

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
        store = new SampleOrderStore(dataSource);
        store.initializeSchema();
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
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE api_idempotency_keys, sample_orders, outbox_events, event_history");
        }
    }

    @Test
    void createOrderPersistsBusinessRowAndOutboxEventAtomically() throws Exception {
        SampleOrderStore.Result result = store.createOrder("order-100", 1250);

        assertEquals("order-100", result.orderId());
        assertEquals(1250L, result.amountCents());
        assertEquals(1L, result.sequenceNumber());
        assertEquals(OutboxEvent.EventStatus.PENDING, result.outboxStatus());
        assertTrue(store.orderExists("order-100"));
        assertTrue(store.outboxExists("order-100"));

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                 SELECT aggregate_type, aggregate_id, event_type, status, payload
                 FROM outbox_events
                 WHERE id = ?
                 """)) {

            statement.setObject(1, result.eventId());
            try (ResultSet rs = statement.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(SampleOrderStore.AGGREGATE_TYPE, rs.getString("aggregate_type"));
                assertEquals("order-100", rs.getString("aggregate_id"));
                assertEquals(SampleOrderStore.EVENT_TYPE, rs.getString("event_type"));
                assertEquals("PENDING", rs.getString("status"));

                JsonNode payload = JSON.readTree(rs.getString("payload"));
                assertEquals("order-100", payload.path("orderId").asText());
                assertEquals(1250L, payload.path("amountCents").asLong());
            }
        }

        assertEquals(1, countHistoryRows(result.eventId()));
    }

    @Test
    void failedTransactionRollsBackBusinessAndOutboxRows() throws Exception {
        IllegalStateException failure = assertThrows(
            IllegalStateException.class,
            () -> store.createOrder("order-rollback", 9900, true)
        );
        assertTrue(failure.getMessage().contains("rolling back"));

        assertFalse(store.orderExists("order-rollback"));
        assertFalse(store.outboxExists("order-rollback"));

        // A rolled-back attempt must not consume the aggregate's sequence number.
        SampleOrderStore.Result retry = store.createOrder("order-rollback", 9900);
        assertEquals(1L, retry.sequenceNumber());
        assertEquals(1, countHistoryRows(retry.eventId()));
    }

    @Test
    void listOrdersReturnsCommittedBusinessRows() throws Exception {
        store.createOrder("order-a", 100);
        store.createOrder("order-b", 200);

        List<SampleOrderStore.Order> orders = store.listOrders();
        assertEquals(2, orders.size());
        assertEquals("order-a", orders.get(0).orderId());
        assertEquals(100L, orders.get(0).amountCents());
        assertEquals("order-b", orders.get(1).orderId());
        assertEquals(200L, orders.get(1).amountCents());
    }

    @Test
    void createOrderRejectsInvalidInput() {
        assertThrows(IllegalArgumentException.class, () -> store.createOrder("  ", 100));
        assertThrows(IllegalArgumentException.class, () -> store.createOrder("order-0", 0));
        assertThrows(IllegalArgumentException.class, () -> store.createOrder("order-negative", -1));
    }

    private static int countHistoryRows(java.util.UUID eventId) throws SQLException {
        String sql = "SELECT COUNT(*) FROM event_history WHERE event_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, eventId);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }
}
