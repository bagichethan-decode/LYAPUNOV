package com.lyapunov.sample;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Minimal example of an application that owns a business table in the same
 * PostgreSQL database as the LYAPUNOV outbox.
 *
 * <p>The business {@code INSERT} and the outbox {@code INSERT} share one
 * caller-owned JDBC transaction, so they commit or roll back together. This is
 * the integration boundary that {@code POST /api/v1/events} cannot provide for
 * an application whose business data lives in a separate database.
 */
public final class SampleOrderStore {

    public static final String TABLE = "sample_orders";
    public static final String AGGREGATE_TYPE = "SAMPLE_ORDER";
    public static final String EVENT_TYPE = "SAMPLE_ORDER_CREATED";

    private static final ObjectMapper JSON = new ObjectMapper();

    private final DataSource dataSource;
    private final OutboxRepository outboxRepository;

    public SampleOrderStore(DataSource dataSource) {
        this(dataSource, new OutboxRepository(dataSource));
    }

    public SampleOrderStore(DataSource dataSource, OutboxRepository outboxRepository) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.outboxRepository = Objects.requireNonNull(
            outboxRepository, "outboxRepository must not be null"
        );
    }

    /** Creates the example business table. Safe to call on every startup. */
    public void initializeSchema() throws SQLException {
        String ddl = """
            CREATE TABLE IF NOT EXISTS sample_orders (
                order_id VARCHAR(64) PRIMARY KEY,
                amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """;

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(ddl);
        }
    }

    /**
     * Writes a business order and its outbox event in one transaction.
     *
     * @param orderId business order identifier
     * @param amountCents positive order amount in cents
     * @return identifiers of the committed order and outbox event
     */
    public Result createOrder(String orderId, long amountCents) throws SQLException {
        return createOrder(orderId, amountCents, false);
    }

    /**
     * Same as {@link #createOrder(String, long)}, with an optional failure
     * injected after both INSERTs and before commit to demonstrate that the
     * business row and the outbox row roll back together.
     */
    public Result createOrder(
        String orderId,
        long amountCents,
        boolean failBeforeCommit
    ) throws SQLException {

        validateOrder(orderId, amountCents);

        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);

            try {
                insertOrder(connection, orderId, amountCents);

                ObjectNode payload = JSON.createObjectNode();
                payload.put("orderId", orderId);
                payload.put("amountCents", amountCents);

                OutboxEvent event = outboxRepository.enqueue(
                    connection,
                    AGGREGATE_TYPE,
                    orderId,
                    EVENT_TYPE,
                    payload.toString()
                );

                if (failBeforeCommit) {
                    throw new IllegalStateException(
                        "Simulated failure after business and outbox INSERTs; rolling back"
                    );
                }

                connection.commit();
                return new Result(
                    orderId,
                    amountCents,
                    event.id(),
                    event.sequenceNumber(),
                    event.status()
                );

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
    }

    public boolean orderExists(String orderId) throws SQLException {
        String sql = "SELECT 1 FROM " + TABLE + " WHERE order_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, orderId);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    public boolean outboxExists(String orderId) throws SQLException {
        String sql = """
            SELECT 1 FROM outbox_events
            WHERE aggregate_type = ? AND aggregate_id = ?
            """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, AGGREGATE_TYPE);
            statement.setString(2, orderId);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    public List<Order> listOrders() throws SQLException {
        String sql = """
            SELECT order_id, amount_cents, created_at
            FROM sample_orders
            ORDER BY created_at ASC, order_id ASC
            """;

        List<Order> orders = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rs = statement.executeQuery()) {

            while (rs.next()) {
                orders.add(new Order(
                    rs.getString("order_id"),
                    rs.getLong("amount_cents"),
                    rs.getTimestamp("created_at").toInstant()
                ));
            }
        }
        return orders;
    }

    private static void validateOrder(String orderId, long amountCents) {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("orderId must not be blank");
        }
        if (orderId.length() > 64) {
            throw new IllegalArgumentException("orderId must not exceed 64 characters");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amountCents must be positive");
        }
    }

    private static void insertOrder(
        Connection connection,
        String orderId,
        long amountCents
    ) throws SQLException {

        String sql = """
            INSERT INTO sample_orders (order_id, amount_cents)
            VALUES (?, ?)
            """;

        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, orderId);
            statement.setLong(2, amountCents);
            statement.executeUpdate();
        }
    }

    public record Order(String orderId, long amountCents, Instant createdAt) {
    }

    public record Result(
        String orderId,
        long amountCents,
        UUID eventId,
        long sequenceNumber,
        OutboxEvent.EventStatus outboxStatus
    ) {
    }
}
