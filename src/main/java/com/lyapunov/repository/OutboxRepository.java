package com.lyapunov.repository;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.failure.FailureFingerprint;
import com.lyapunov.model.OutboxEvent.EventStatus;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Handles outbox polling and state transitions using PostgreSQL row locking.
 *
 * <p><b>SDK boundary:</b> an {@code enqueue(Connection, ...)} call makes the
 * caller's database writes and the outbox row atomic only when both use the
 * same PostgreSQL database and transaction. External side effects (HTTP calls,
 * email, payments, other databases) cannot participate in that transaction;
 * consumers must use deterministic idempotency keys and a durable side-effect
 * ledger. See {@code docs/INTEGRATING_YOUR_APPLICATION.md}.
 */
public class OutboxRepository {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final DataSource dataSource;
    private final EventHistoryRepository historyRepository;

    public OutboxRepository(DataSource dataSource) {
        if (dataSource == null) {
            throw new IllegalArgumentException("dataSource must not be null");
        }

        this.dataSource = dataSource;
        this.historyRepository = new EventHistoryRepository(dataSource);
    }

    /**
     * Atomically enqueues an event and records its creation in event history.
     * Sequence allocation is serialized per aggregate using PostgreSQL advisory locks.
     */
    public OutboxEvent enqueue(
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        return enqueueInternal(null, aggregateType, aggregateId, eventType, payload, null);
    }

    public OutboxEvent enqueue(
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {
        return enqueueInternal(null, aggregateType, aggregateId, eventType, payload, correlationId);
    }

    /**
     * Atomically enqueues an event with a caller-supplied event ID. Duplicate
     * IDs fail with a PostgreSQL unique violation rather than creating a second
     * logical event.
     */
    public OutboxEvent enqueue(
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        if (eventId == null) {
            throw new IllegalArgumentException("eventId must not be null");
        }
        return enqueueInternal(eventId, aggregateType, aggregateId, eventType, payload, null);
    }

    public OutboxEvent enqueue(
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {
        if (eventId == null) {
            throw new IllegalArgumentException("eventId must not be null");
        }
        return enqueueInternal(eventId, aggregateType, aggregateId, eventType, payload, correlationId);
    }

    private OutboxEvent enqueueInternal(
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        return enqueueInternal(eventId, aggregateType, aggregateId, eventType, payload, null);
    }

    private OutboxEvent enqueueInternal(
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {

        validateEnqueueField(aggregateType, "aggregateType");
        validateEnqueueField(aggregateId, "aggregateId");
        validateEnqueueField(eventType, "eventType");

        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be null or blank");
        }

        try (Connection conn = dataSource.getConnection()) {
            boolean originalAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);

            try {
                OutboxEvent event = insertEvent(
                    conn, eventId, aggregateType, aggregateId, eventType, payload, correlationId
                );
                conn.commit();
                return event;

            } catch (SQLException | RuntimeException exception) {
                try {
                    conn.rollback();
                } catch (SQLException rollbackFailure) {
                    exception.addSuppressed(rollbackFailure);
                }
                throw exception;
            } finally {
                try {
                    conn.setAutoCommit(originalAutoCommit);
                } catch (SQLException ignored) {
                    // Connection is about to be closed.
                }
            }
        }
    }

    private static void validateEnqueueField(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be null or blank");
        }
        if (value.length() > 255) {
            throw new IllegalArgumentException(fieldName + " must not exceed 255 characters");
        }
    }
    /**
     * Claims a batch of pending or lease-expired events using SELECT ... FOR UPDATE SKIP LOCKED.
     * Each claim receives a fresh token. Completion and failure operations must present that
     * token, which fences off stale workers after a lease has been reclaimed.
     */
    public List<OutboxEvent> claimPendingEvents(
        String workerId,
        int batchSize,
        Duration leaseDuration
    ) throws SQLException {

        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be null or blank");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (leaseDuration == null || leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("leaseDuration must be positive");
        }

        if (leaseDuration.compareTo(Duration.ofNanos(1_000)) < 0) {
            throw new IllegalArgumentException(
                "leaseDuration must be at least one microsecond"
            );
        }

        String selectSql = """
            SELECT e.id, e.aggregate_type, e.aggregate_id, e.sequence_number, e.event_type,
                   e.payload, e.status, e.retry_count, e.claimed_by, e.claim_token,
                   e.lease_expires_at, e.created_at, e.updated_at, e.correlation_id
            FROM outbox_events e
            WHERE (
                (e.status = 'PENDING'
                    AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= clock_timestamp()))
                OR (e.status = 'CLAIMED' AND e.lease_expires_at < clock_timestamp())
            )
            AND NOT EXISTS (
                SELECT 1
                FROM outbox_events earlier
                WHERE earlier.aggregate_type = e.aggregate_type
                  AND earlier.aggregate_id = e.aggregate_id
                  AND earlier.sequence_number < e.sequence_number
                  AND earlier.status NOT IN ('PUBLISHED', 'SKIPPED')
            )
            ORDER BY e.created_at ASC,
                     e.aggregate_type ASC,
                     e.aggregate_id ASC,
                     e.sequence_number ASC
            LIMIT ?
            FOR UPDATE OF e SKIP LOCKED
        """;

        String updateSql = """
            UPDATE outbox_events
            SET status = 'CLAIMED',
                claimed_by = ?,
                claim_token = ?,
                lease_expires_at = clock_timestamp()
                    + (? * INTERVAL '1 second')
                    + (? * INTERVAL '1 microsecond'),
                updated_at = clock_timestamp()
            WHERE id = ?
            RETURNING lease_expires_at
        """;

        List<OutboxEvent> candidates = new ArrayList<>();
        List<OutboxEvent> claimed = new ArrayList<>();

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);

            try (PreparedStatement selectStmt = conn.prepareStatement(selectSql);
                 PreparedStatement updateStmt = conn.prepareStatement(updateSql)) {

                selectStmt.setInt(1, batchSize);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    while (rs.next()) {
                        candidates.add(new OutboxEvent(
                            (UUID) rs.getObject("id"),
                            rs.getString("aggregate_type"),
                            rs.getString("aggregate_id"),
                            rs.getLong("sequence_number"),
                            rs.getString("event_type"),
                            rs.getString("payload"),
                            EventStatus.CLAIMED,
                            rs.getInt("retry_count"),
                            workerId,
                            UUID.randomUUID(),
                            null,
                            rs.getTimestamp("created_at").toInstant(),
                            rs.getTimestamp("updated_at").toInstant(),
                            safeCorrelationId(rs)
                        ));
                    }
                }

                for (OutboxEvent candidate : candidates) {
                    updateStmt.setString(1, workerId);
                    updateStmt.setObject(2, candidate.claimToken());
                    updateStmt.setLong(3, leaseDuration.getSeconds());
                    updateStmt.setLong(4, leaseDuration.getNano() / 1_000);
                    updateStmt.setObject(5, candidate.id());

                    Instant persistedExpiry;

                    try (ResultSet updateRs = updateStmt.executeQuery()) {
                        if (!updateRs.next()) {
                            throw new SQLException(
                                "Failed to persist outbox event claim: " + candidate.id()
                            );
                        }

                        persistedExpiry =
                            updateRs.getTimestamp("lease_expires_at").toInstant();
                    }

                    OutboxEvent event = new OutboxEvent(
                        candidate.id(),
                        candidate.aggregateType(),
                        candidate.aggregateId(),
                        candidate.sequenceNumber(),
                        candidate.eventType(),
                        candidate.payload(),
                        candidate.status(),
                        candidate.retryCount(),
                        candidate.claimedBy(),
                        candidate.claimToken(),
                        persistedExpiry,
                        candidate.createdAt(),
                        candidate.updatedAt(),
                        candidate.correlationId()
                    );

                    claimed.add(event);

                    historyRepository.record(
                        conn,
                        event,
                        "EVENT_CLAIMED",
                        workerId,
                        "{\"leaseDurationSeconds\":" + leaseDuration.getSeconds() +
                            ",\"leaseDurationNanos\":" + leaseDuration.getNano() +
                            ",\"claimToken\":\"" + event.claimToken() + "\"}"
                    );
                }

                conn.commit();

            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }

        return claimed;
    }
    /**
     * Marks an event as published only if the caller still owns the unexpired claim.
     * Returns false when the claim is stale, expired, or owned by another worker.
     */
    public boolean markPublished(
        UUID eventId,
        String workerId,
        UUID claimToken
    ) throws SQLException {
        validateClaimArguments(eventId, workerId, claimToken);

        String selectSql = """
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   payload, status, retry_count, claimed_by, claim_token,
                   lease_expires_at, created_at, updated_at, correlation_id,
                   lease_expires_at > clock_timestamp() AS lease_valid
            FROM outbox_events
            WHERE id = ?
            FOR UPDATE
        """;

        String updateSql = """
UPDATE outbox_events
            SET status = 'PUBLISHED',
                claimed_by = NULL,
                claim_token = NULL,
                lease_expires_at = NULL,
                next_attempt_at = NULL,
                updated_at = clock_timestamp()
            WHERE id = ?
              AND status = 'CLAIMED'
              AND claimed_by = ?
              AND claim_token = ?
              AND lease_expires_at > clock_timestamp()
        """;

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);

            try (PreparedStatement selectStmt = conn.prepareStatement(selectSql);
                 PreparedStatement updateStmt = conn.prepareStatement(updateSql)) {
                selectStmt.setObject(1, eventId);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    if (!rs.next()) {
                        throw new SQLException("Event not found: " + eventId);
                    }

                    OutboxEvent event = mapEvent(rs);
                    if (!isCurrentClaim(event, workerId, claimToken) || !rs.getBoolean("lease_valid")) {
                        conn.commit();
                        return false;
                    }

                    updateStmt.setObject(1, eventId);
                    updateStmt.setString(2, workerId);
                    updateStmt.setObject(3, claimToken);
                    if (updateStmt.executeUpdate() != 1) {
                        conn.commit();
                        return false;
                    }

                    historyRepository.record(
                        conn,
                        event,
                        "EVENT_PUBLISHED",
                        workerId,
                        "{\"previousStatus\":\"" + event.status() + "\"}"
                    );
                }

                conn.commit();
                return true;

            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }
    }

    /**
     * Records a failed delivery only if the caller still owns the unexpired claim.
     * Returns false when the claim is stale, expired, or owned by another worker.
     */
    public boolean recordFailure(
        UUID eventId,
        String workerId,
        UUID claimToken,
        int maxRetries
    ) throws SQLException {
        return recordFailure(eventId, workerId, claimToken, maxRetries, Duration.ZERO, Duration.ZERO);
    }

    /**
     * Records a failure and schedules the next attempt in PostgreSQL. The delay is
     * exponential (base * 2^(retryCount-1)) and capped at maxRetryDelay.
     */
    public boolean recordFailure(
        UUID eventId,
        String workerId,
        UUID claimToken,
        int maxRetries,
        Duration baseRetryDelay,
        Duration maxRetryDelay
    ) throws SQLException {
        validateClaimArguments(eventId, workerId, claimToken);
        if (maxRetries <= 0) {
            throw new IllegalArgumentException("maxRetries must be positive");
        }
        if (baseRetryDelay == null || baseRetryDelay.isNegative()
            || maxRetryDelay == null || maxRetryDelay.isNegative()
            || maxRetryDelay.compareTo(baseRetryDelay) < 0) {
            throw new IllegalArgumentException("retry delays must be non-negative and maxRetryDelay >= baseRetryDelay");
        }

        String selectSql = """
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   payload, status, retry_count, claimed_by, claim_token,
                   lease_expires_at, created_at, updated_at, correlation_id,
                   lease_expires_at > clock_timestamp() AS lease_valid
            FROM outbox_events
            WHERE id = ?
            FOR UPDATE
        """;

        String updateSql = """
UPDATE outbox_events
            SET retry_count = retry_count + 1,
                status = CASE WHEN retry_count + 1 >= ? THEN 'DEAD' ELSE 'PENDING' END,
                next_attempt_at = CASE
                    WHEN retry_count + 1 >= ? THEN NULL
                    ELSE clock_timestamp()
                        + (? * INTERVAL '1 second')
                        + (? * INTERVAL '1 microsecond')
                END,
                claimed_by = NULL,
                claim_token = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE id = ?
              AND status = 'CLAIMED'
              AND claimed_by = ?
              AND claim_token = ?
              AND lease_expires_at > clock_timestamp()
        """;

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);

            try (PreparedStatement selectStmt = conn.prepareStatement(selectSql);
                 PreparedStatement updateStmt = conn.prepareStatement(updateSql)) {
                selectStmt.setObject(1, eventId);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    if (!rs.next()) {
                        throw new SQLException("Event not found: " + eventId);
                    }

                    OutboxEvent event = mapEvent(rs);
                    if (!isCurrentClaim(event, workerId, claimToken) || !rs.getBoolean("lease_valid")) {
                        conn.commit();
                        return false;
                    }

                    int nextRetryCount = event.retryCount() + 1;
                    String nextStatus = nextRetryCount >= maxRetries ? "DEAD" : "PENDING";

                    long retryDelayMicros = calculateRetryDelayMicros(
                        nextRetryCount, baseRetryDelay, maxRetryDelay
                    );

                    long retryDelaySeconds = retryDelayMicros / 1_000_000L;
                    long remainingRetryMicros = retryDelayMicros % 1_000_000L;

                    updateStmt.setInt(1, maxRetries);
                    updateStmt.setInt(2, maxRetries);
                    updateStmt.setLong(3, retryDelaySeconds);
                    updateStmt.setLong(4, remainingRetryMicros);
                    updateStmt.setObject(5, eventId);
                    updateStmt.setString(6, workerId);
                    updateStmt.setObject(7, claimToken);
                    if (updateStmt.executeUpdate() != 1) {
                        conn.commit();
                        return false;
                    }

                    historyRepository.record(
                        conn,
                        event,
                        "EVENT_FAILED",
                        workerId,
                        "{\"retryCount\":" + nextRetryCount +
                            ",\"nextStatus\":\"" + nextStatus +
                            "\",\"retryDelayMillis\":" + (retryDelayMicros / 1_000L) +
                            ",\"retryDelayMicros\":" + retryDelayMicros + "}"
                    );
                }

                conn.commit();
                return true;

            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }
    }

    /**
     * Persists sanitized failure intelligence in the existing event history stream.
     * This is intentionally independent of the outbox retry-state transaction.
     */
    public void recordFailureFingerprint(
        OutboxEvent event,
        String workerId,
        FailureFingerprint fingerprint
    ) throws SQLException {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(fingerprint, "fingerprint must not be null");

        ObjectNode details = JSON.createObjectNode();
        details.put("fingerprint", fingerprint.fingerprint());
        details.put("exceptionType", fingerprint.exceptionType());
        details.put("normalizedMessage", fingerprint.normalizedMessage());

        historyRepository.record(
            event, "FAILURE_FINGERPRINTED", workerId, details.toString()
        );
    }

    /**
     * Returns a stable, paginated view of terminally failed events for operator review.
     * Both DEAD and legacy FAILED rows are included; active and completed events are excluded.
     */
    public List<OutboxEvent> listDeadEvents(int limit, int offset) throws SQLException {
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must not be negative");
        }

        String sql = """
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   payload, status, retry_count, claimed_by, claim_token,
                   lease_expires_at, created_at, updated_at, correlation_id
            FROM outbox_events
            WHERE status IN ('DEAD', 'FAILED')
            ORDER BY created_at ASC, id ASC
            LIMIT ? OFFSET ?
        """;

        List<OutboxEvent> events = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setInt(1, limit);
            stmt.setInt(2, offset);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    events.add(mapEvent(rs));
                }
            }
        }
        return events;
    }
    /**
     * Requeues a terminally failed event after an operator reviews the failure.
     * The retry budget is reset and the operator action is persisted atomically
     * with the state change. Legacy FAILED rows are accepted for compatibility.
     */
    public void retryDeadEvent(UUID eventId, String operatorId, String reason) throws SQLException {
        transitionDeadEvent(eventId, operatorId, reason, "PENDING", "EVENT_RETRIED", true);
    }

    /**
     * Explicitly skips a terminally failed event. SKIPPED events no longer block
     * later sequence numbers for their aggregate, and the action is audited.
     */
    public void skipDeadEvent(UUID eventId, String operatorId, String reason) throws SQLException {
        transitionDeadEvent(eventId, operatorId, reason, "SKIPPED", "EVENT_SKIPPED", false);
    }

    private void transitionDeadEvent(
        UUID eventId,
        String operatorId,
        String reason,
        String targetStatus,
        String action,
        boolean resetRetryCount
    ) throws SQLException {
        validateOperatorActionArguments(eventId, operatorId, reason);

        String selectSql = """
            SELECT id, aggregate_type, aggregate_id, sequence_number, event_type,
                   payload, status, retry_count, claimed_by, claim_token,
                   lease_expires_at, created_at, updated_at, correlation_id
            FROM outbox_events
            WHERE id = ?
            FOR UPDATE
        """;

        String updateSql = """
UPDATE outbox_events
            SET status = ?,
                retry_count = CASE WHEN ? THEN 0 ELSE retry_count END,
                next_attempt_at = CASE WHEN ? = 'PENDING' THEN clock_timestamp() ELSE NULL END,
                claimed_by = NULL,
                claim_token = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE id = ?
              AND status IN ('DEAD', 'FAILED')
        """;

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);

            try (PreparedStatement selectStmt = conn.prepareStatement(selectSql);
                 PreparedStatement updateStmt = conn.prepareStatement(updateSql)) {
                selectStmt.setObject(1, eventId);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    if (!rs.next()) {
                        throw new SQLException("Event not found: " + eventId);
                    }

                    OutboxEvent event = mapEvent(rs);
                    if (event.status() != EventStatus.DEAD && event.status() != EventStatus.FAILED) {
                        throw new SQLException(
                            "Operator action requires a DEAD event; current status is " + event.status()
                        );
                    }

                    updateStmt.setString(1, targetStatus);
                    updateStmt.setBoolean(2, resetRetryCount);
                    updateStmt.setString(3, targetStatus);
                    updateStmt.setObject(4, eventId);
                    if (updateStmt.executeUpdate() != 1) {
                        throw new SQLException("Could not transition dead event: " + eventId);
                    }

                    ObjectNode details = JSON.createObjectNode();
                    details.put("previousStatus", event.status().name());
                    details.put("previousRetryCount", event.retryCount());
                    details.put("reason", reason);
                    historyRepository.record(
                        conn, event, action, operatorId, details.toString()
                    );
                }

                conn.commit();

            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }
    }

    private static long calculateRetryDelayMicros(
        int retryCount,
        Duration baseRetryDelay,
        Duration maxRetryDelay
    ) {
        long base = durationToMicrosSaturated(baseRetryDelay);
        long maximum = durationToMicrosSaturated(maxRetryDelay);

        if (base == 0 || maximum == 0) {
            return 0;
        }

        long delay = Math.min(base, maximum);

        for (int attempt = 1; attempt < retryCount && delay < maximum; attempt++) {
            if (delay > maximum / 2) {
                return maximum;
            }
            delay *= 2;
        }

        return Math.min(delay, maximum);
    }

    private static long durationToMicrosSaturated(Duration duration) {
        long seconds = duration.getSeconds();

        if (seconds > Long.MAX_VALUE / 1_000_000L) {
            return Long.MAX_VALUE;
        }

        long microsFromSeconds = seconds * 1_000_000L;
        long fractionalMicros = duration.getNano() / 1_000L;

        if (microsFromSeconds > Long.MAX_VALUE - fractionalMicros) {
            return Long.MAX_VALUE;
        }

        return microsFromSeconds + fractionalMicros;
    }
    private static void validateOperatorActionArguments(UUID eventId, String operatorId, String reason) {
        if (eventId == null) {
            throw new IllegalArgumentException("eventId must not be null");
        }
        if (operatorId == null || operatorId.isBlank()) {
            throw new IllegalArgumentException("operatorId must not be null or blank");
        }
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException("reason must not be null or blank");
        }
    }

    private static void validateClaimArguments(UUID eventId, String workerId, UUID claimToken) {
        if (eventId == null) {
            throw new IllegalArgumentException("eventId must not be null");
        }
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be null or blank");
        }
        if (claimToken == null) {
            throw new IllegalArgumentException("claimToken must not be null");
        }
    }

    private static boolean isCurrentClaim(OutboxEvent event, String workerId, UUID claimToken) {
        return event.status() == EventStatus.CLAIMED
            && Objects.equals(event.claimedBy(), workerId)
            && Objects.equals(event.claimToken(), claimToken);
    }

    private OutboxEvent mapEvent(ResultSet rs) throws SQLException {
        return new OutboxEvent(
            (UUID) rs.getObject("id"),
            rs.getString("aggregate_type"),
            rs.getString("aggregate_id"),
            rs.getLong("sequence_number"),
            rs.getString("event_type"),
            rs.getString("payload"),
            EventStatus.valueOf(rs.getString("status")),
            rs.getInt("retry_count"),
            rs.getString("claimed_by"),
            (UUID) rs.getObject("claim_token"),
            rs.getTimestamp("lease_expires_at") == null
                ? null
                : rs.getTimestamp("lease_expires_at").toInstant(),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant(),
            safeCorrelationId(rs)
        );
    }
    private static String safeCorrelationId(ResultSet rs) {
        try {
            return rs.getString("correlation_id");
        } catch (SQLException ignored) {
            return null;
        }
    }

    /**
     * Enqueues an event using a caller-owned transaction. The caller must have
     * disabled auto-commit and remains responsible for commit or rollback.
     */
    public OutboxEvent enqueue(
        Connection connection,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        return enqueue(connection, (UUID) null, aggregateType, aggregateId, eventType, payload, null);
    }

    public OutboxEvent enqueue(
        Connection connection,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {
        return enqueue(connection, (UUID) null, aggregateType, aggregateId, eventType, payload, correlationId);
    }

    /**
     * Enqueues an event with a caller-owned transaction and caller-supplied ID.
     * The caller must have disabled auto-commit and remains responsible for
     * commit or rollback.
     */
    public OutboxEvent enqueue(
        Connection connection,
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        return enqueue(connection, eventId, aggregateType, aggregateId, eventType, payload, null);
    }

    public OutboxEvent enqueue(
        Connection connection,
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {

        if (connection == null) {
            throw new IllegalArgumentException("connection must not be null");
        }

        if (connection.isClosed()) {
            throw new SQLException("connection is closed");
        }

        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException(
                "connection must have auto-commit disabled"
            );
        }

        validateEnqueueField(aggregateType, "aggregateType");
        validateEnqueueField(aggregateId, "aggregateId");
        validateEnqueueField(eventType, "eventType");

        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException(
                "payload must not be null or blank"
            );
        }

        return insertEvent(
            connection, eventId, aggregateType, aggregateId, eventType, payload, correlationId
        );
    }

    /**
     * Shared insert used by all enqueue entry points. Sequence allocation is
     * serialized per aggregate with a transaction-scoped advisory lock.
     */
    private OutboxEvent insertEvent(
        Connection connection,
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload
    ) throws SQLException {
        return insertEvent(connection, eventId, aggregateType, aggregateId, eventType, payload, null);
    }

    private OutboxEvent insertEvent(
        Connection connection,
        UUID eventId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload,
        String correlationId
    ) throws SQLException {

        String lockSql = """
            SELECT pg_advisory_xact_lock(hashtext(?), hashtext(?))
        """;

        String sequenceSql = """
            SELECT COALESCE(MAX(sequence_number), 0) + 1
            FROM outbox_events
            WHERE aggregate_type = ?
              AND aggregate_id = ?
        """;

        String insertSql = """
            INSERT INTO outbox_events (
                id,
                aggregate_type,
                aggregate_id,
                sequence_number,
                event_type,
                payload,
                status,
                retry_count,
                next_attempt_at,
                correlation_id
            )
            VALUES (COALESCE(?::uuid, gen_random_uuid()), ?, ?, ?, ?, ?::jsonb,
                    'PENDING', 0, clock_timestamp(), ?)
            RETURNING id, aggregate_type, aggregate_id, sequence_number,
                      event_type, payload, status, retry_count, claimed_by,
                      claim_token, lease_expires_at, created_at, updated_at, correlation_id
        """;

        try (PreparedStatement lockStmt = connection.prepareStatement(lockSql)) {
            lockStmt.setString(1, aggregateType);
            lockStmt.setString(2, aggregateId);
            lockStmt.execute();
        }

        long sequenceNumber;

        try (PreparedStatement sequenceStmt =
                 connection.prepareStatement(sequenceSql)) {
            sequenceStmt.setString(1, aggregateType);
            sequenceStmt.setString(2, aggregateId);

            try (ResultSet rs = sequenceStmt.executeQuery()) {
                if (!rs.next()) {
                    throw new SQLException(
                        "Could not allocate aggregate sequence"
                    );
                }
                sequenceNumber = rs.getLong(1);
            }
        }

        OutboxEvent event;

        try (PreparedStatement insertStmt =
                 connection.prepareStatement(insertSql)) {
            insertStmt.setObject(1, eventId);
            insertStmt.setString(2, aggregateType);
            insertStmt.setString(3, aggregateId);
            insertStmt.setLong(4, sequenceNumber);
            insertStmt.setString(5, eventType);
            insertStmt.setString(6, payload);
            insertStmt.setString(7, correlationId);

            try (ResultSet rs = insertStmt.executeQuery()) {
                if (!rs.next()) {
                    throw new SQLException(
                        "Outbox event insertion returned no row"
                    );
                }
                event = mapEvent(rs);
            }
        }

        historyRepository.record(
            connection,
            event,
            "EVENT_ENQUEUED",
            null,
            "{}"
        );

        return event;
    }
}
