package com.lyapunov.chaos;

import java.time.Instant;

/**
 * A fault command persisted in PostgreSQL for all LYAPUNOV processes.
 *
 * @param id database command id
 * @param fault fault to inject
 * @param durationMillis requested fault duration
 * @param requestedBy operator or harness that armed the fault
 * @param createdAt when the command was written
 * @param expiresAt absolute expiry instant
 */
public record ChaosCommand(
    long id,
    ChaosFault fault,
    long durationMillis,
    String requestedBy,
    Instant createdAt,
    Instant expiresAt
) {
}
