package com.lyapunov.chaos;

import java.time.Instant;
import java.util.Map;

/**
 * Immutable view of a {@link ChaosController} at a point in time.
 *
 * @param activeFault currently armed fault, or {@link ChaosFault#NONE}
 * @param armedAt when the fault was armed
 * @param expiresAt when the fault automatically disarms
 * @param active whether a fault is currently armed
 * @param totalInjections total number of failures injected by this controller
 * @param injectionsByFault injected failures grouped by fault
 */
public record ChaosSnapshot(
    ChaosFault activeFault,
    Instant armedAt,
    Instant expiresAt,
    boolean active,
    long totalInjections,
    Map<ChaosFault, Long> injectionsByFault
) {
    /**
     * Canonical constructor that defensively copies the counters.
     *
     * @param activeFault active fault
     * @param armedAt armed timestamp
     * @param expiresAt expiry timestamp
     * @param active active flag
     * @param totalInjections total injections
     * @param injectionsByFault per-fault injections
     */
    public ChaosSnapshot {
        injectionsByFault = Map.copyOf(injectionsByFault);
    }
}
