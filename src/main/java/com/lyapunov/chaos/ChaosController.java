package com.lyapunov.chaos;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe, time-bounded fault injector for a single JVM.
 *
 * <p>A controller holds at most one active fault. Faults disarm themselves
 * after their duration, so a killed or restarted process cannot leave a
 * permanent outage behind. Counters are cumulative and survive fault expiry
 * so evidence reports can prove that a fault was actually observed.
 */
public final class ChaosController {

    private static final ChaosController GLOBAL =
        new ChaosController(Clock.systemUTC());

    private final Clock clock;
    private final Object lock = new Object();
    private final EnumMap<ChaosFault, LongAdder> injections =
        new EnumMap<>(ChaosFault.class);

    private ChaosFault activeFault = ChaosFault.NONE;
    private Instant armedAt = Instant.EPOCH;
    private Instant expiresAt = Instant.EPOCH;
    private final LongAdder totalInjections = new LongAdder();

    /**
     * Creates a controller using the supplied clock.
     *
     * @param clock clock used for fault expiry
     */
    public ChaosController(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        for (ChaosFault fault : ChaosFault.values()) {
            injections.put(fault, new LongAdder());
        }
    }

    /**
     * @return process-wide controller used by the worker and consumer
     */
    public static ChaosController global() {
        return GLOBAL;
    }

    /**
     * Arms a fault for a bounded period, replacing any current fault.
     *
     * @param fault fault to inject; {@link ChaosFault#NONE} disarms
     * @param duration how long the fault stays active
     * @return snapshot immediately after arming
     */
    public ChaosSnapshot arm(ChaosFault fault, Duration duration) {
        Objects.requireNonNull(fault, "fault must not be null");
        Objects.requireNonNull(duration, "duration must not be null");

        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException(
                "chaos duration must be positive"
            );
        }

        Instant now = clock.instant();

        synchronized (lock) {
            activeFault = fault;
            armedAt = now;
            expiresAt = fault == ChaosFault.NONE
                ? Instant.EPOCH
                : now.plus(duration);
        }

        return snapshot();
    }

    /**
     * Arms a fault until an absolute instant.
     *
     * <p>Used by the database control channel so every process observes the
     * same expiry, even when it discovers the command later.
     *
     * @param fault fault to arm
     * @param expiresAt absolute expiry instant
     * @return snapshot immediately after arming
     */
    public ChaosSnapshot armUntil(ChaosFault fault, Instant expiresAt) {
        Objects.requireNonNull(fault, "fault must not be null");
        Objects.requireNonNull(expiresAt, "expiresAt must not be null");

        synchronized (lock) {
            activeFault = fault;
            armedAt = clock.instant();
            this.expiresAt = fault == ChaosFault.NONE
                ? Instant.EPOCH
                : expiresAt;
        }

        return snapshot();
    }

    /**
     * Disarms the current fault without resetting counters.
     *
     * @return snapshot after clearing
     */
    public ChaosSnapshot clear() {
        synchronized (lock) {
            clearLocked();
        }
        return snapshot();
    }

    /**
     * @return the fault that is currently active, expiring it if needed
     */
    public ChaosFault active() {
        synchronized (lock) {
            expireLocked();
            return activeFault;
        }
    }

    /**
     * Checks whether a fault is active and records an injection if so.
     *
     * @param fault fault to test
     * @return {@code true} when the caller should fail now
     */
    public boolean inject(ChaosFault fault) {
        Objects.requireNonNull(fault, "fault must not be null");

        synchronized (lock) {
            expireLocked();
            if (activeFault != fault) {
                return false;
            }
            recordLocked(fault);
            return true;
        }
    }

    /**
     * Records an injected failure without checking the active fault.
     * Used by hooks that observe a naturally occurring failure.
     *
     * @param fault fault that was observed
     */
    public void record(ChaosFault fault) {
        Objects.requireNonNull(fault, "fault must not be null");
        synchronized (lock) {
            recordLocked(fault);
        }
    }

    /**
     * @return immutable snapshot of controller state
     */
    public ChaosSnapshot snapshot() {
        synchronized (lock) {
            expireLocked();

            Map<ChaosFault, Long> counts = new LinkedHashMap<>();
            for (ChaosFault fault : ChaosFault.values()) {
                counts.put(fault, injections.get(fault).sum());
            }

            return new ChaosSnapshot(
                activeFault,
                armedAt,
                expiresAt,
                activeFault != ChaosFault.NONE,
                totalInjections.sum(),
                counts
            );
        }
    }

    /**
     * Resets active fault and all counters. Intended for tests.
     */
    public void reset() {
        synchronized (lock) {
            clearLocked();
            totalInjections.reset();
            for (LongAdder counter : injections.values()) {
                counter.reset();
            }
        }
    }

    private void expireLocked() {
        if (activeFault != ChaosFault.NONE
            && !clock.instant().isBefore(expiresAt)) {
            clearLocked();
        }
    }

    private void clearLocked() {
        activeFault = ChaosFault.NONE;
        armedAt = Instant.EPOCH;
        expiresAt = Instant.EPOCH;
    }

    private void recordLocked(ChaosFault fault) {
        injections.get(fault).increment();
        totalInjections.increment();
    }
}
