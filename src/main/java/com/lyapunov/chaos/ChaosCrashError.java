package com.lyapunov.chaos;

import java.util.Objects;

/**
 * Fatal injected fault that must bypass ordinary retry handling.
 *
 * <p>This is an {@link Error} rather than an {@link Exception} because the
 * intended behaviour is process termination, not a retryable delivery failure.
 * Relay and consumer loops intentionally catch only recoverable exceptions.
 */
public final class ChaosCrashError extends Error {

    private final ChaosFault fault;

    /**
     * Creates a fatal injected fault.
     *
     * @param fault fault that produced the crash
     * @param message human-readable detail
     */
    public ChaosCrashError(ChaosFault fault, String message) {
        super("chaos:" + requireFault(fault).label() + ": " + message);
        this.fault = fault;
    }

    /**
     * @return fault that produced the crash
     */
    public ChaosFault fault() {
        return fault;
    }

    private static ChaosFault requireFault(ChaosFault fault) {
        return Objects.requireNonNull(fault, "fault must not be null");
    }
}
