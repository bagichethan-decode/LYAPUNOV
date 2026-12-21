package com.lyapunov.chaos;

/**
 * Runtime exception raised by an injected fault.
 *
 * <p>It deliberately extends {@link RuntimeException} so existing retry
 * handling that catches {@code Exception} observes the failure exactly as it
 * would observe a real broker or database failure.
 */
public final class ChaosException extends RuntimeException {

    private final ChaosFault fault;

    /**
     * Creates an injected failure.
     *
     * @param fault fault that produced the failure
     * @param message human-readable detail
     */
    public ChaosException(ChaosFault fault, String message) {
        super("chaos:" + fault.label() + ": " + message);
        this.fault = fault;
    }

    /**
     * Creates an injected failure with a cause.
     *
     * @param fault fault that produced the failure
     * @param message human-readable detail
     * @param cause underlying failure
     */
    public ChaosException(
        ChaosFault fault,
        String message,
        Throwable cause
    ) {
        super("chaos:" + fault.label() + ": " + message, cause);
        this.fault = fault;
    }

    /**
     * @return fault that produced this failure
     */
    public ChaosFault fault() {
        return fault;
    }
}
