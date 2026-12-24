package com.lyapunov.api;

/**
 * Authentication or authorization failure with an explicit HTTP status.
 */
final class ApiAuthException extends RuntimeException {
    private final int status;
    private final String code;

    ApiAuthException(int status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    int status() {
        return status;
    }

    String code() {
        return code;
    }
}
