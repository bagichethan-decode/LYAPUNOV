package com.lyapunov.config;

import java.util.Map;

/** Small environment-variable helper shared by LYAPUNOV service entry points. */
public final class Env {

    private Env() {
    }

    public static String required(String key) {
        return required(System.getenv(), key);
    }

    public static String required(Map<String, String> environment, String key) {
        String value = environment.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "Missing required environment variable: " + key
            );
        }
        return value;
    }

    public static String get(String key, String fallback) {
        return get(System.getenv(), key, fallback);
    }

    public static String get(Map<String, String> environment, String key, String fallback) {
        String value = environment.get(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    /**
     * Resolves the database JDBC URL. {@code LYAPUNOV_JDBC_URL} is canonical;
     * {@code LYAPUNOV_DB_URL} is accepted for backwards compatibility with
     * earlier documentation and scripts.
     */
    public static String jdbcUrl() {
        return jdbcUrl(System.getenv());
    }

    public static String jdbcUrl(Map<String, String> environment) {
        String primary = environment.get("LYAPUNOV_JDBC_URL");
        if (primary != null && !primary.isBlank()) {
            return primary;
        }
        String legacy = environment.get("LYAPUNOV_DB_URL");
        if (legacy != null && !legacy.isBlank()) {
            return legacy;
        }
        throw new IllegalArgumentException(
            "Missing required environment variable: LYAPUNOV_JDBC_URL "
                + "(fallback LYAPUNOV_DB_URL is also unset)"
        );
    }

    public static int integer(String key, int fallback) {
        String raw = get(key, Integer.toString(fallback));
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(key + " must be an integer");
        }
    }

    public static int positiveInteger(String key, int fallback) {
        int value = integer(key, fallback);
        if (value <= 0) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        return value;
    }

    public static long positiveLong(String key, long fallback) {
        long value = nonNegativeLong(key, fallback);
        if (value == 0) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        return value;
    }

    public static long nonNegativeLong(String key, long fallback) {
        long value = longValue(key, fallback);
        if (value < 0) {
            throw new IllegalArgumentException(key + " must not be negative");
        }
        return value;
    }

    private static long longValue(String key, long fallback) {
        String raw = get(key, Long.toString(fallback));
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(key + " must be an integer");
        }
    }
}
