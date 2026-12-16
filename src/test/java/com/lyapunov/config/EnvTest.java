package com.lyapunov.config;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EnvTest {

    @Test
    void jdbcUrlPrefersCanonicalVariable() {
        Map<String, String> env = Map.of(
            "LYAPUNOV_JDBC_URL", "jdbc:postgresql://canonical/db",
            "LYAPUNOV_DB_URL", "jdbc:postgresql://legacy/db"
        );
        assertEquals("jdbc:postgresql://canonical/db", Env.jdbcUrl(env));
    }

    @Test
    void jdbcUrlFallsBackToLegacyVariable() {
        Map<String, String> env = Map.of(
            "LYAPUNOV_DB_URL", "jdbc:postgresql://legacy/db"
        );
        assertEquals("jdbc:postgresql://legacy/db", Env.jdbcUrl(env));
    }

    @Test
    void jdbcUrlRejectsBlankValuesInBothVariables() {
        Map<String, String> env = new HashMap<>();
        env.put("LYAPUNOV_JDBC_URL", "   ");
        env.put("LYAPUNOV_DB_URL", "");
        assertThrows(IllegalArgumentException.class, () -> Env.jdbcUrl(env));
    }

    @Test
    void blankValuesUseDefaultsAndNumericParsingIsValidated() {
        Map<String, String> env = Map.of("SOME_SETTING", "  ");
        assertEquals("fallback", Env.get(env, "SOME_SETTING", "fallback"));
        assertThrows(
            IllegalArgumentException.class,
            () -> Env.positiveInteger("LYAPUNOV_MISSING_TEST_KEY", 0)
        );
    }
}
