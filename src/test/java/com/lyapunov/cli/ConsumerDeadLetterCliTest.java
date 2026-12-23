package com.lyapunov.cli;

import com.lyapunov.model.ConsumerDeadLetter;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsumerDeadLetterCliTest {

    @Test
    void serializesDeadLetterWithIsoTimestampsAndHeaders() {
        Instant created = Instant.parse("2026-12-23T10:15:30Z");
        Instant resolved = Instant.parse("2026-12-23T10:20:00Z");

        var json = ConsumerDeadLetterCli.toJson(new ConsumerDeadLetter(
            42L,
            "consumer-1",
            "lyapunov.events",
            0,
            7L,
            "ORDER:1",
            "{}",
            Map.of("lyapunov-event-id", "event-1"),
            "java.lang.IllegalStateException",
            "boom",
            2,
            ConsumerDeadLetter.Status.REPLAYED,
            "operator-1",
            "Fixed downstream bug",
            created,
            created,
            resolved
        ));

        assertEquals(42L, json.get("id").asLong());
        assertEquals("REPLAYED", json.get("status").asText());
        assertEquals("event-1", json.get("recordHeaders").get("lyapunov-event-id").asText());
        assertEquals("2026-12-23T10:15:30Z", json.get("createdAt").asText());
        assertEquals("2026-12-23T10:20:00Z", json.get("resolvedAt").asText());
        assertTrue(json.get("recordValue").isTextual());
    }
}
