package com.lyapunov.chaos;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChaosControllerTest {

    @Test
    void faultExpiresAfterItsDuration() {
        MutableClock clock = new MutableClock();
        ChaosController controller = new ChaosController(clock);

        controller.arm(ChaosFault.BROKER_OUTAGE, Duration.ofSeconds(1));

        assertTrue(controller.inject(ChaosFault.BROKER_OUTAGE));
        assertTrue(controller.inject(ChaosFault.BROKER_OUTAGE));
        assertFalse(controller.inject(ChaosFault.DATABASE_OUTAGE));

        clock.advance(Duration.ofSeconds(2));

        assertEquals(ChaosFault.NONE, controller.active());
        assertFalse(controller.inject(ChaosFault.BROKER_OUTAGE));

        ChaosSnapshot snapshot = controller.snapshot();
        assertFalse(snapshot.active());
        assertEquals(2L, snapshot.totalInjections());
        assertEquals(
            2L,
            snapshot.injectionsByFault().get(ChaosFault.BROKER_OUTAGE)
        );
    }

    @Test
    void armReplacesCurrentFaultAndNoneDisarms() {
        MutableClock clock = new MutableClock();
        ChaosController controller = new ChaosController(clock);

        controller.arm(ChaosFault.SLOW_PUBLISH, Duration.ofMinutes(1));
        assertEquals(ChaosFault.SLOW_PUBLISH, controller.active());

        controller.arm(ChaosFault.CONSUMER_STALL, Duration.ofMinutes(1));
        assertEquals(ChaosFault.CONSUMER_STALL, controller.active());

        controller.arm(ChaosFault.NONE, Duration.ofSeconds(1));
        assertEquals(ChaosFault.NONE, controller.active());
    }

    @Test
    void resetClearsCounters() {
        ChaosController controller = new ChaosController(new MutableClock());

        controller.arm(ChaosFault.DATABASE_OUTAGE, Duration.ofMinutes(1));
        controller.inject(ChaosFault.DATABASE_OUTAGE);
        controller.record(ChaosFault.WORKER_CRASH);
        controller.reset();

        ChaosSnapshot snapshot = controller.snapshot();
        assertEquals(0L, snapshot.totalInjections());
        assertTrue(snapshot.injectionsByFault().values().stream().allMatch(v -> v == 0L));
    }

    @Test
    void rejectsInvalidArmRequests() {
        ChaosController controller = new ChaosController(new MutableClock());

        assertThrows(
            IllegalArgumentException.class,
            () -> controller.arm(ChaosFault.BROKER_OUTAGE, Duration.ZERO)
        );
        assertThrows(
            NullPointerException.class,
            () -> controller.arm(null, Duration.ofSeconds(1))
        );
    }

    @Test
    void faultNamesParseCaseInsensitively() {
        assertEquals(ChaosFault.BROKER_OUTAGE, ChaosFault.parse(" broker_outage "));
        assertEquals(ChaosFault.NONE, ChaosFault.parse(null));
        assertEquals(ChaosFault.NONE, ChaosFault.parse(""));
        assertEquals("worker_crash", ChaosFault.WORKER_CRASH.label());
        assertThrows(
            IllegalArgumentException.class,
            () -> ChaosFault.parse("not-a-fault")
        );
    }

    private static final class MutableClock extends Clock {

        private Instant now = Instant.parse("2026-01-01T00:00:00Z");

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
