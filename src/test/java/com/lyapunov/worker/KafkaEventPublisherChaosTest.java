package com.lyapunov.worker;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosCrashError;
import com.lyapunov.chaos.ChaosException;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.model.OutboxEvent;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaEventPublisherChaosTest {

    @Test
    void brokerOutageBlocksPublishThenRecoverySucceeds() throws Exception {
        ChaosController chaos = new ChaosController(
            Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), Clock.systemUTC().getZone())
        );
        MockProducer<String, String> producer = new MockProducer<>(
            true,
            new StringSerializer(),
            new StringSerializer()
        );
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "test-topic", chaos);

        chaos.arm(ChaosFault.BROKER_OUTAGE, Duration.ofSeconds(30));
        ChaosException failure = assertThrows(
            ChaosException.class,
            () -> publisher.publish(event())
        );
        assertEquals(ChaosFault.BROKER_OUTAGE, failure.fault());
        assertEquals(0, producer.history().size());

        chaos.clear();
        publisher.publish(event());

        assertEquals(1, producer.history().size());
        assertEquals(
            "test-topic",
            producer.history().getFirst().topic()
        );
        assertTrue(
            producer.history().getFirst().headers().lastHeader("lyapunov-event-id")
                != null
        );
        assertEquals(
            1,
            chaos.snapshot().injectionsByFault().get(ChaosFault.BROKER_OUTAGE)
        );
    }

    @Test
    void postPublishCrashHappensAfterKafkaAcknowledgement() throws Exception {
        ChaosController chaos = new ChaosController(
            Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), Clock.systemUTC().getZone())
        );
        MockProducer<String, String> producer = new MockProducer<>(
            true,
            new StringSerializer(),
            new StringSerializer()
        );
        KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, "test-topic", chaos);

        chaos.arm(ChaosFault.POST_PUBLISH_CRASH, Duration.ofSeconds(30));
        ChaosCrashError crash = assertThrows(
            ChaosCrashError.class,
            () -> publisher.publish(event())
        );

        assertEquals(ChaosFault.POST_PUBLISH_CRASH, crash.fault());
        assertEquals(1, producer.history().size());
        assertEquals(
            1,
            chaos.snapshot().injectionsByFault().get(
                ChaosFault.POST_PUBLISH_CRASH
            )
        );
    }

    private static OutboxEvent event() {
        return new OutboxEvent(
            UUID.randomUUID(),
            "ORDER",
            "order-1",
            1,
            "CREATED",
            "{\"id\":1}",
            OutboxEvent.EventStatus.CLAIMED,
            0,
            "test-worker",
            UUID.randomUUID(),
            Instant.now().plusSeconds(10),
            Instant.now(),
            Instant.now()
        );
    }
}
