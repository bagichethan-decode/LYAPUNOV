package com.lyapunov.chaos;

import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChaosControlServiceTest {

    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("lyapunov")
            .withUsername("lyapunov")
            .withPassword("password");

    private static HikariDataSource dataSource;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        POSTGRES.start();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());
        config.setMaximumPoolSize(3);
        dataSource = new HikariDataSource(config);
        SchemaBootstrap.apply(dataSource);
    }

    @AfterAll
    static void stopInfrastructure() {
        if (dataSource != null) {
            dataSource.close();
        }
        POSTGRES.stop();
    }

    @Test
    void databaseCommandArmsAndClearsProcessController() throws Exception {
        ChaosController controller = new ChaosController(java.time.Clock.systemUTC());
        ChaosControlService service = new ChaosControlService(
            dataSource,
            controller,
            Duration.ofMillis(50)
        );

        assertEquals(ChaosFault.NONE, controller.active());

        service.arm(
            ChaosFault.BROKER_OUTAGE,
            Duration.ofSeconds(30),
            "test"
        );
        ChaosSnapshot armed = service.syncOnce();

        assertEquals(ChaosFault.BROKER_OUTAGE, armed.activeFault());
        assertTrue(armed.active());
        assertTrue(controller.inject(ChaosFault.BROKER_OUTAGE));
        assertFalse(controller.inject(ChaosFault.CONSUMER_STALL));

        assertEquals(1, service.clear());
        ChaosSnapshot cleared = service.syncOnce();

        assertEquals(ChaosFault.NONE, cleared.activeFault());
        assertFalse(cleared.active());
        assertEquals(
            1,
            cleared.injectionsByFault().get(ChaosFault.BROKER_OUTAGE)
        );
    }

    @Test
    void expiredCommandNeverRearmsController() throws Exception {
        ChaosController controller = new ChaosController(java.time.Clock.systemUTC());
        ChaosCommandRepository repository =
            new ChaosCommandRepository(dataSource);

        repository.arm(
            ChaosFault.DATABASE_OUTAGE,
            Duration.ofMillis(1),
            "test"
        );
        Thread.sleep(30);

        ChaosControlService service =
            new ChaosControlService(repository, controller, Duration.ofMillis(50));
        ChaosSnapshot snapshot = service.syncOnce();

        assertEquals(ChaosFault.NONE, snapshot.activeFault());
        assertFalse(snapshot.active());
    }

    @Test
    void armUntilUsesAbsoluteExpiry() throws Exception {
        ChaosController controller = new ChaosController(java.time.Clock.systemUTC());
        Instant expiry = Instant.now().plusSeconds(5);

        ChaosSnapshot snapshot = controller.armUntil(
            ChaosFault.CONSUMER_STALL,
            expiry
        );

        assertEquals(ChaosFault.CONSUMER_STALL, snapshot.activeFault());
        assertEquals(expiry, snapshot.expiresAt());
        controller.clear();
    }
}
