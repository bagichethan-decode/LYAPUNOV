package com.lyapunov.chaos;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Keeps a process-local {@link ChaosController} in sync with the shared
 * PostgreSQL command channel.
 *
 * <p>Start one instance in each worker/consumer process. Commands written by
 * the operator CLI or the evidence harness then reach processes that were
 * already running, without an HTTP control port.
 */
public final class ChaosControlService implements AutoCloseable {

    private static final Logger log =
        LoggerFactory.getLogger(ChaosControlService.class);

    private final ChaosCommandRepository repository;
    private final ChaosController controller;
    private final Duration syncInterval;
    private final AtomicReference<Thread> syncThread = new AtomicReference<>();

    /**
     * @param dataSource database holding {@code chaos_commands}
     * @param controller controller to drive
     * @param syncInterval how often to poll for commands
     */
    public ChaosControlService(
        javax.sql.DataSource dataSource,
        ChaosController controller,
        Duration syncInterval
    ) {
        this(
            new ChaosCommandRepository(dataSource),
            controller,
            syncInterval
        );
    }

    /**
     * @param repository command repository
     * @param controller controller to drive
     * @param syncInterval how often to poll for commands
     */
    public ChaosControlService(
        ChaosCommandRepository repository,
        ChaosController controller,
        Duration syncInterval
    ) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.controller = Objects.requireNonNull(controller, "controller");
        this.syncInterval = Objects.requireNonNull(syncInterval, "syncInterval");

        if (syncInterval.isZero() || syncInterval.isNegative()) {
            throw new IllegalArgumentException(
                "syncInterval must be positive"
            );
        }
    }

    /**
     * Starts the background synchronisation thread. Idempotent.
     */
    public void start() {
        Thread existing = syncThread.get();
        if (existing != null && existing.isAlive()) {
            return;
        }
        if (existing != null) {
            syncThread.compareAndSet(existing, null);
        }

        Thread thread = new Thread(this::syncLoop, "lyapunov-chaos-sync");
        thread.setDaemon(true);
        if (syncThread.compareAndSet(null, thread)) {
            thread.start();
        }
    }

    private void syncLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                syncOnce();
            } catch (Exception failure) {
                // Chaos control must never take down the delivery path.
                log.warn("Chaos control sync failed: {}", failure.toString());
            }

            try {
                Thread.sleep(syncInterval.toMillis());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Applies the current database command to the controller immediately.
     *
     * @return controller snapshot after synchronisation
     * @throws SQLException when the command channel cannot be read
     */
    public ChaosSnapshot syncOnce() throws SQLException {
        Optional<ChaosCommand> command = repository.active();
        ChaosSnapshot current = controller.snapshot();

        if (command.isEmpty()) {
            if (current.activeFault() != ChaosFault.NONE) {
                controller.clear();
            }
            return controller.snapshot();
        }

        ChaosCommand desired = command.get();
        if (desired.fault() != current.activeFault()
            || !desired.expiresAt().equals(current.expiresAt())) {
            controller.armUntil(desired.fault(), desired.expiresAt());
            log.warn(
                "Chaos fault armed from database: fault={} expiresAt={} requestedBy={}",
                desired.fault().label(),
                desired.expiresAt(),
                desired.requestedBy()
            );
        }

        return controller.snapshot();
    }

    /**
     * Arms a command in the shared channel.
     *
     * @param fault fault to inject
     * @param duration how long the fault stays active
     * @param requestedBy operator identity
     * @return persisted command
     * @throws SQLException when the command cannot be stored
     */
    public ChaosCommand arm(
        ChaosFault fault,
        Duration duration,
        String requestedBy
    ) throws SQLException {
        return repository.arm(fault, duration, requestedBy);
    }

    /**
     * Clears all active commands in the shared channel and locally.
     *
     * @return number of commands cleared
     * @throws SQLException when the channel cannot be updated
     */
    public int clear() throws SQLException {
        controller.clear();
        return repository.clear();
    }

    /**
     * @return local controller snapshot
     */
    public ChaosSnapshot snapshot() {
        return controller.snapshot();
    }

    /**
     * @return controller driven by this service
     */
    public ChaosController controller() {
        return controller;
    }

    /**
     * @return expiry of the newest active command, if any
     * @throws SQLException when the channel cannot be read
     */
    public Optional<Instant> activeUntil() throws SQLException {
        return repository.active().map(ChaosCommand::expiresAt);
    }

    @Override
    public void close() {
        Thread thread = syncThread.getAndSet(null);
        if (thread != null) {
            thread.interrupt();
        }
    }
}
