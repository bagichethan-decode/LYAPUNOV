package com.lyapunov.worker;

import com.lyapunov.chaos.ChaosController;
import com.lyapunov.chaos.ChaosException;
import com.lyapunov.chaos.ChaosFault;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.failure.FailureFingerprint;
import com.lyapunov.repository.OutboxRepository;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

public final class JdbcOutboxStore implements OutboxStore {
    private final OutboxRepository repository;
    private final ChaosController chaos;

    public JdbcOutboxStore(OutboxRepository repository) {
        this(repository, ChaosController.global());
    }

    public JdbcOutboxStore(OutboxRepository repository, ChaosController chaos) {
        if (repository == null) throw new IllegalArgumentException("repository must not be null");
        this.repository = repository;
        this.chaos = java.util.Objects.requireNonNull(chaos, "chaos must not be null");
    }

    @Override
    public List<OutboxEvent> claim(String workerId, int batchSize, Duration leaseDuration) throws Exception {
        if (chaos.inject(ChaosFault.DATABASE_OUTAGE)) {
            throw new ChaosException(
                ChaosFault.DATABASE_OUTAGE,
                "database unavailable during claim"
            );
        }
        return repository.claimPendingEvents(workerId, batchSize, leaseDuration);
    }

    @Override
    public boolean published(UUID eventId, String workerId, UUID claimToken) throws Exception {
        return repository.markPublished(eventId, workerId, claimToken);
    }

    @Override
    public boolean failed(UUID eventId, String workerId, UUID claimToken, int maxRetries) throws Exception {
        return repository.recordFailure(eventId, workerId, claimToken, maxRetries);
    }

    @Override
    public boolean failed(UUID eventId, String workerId, UUID claimToken, int maxRetries,
                          Duration baseRetryDelay, Duration maxRetryDelay) throws Exception {
        return repository.recordFailure(eventId, workerId, claimToken, maxRetries,
            baseRetryDelay, maxRetryDelay);
    }

    @Override
    public void recordFailureFingerprint(
        OutboxEvent event, String workerId, FailureFingerprint fingerprint
    ) throws Exception {
        repository.recordFailureFingerprint(event, workerId, fingerprint);
    }
}