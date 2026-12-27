# LYAPUNOV documentation index

Start with the [project README](../README.md).

## Setup and operations

- [Installation](INSTALLATION.md) — Docker Compose, source install and binary distribution
- [Release and packaging](RELEASE_AND_PACKAGING.md) — artifact contents, verification and release steps
- [Infrastructure](INFRASTRUCTURE.md) — Compose services and configuration
- [Health checks and readiness](HEALTH_CHECKS_AND_READINESS.md)
- [Integrating your application](INTEGRATING_YOUR_APPLICATION.md) — integration boundary, single-transaction example and external side-effect guidance
- [Hardened deployment reference](PRODUCTION_DEPLOYMENT.md) — replication, backups, restore, TLS/SASL, secrets, network policies and rolling deployments
- [REST API](REST_API.md)
- [Developer Workbench (v0.3.1)](WORKBENCH.md) — event composer, collections, inspector, scenarios and dashboard
- [Distributed tracing and correlation IDs](DISTRIBUTED_TRACING.md)
- [Consumer inbox, idempotency and dead letters](CONSUMER_INBOX_IDEMPOTENCY.md)
- [Single-record idempotency check (`lyapunov dupcheck`)](DUPCHECK.md)
- [Dead-letter queue operations](DEAD_LETTER_OPERATIONS.md)

## Reliability and evidence

- [Reliability evidence and fault injection](RELIABILITY_EVIDENCE.md) — real-process harness and operator chaos CLI
- [Load testing and failure injection](LOAD_TESTING_AND_FAILURE_INJECTION.md) — database benchmark method
- [Failure fingerprinting](FAILURE_FINGERPRINTING.md)
- [Worker heartbeats](WORKER_HEARTBEATS.md) and [automatic heartbeats](AUTOMATIC_WORKER_HEARTBEATS.md)
- [Outbox status and observability](OUTBOX_STATUS_AND_OBSERVABILITY.md)
- [Prometheus worker metrics](PROMETHEUS_WORKER_METRICS.md)
- [Database migrations](MIGRATIONS.md)
- [Alert ownership and runbooks](ALERT_RUNBOOKS.md)

## History

- [Development log](DEVELOPMENT_LOG.md)

The database schema source of truth is the Flyway migration history under [`src/main/resources/db/migration/`](../src/main/resources/db/migration/); see [MIGRATIONS.md](MIGRATIONS.md) for upgrade, drift validation and rollback.
