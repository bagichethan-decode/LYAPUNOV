# LYAPUNOV documentation index

Start with the [project README](../README.md).

## Setup and operations

- [Installation](INSTALLATION.md) — Docker Compose, source install and binary distribution
- [Release and packaging](RELEASE_AND_PACKAGING.md) — artifact contents, verification and release steps
- [Infrastructure](INFRASTRUCTURE.md) — Compose services and configuration
- [Health checks and readiness](HEALTH_CHECKS_AND_READINESS.md)
- [Integrating your application](INTEGRATING_YOUR_APPLICATION.md) — integration boundary and single-transaction example
- [REST API](REST_API.md)
- [Consumer inbox, idempotency and dead letters](CONSUMER_INBOX_IDEMPOTENCY.md)
- [Dead-letter queue operations](DEAD_LETTER_OPERATIONS.md)

## Reliability and evidence

- [Reliability evidence and fault injection](RELIABILITY_EVIDENCE.md) — real-process harness and operator chaos CLI
- [Load testing and failure injection](LOAD_TESTING_AND_FAILURE_INJECTION.md) — database benchmark method
- [Failure fingerprinting](FAILURE_FINGERPRINTING.md)
- [Worker heartbeats](WORKER_HEARTBEATS.md) and [automatic heartbeats](AUTOMATIC_WORKER_HEARTBEATS.md)
- [Outbox status and observability](OUTBOX_STATUS_AND_OBSERVABILITY.md)
- [Prometheus worker metrics](PROMETHEUS_WORKER_METRICS.md)

## History

- [Development log](DEVELOPMENT_LOG.md)

The database schema source of truth is [`docker/init.sql`](../docker/init.sql). Migration files mirror schema sections for existing volumes; `SchemaBootstrap` applies the same file at service startup.
