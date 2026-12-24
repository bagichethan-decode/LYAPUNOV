# LYAPUNOV Infrastructure

> **Local demo only.** `docker compose up --build -d` starts a single-node local stack with a documented development password, unauthenticated HTTP APIs, plaintext Kafka listeners, and host ports bound to `127.0.0.1`. Do not expose it as a production deployment.

`docker compose up --build -d` starts the full local stack.

## Services

| Service | Container | Port (host) | Entry point / image | Purpose |
| --- | --- | --- | --- | --- |
| `postgres` | `lyapunov-postgres` | 127.0.0.1:5432 | `postgres:16-alpine` | Durable outbox, history, heartbeats and consumer inbox |
| `kafka` | `lyapunov-kafka` | 127.0.0.1:9092 | `apache/kafka:3.7.0` (KRaft) | Event topic `lyapunov.events` |
| `api` | `lyapunov-api` | 127.0.0.1:8080 | `com.lyapunov.cli.HealthApiCli` | Health/readiness API (`/api/v1/health`, `/api/v1/health/ready`) |
| `reliability-api` | `lyapunov-reliability-api` | 127.0.0.1:8081 | `com.lyapunov.api.ReliabilityApiServer` | Event creation, dead event listing, worker listing |
| `worker` | `lyapunov-worker` | - | `com.lyapunov.cli.OutboxRelayWorkerCli` | Claims outbox rows and publishes to Kafka |
| `consumer` | `lyapunov-consumer` | - | `com.lyapunov.cli.KafkaInboxConsumerCli` | Consumes `lyapunov.events`, deduplicates via `consumer_inbox`, projects into `consumer_processed_events` |
| `metrics-updater` | `lyapunov-metrics-updater` | - | `com.lyapunov.cli.WorkerMetricsCli` | Writes worker metrics textfile for node-exporter |
| `node-exporter` | `lyapunov-node-exporter` | 127.0.0.1:9100 | `prom/node-exporter:v1.9.1` | Exposes metrics textfile |
| `prometheus` | `lyapunov-prometheus` | 127.0.0.1:9090 | `prom/prometheus:v3.2.1` | Scrapes node-exporter, loads alert rules |
| `grafana` | `lyapunov-grafana` | 127.0.0.1:3000 | `grafana/grafana:11.6.0` | Provisioned worker dashboard |

Application services share the local image built from the repository `Dockerfile`.
The `api`, `reliability-api` and `worker` containers publish their ports on
`127.0.0.1` only; the APIs are unauthenticated local development interfaces.

## Database schema

`src/main/resources/db/migration/V001__*.sql` … `V010__*.sql` are the single
source of truth for the schema, managed by Flyway. All LYAPUNOV entry points
call `SchemaBootstrap.apply(...)` → `SchemaMigrationRunner.migrate(...)` at
startup under a PostgreSQL advisory lock, so fresh Docker volumes and existing
volumes converge on the same audited schema without deleting data. Existing
pre-Flyway volumes are upgraded by running `SchemaMigrationCli baseline` once
before `migrate`; see [MIGRATIONS.md](MIGRATIONS.md).

Tables: `outbox_events`, `event_history`, `worker_heartbeats`,
`consumer_inbox`, `consumer_dead_letters`, `consumer_processed_events`,
`chaos_commands`, `api_idempotency_keys`, `lyapunov_schema_audit` and
`flyway_schema_history`.

## Configuration

All Java services accept `LYAPUNOV_JDBC_URL`; the legacy `LYAPUNOV_DB_URL` name
is still accepted as a fallback. Defaults in Compose:

| Variable | Value |
| --- | --- |
| `LYAPUNOV_JDBC_URL` | `jdbc:postgresql://postgres:5432/lyapunov` |
| `LYAPUNOV_DB_USER` | `lyapunov` |
| `LYAPUNOV_DB_PASSWORD` | `${POSTGRES_PASSWORD:-password}` |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` |
| `LYAPUNOV_KAFKA_TOPIC` | `lyapunov.events` |

No credentials or `.env` files are committed.

## Local/demo-only deployment boundary

The Compose stack is intentionally local-only. Production use requires an environment-specific deployment that adds:

- Authentication and authorization for both HTTP APIs and administrative operations.
- Secret management for database, Grafana, and Kafka credentials (no default `password` / `admin` / `admin`).
- TLS/SASL for Kafka clients and TLS for HTTP endpoints.
- Durable, replicated PostgreSQL and Kafka with backups, monitoring and incident procedures.
- Network policies and restricted ingress rather than developer workstation bindings.

See [Known Limitations](../README.md#known-limitations) for the full scope statement.
