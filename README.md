# LYAPUNOV
### Distributed Event Reliability & Fault Verification Platform

A Java 21 / PostgreSQL / Apache Kafka project that implements the transactional outbox pattern end to end: events are written to PostgreSQL, relayed to Kafka by a lease-fenced worker, and consumed into an idempotent PostgreSQL inbox with bounded poison-pill handling.

![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.7-black?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![Maven](https://img.shields.io/badge/Maven-Build-C71A36?logo=apachemaven)

---

## Overview

In distributed systems, events can be lost, delivered more than once, processed out of order, or blocked by a failure. LYAPUNOV addresses these problems with:

- **Transactional outbox** in PostgreSQL (`outbox_events`) with per-aggregate sequence allocation
- **Lease-based relay worker** with claim-token fencing, retry backoff, DEAD-letter escalation, and worker heartbeats
- **Kafka publishing** with delivery metadata in record headers
- **Idempotent consumer** using a PostgreSQL inbox (`consumer_inbox`) and a projection (`consumer_processed_events`)
- **Bounded poison-pill handling** with durable attempt counts in `consumer_dead_letters`
- **Two verification paths**: a live end-to-end verifier and a deterministic in-memory fault simulator
- **Observability** through worker heartbeats, Prometheus textfile metrics, and a provisioned Grafana dashboard

**Delivery model:** at-least-once delivery with consumer-side database deduplication. This provides effectively-once database processing per `(consumer_name, event_id)`; it does not guarantee exactly-once execution of arbitrary external side effects.

## Architecture

```mermaid
flowchart TD
    A["Client / Unified CLI"] --> B["Reliability API :8081"]
    B --> C[("PostgreSQL<br/>outbox_events + event_history")]
    W["Outbox Relay Worker"] -->|"claim with lease + token"| C
    C --> W
    W -->|"publish (lyapunov-* headers)"| E[("Apache Kafka<br/>lyapunov.events")]
    W --> K[("worker_heartbeats")]
    K --> M["Metrics Updater"] --> N["node-exporter"] --> P["Prometheus"] --> G["Grafana"]
    E --> F["Kafka Inbox Consumer"]
    F --> G2[("consumer_inbox +<br/>consumer_processed_events")]
    F --> D[("consumer_dead_letters")]
    E -.-> V["Live ReliabilityVerifier"]
    C -.-> V
    H["ExperimentRunner<br/>(deterministic simulation)"] --> R["Experiment JSON reports"]
    HA["Health API :8080"] --> C
    HA --> E
```

## Services (Docker Compose)

| Service | Host port | Description |
| --- | --- | --- |
| `postgres` | 5432 | PostgreSQL 16; schema initialized from `docker/init.sql` |
| `kafka` | 9092 | Apache Kafka 3.7 (KRaft) |
| `api` | 127.0.0.1:8080 | Health/readiness API (`/api/v1/health`, `/api/v1/health/ready`) |
| `reliability-api` | 127.0.0.1:8081 | Event creation, dead-event listing, worker listing |
| `worker` | - | Outbox relay worker publishing to `lyapunov.events` |
| `consumer` | - | Kafka inbox consumer processing into PostgreSQL |
| `metrics-updater`, `node-exporter`, `prometheus`, `grafana` | 9100 / 9090 / 3000 | Worker metrics pipeline and dashboard |

See [docs/INFRASTRUCTURE.md](docs/INFRASTRUCTURE.md) for the full service and configuration table.

## How It Works

1. **Event creation:** `POST /api/v1/events` on the Reliability API (or `LyapunovCli events create`) inserts an event into `outbox_events` with the next per-aggregate sequence number and an `EVENT_ENQUEUED` history row in the same transaction.
2. **Claiming:** the relay worker claims pending events with `SELECT ... FOR UPDATE SKIP LOCKED`, a time-limited lease, and a fresh claim token.
3. **Publishing:** the worker publishes the event payload to Kafka with headers `lyapunov-event-id`, `lyapunov-event-type`, `lyapunov-aggregate-type`, `lyapunov-aggregate-id`, `lyapunov-sequence`, then marks the row `PUBLISHED` only if its claim is still current.
4. **Retries:** failed publications increment `retry_count` and are rescheduled with exponential backoff. After `LYAPUNOV_WORKER_MAX_RETRIES` the event becomes `DEAD` and blocks later sequence numbers for that aggregate until an operator retries or skips it.
5. **Consumption:** `KafkaInboxConsumerCli` reads record headers, inserts `(consumer_name, event_id)` into `consumer_inbox`, writes the projection to `consumer_processed_events` on the same JDBC connection, and commits the Kafka offset only after the database transaction commits. Duplicate deliveries are detected and skipped.
6. **Poison pills:** malformed records are dead-lettered immediately. Business failures increment a durable attempt counter in `consumer_dead_letters`; after `LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS` the offset is committed so the partition can continue.
7. **Schema:** `docker/init.sql` is the single source of truth. Services also apply it idempotently at startup (`SchemaBootstrap`), so existing Docker volumes pick up new tables without being recreated.
8. **Verification:** `ReliabilityVerifier` compares `outbox_events` against live Kafka headers and exits non-zero on missing, duplicate, unexpected, or out-of-order events. `ExperimentRunner` is a separate deterministic in-memory simulator.

## Fault Verification: Two Distinct Modes

| Mode | Class | What it does | Scope |
| --- | --- | --- | --- |
| **Live verification** | `com.lyapunov.verifier.ReliabilityVerifier` | Reads expected events from PostgreSQL `outbox_events`, consumes actual Kafka records, parses `lyapunov-*` headers, compares with `EventVerifier` | Requires running PostgreSQL + Kafka (or the Compose stack) |
| **Deterministic simulation** | `com.lyapunov.verifier.ExperimentRunner` | Generates a synthetic in-memory event stream, injects `DROP`, `DUPLICATE`, or `REORDER`, verifies the report, writes JSON | **Simulation only** — no Kafka or PostgreSQL involved |

The simulation tool is useful for validating the verifier and report pipeline, but it is not evidence that the live pipeline survived an infrastructure fault. Live verification reports only what is observable at check time. Neither mode injects broker crashes, container kills, or network partitions automatically.

## Technology Stack

| Category | Technologies |
| --- | --- |
| Language | Java 21 |
| Messaging | Apache Kafka 3.7 (`kafka-clients`) |
| Database | PostgreSQL 16, JDBC, HikariCP |
| HTTP | `com.sun.net.httpserver` (JDK built-in) |
| CLI | Picocli |
| Serialization | Jackson |
| Build | Maven Wrapper |
| Testing | JUnit 5, Testcontainers (PostgreSQL + Kafka) |
| Monitoring | Prometheus, node-exporter textfile collector, Grafana |

## Getting Started

### Prerequisites
- Java 21
- Docker Desktop (running)
- Git

### Start the stack

```bash
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
docker compose up --build -d
docker compose ps
```

The first build compiles the application inside Docker and may take a few minutes.

### Check health

```bash
curl http://localhost:8080/api/v1/health
curl http://localhost:8081/health
```

### Create an event and watch it flow

```bash
curl -X POST http://localhost:8081/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"aggregateType":"ORDER","aggregateId":"order-1","eventType":"ORDER_CREATED","payload":{"orderId":"order-1","amount":1250}}'
```

After the worker and consumer processes it:

```bash
# Outbox row should be PUBLISHED
docker compose exec -T postgres psql -U lyapunov -d lyapunov \
  -c "SELECT aggregate_id, sequence_number, status, retry_count FROM outbox_events ORDER BY created_at;"

# Consumer inbox and projection should contain the event
docker compose exec -T postgres psql -U lyapunov -d lyapunov \
  -c "SELECT consumer_name, event_id, event_type, aggregate_type, aggregate_id, sequence_number FROM consumer_processed_events;"
```

### Run the live verifier

The verifier uses the same application image and environment as the `consumer` service, but runs as a one-off process:

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  consumer
```

Exit code `0` means `RELIABLE : true`; `1` means missing, duplicate, unexpected, or out-of-order events were detected. Run it after the worker has drained the outbox.

### Run the deterministic simulation

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ExperimentRunner \
  consumer 42 DROP 10
```

This writes a JSON report under `reports/experiments` inside the container. For local runs, use the shaded CLI jar or `mvn` classpath as described in the docs.

### Build and test

Windows:

```powershell
.\mvnw.cmd clean verify
```

Linux/macOS:

```bash
./mvnw clean verify
```

Integration tests start real `postgres:16-alpine` and `apache/kafka:3.7.0` containers through Testcontainers, so Docker must be running. CI runs the same command on Java 21 (`.github/workflows/ci.yml`).

### Unified CLI

```powershell
.\mvnw.cmd -q -DskipTests package
java -jar target/lyapunov-0.1.0-SNAPSHOT-all.jar --help
```

Commands:

```text
lyapunov status
lyapunov workers list
lyapunov events create --aggregate-type ... --aggregate-id ... --event-type ... --payload ...
lyapunov events dead --limit 50 --offset 0
```

The CLI talks to the Reliability API (default `http://127.0.0.1:8081`, override with `--api-url` or `LYAPUNOV_API_URL`). `lyapunov --version` reports `LYAPUNOV 0.1.0-SNAPSHOT`, read from the Maven-filtered build version.

### Monitoring

- Prometheus: `http://127.0.0.1:9090`
- Grafana: `http://127.0.0.1:3000` (default development login `admin` / `admin`, override with `GRAFANA_PASSWORD`)
- Worker metrics textfile: written by `metrics-updater`, exposed by `node-exporter`

## Project Structure

```text
LYAPUNOV/
├── docker/
│   ├── grafana/                 # provisioned datasource + worker dashboard
│   ├── prometheus/              # scrape config + alert rules
│   ├── migrations/              # V006 worker heartbeats
│   └── init.sql                 # single-source schema (also packaged on classpath)
├── docs/                        # component, API, operations and development docs
├── reports/                     # committed example experiment reports
├── scripts/
│   ├── legacy/                  # historical batch overlay scripts (reference only)
│   ├── install-lyapunov.ps1
│   └── lyapunov.cmd
├── src/main/java/com/lyapunov/
│   ├── api/                     # ReliabilityApiServer (REST API)
│   ├── benchmark/               # database inbox load benchmark
│   ├── cli/                     # unified CLI + service entry points
│   ├── config/                  # environment helpers
│   ├── failure/                 # failure fingerprinting
│   ├── health/                  # health probes + Health API server
│   ├── inbox/                   # inbox consumer, processor and projection
│   ├── metrics/                 # Prometheus textfile formatter
│   ├── model/
│   ├── repository/              # outbox, history, heartbeat repositories
│   ├── schema/                  # SchemaBootstrap
│   ├── verifier/                # live verifier + simulation harness
│   └── worker/                  # relay worker + Kafka publisher
├── src/main/resources/
│   ├── db/migration/            # V007, V008 (mirror init.sql sections)
│   ├── logback.xml
│   └── lyapunov-version.properties
├── src/test/                    # unit + Testcontainers integration tests
├── docker-compose.yml
├── Dockerfile
└── pom.xml
```

## Documentation

- [Infrastructure & Compose services](docs/INFRASTRUCTURE.md)
- [REST API](docs/REST_API.md)
- [Consumer inbox, deduplication and dead letters](docs/CONSUMER_INBOX_IDEMPOTENCY.md)
- [Dead-letter queue operations](docs/DEAD_LETTER_OPERATIONS.md)
- [Health checks and readiness](docs/HEALTH_CHECKS_AND_READINESS.md)
- [Worker heartbeats](docs/WORKER_HEARTBEATS.md) and [automatic heartbeats](docs/AUTOMATIC_WORKER_HEARTBEATS.md)
- [Prometheus worker metrics](docs/PROMETHEUS_WORKER_METRICS.md)
- [Outbox status and observability](docs/OUTBOX_STATUS_AND_OBSERVABILITY.md)
- [Failure fingerprinting](docs/FAILURE_FINGERPRINTING.md)
- [Load testing and failure injection](docs/LOAD_TESTING_AND_FAILURE_INJECTION.md)
- [Development history](docs/DEVELOPMENT_LOG.md)

## Known Limitations

- The REST APIs are unauthenticated local-development interfaces and are bound to `127.0.0.1` in Compose. Do not expose them publicly.
- Kafka and PostgreSQL run as single-node containers; this is not a production HA deployment.
- `ExperimentRunner` is an in-memory simulation. The live verifier checks an observable snapshot and does not itself inject faults.
- The live verifier compares every `outbox_events` row with what is currently retained in Kafka. Events older than Kafka's retention window (7 days by default) or events whose Kafka volume was reset are reported as missing even though the outbox still records them as `PUBLISHED`. Run it against a freshly started stack, or compare a bounded window, when old history exists.
- `InboxLoadBenchmark` measures database inbox operations only, not end-to-end pipeline throughput.
- There is no operator CLI for replaying `consumer_dead_letters`; they are inspected directly in PostgreSQL.
- The project version is `0.1.0-SNAPSHOT`; it has not been through a release process.
