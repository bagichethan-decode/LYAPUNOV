# LYAPUNOV
### Distributed Event Reliability & Fault Verification Platform

A Java 21 / PostgreSQL / Apache Kafka reliability engineering and demonstration platform that implements the transactional outbox pattern end to end: events are written to PostgreSQL, relayed to Kafka by a lease-fenced worker, and consumed into an idempotent PostgreSQL inbox with bounded poison-pill handling.

> **Scope:** LYAPUNOV is a local/demo reliability testing and learning platform, not a production-ready event platform or a drop-in atomic enqueue API for an arbitrary separate business database. See [Integrating your application](docs/INTEGRATING_YOUR_APPLICATION.md) for the exact integration boundary and a runnable single-transaction sample, and [Hardened deployment reference](docs/PRODUCTION_DEPLOYMENT.md) for TLS/SASL, replication, backups, secret management, network policies and rolling deployments.

![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.7-black?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![Maven](https://img.shields.io/badge/Maven-Build-C71A36?logo=apachemaven)

## Quickstart

```bash
# Run the interactive crash-test lab locally (PostgreSQL + Kafka + workbench in your browser)
lyapunov demo

# Or run headless reliability checks in CI/CD (stack already running, API token configured)
lyapunov verify -f examples/lyapunov-suite.yaml
```

Package-manager installs:

```bash
brew install bagichethan-decode/tap/lyapunov   # Homebrew (macOS/Linux)
docker run --rm -p 127.0.0.1:8081:8081 \
  -e LYAPUNOV_API_HOST=0.0.0.0 \
  -e LYAPUNOV_JDBC_URL=jdbc:postgresql://host.docker.internal:5432/lyapunov \
  -e LYAPUNOV_DB_USER=lyapunov -e LYAPUNOV_DB_PASSWORD=password \
  -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 \
  ghcr.io/bagichethan-decode/lyapunov:latest
```

Real output from a local run (31 Dec 2026) — playground startup, the publish-window worker-kill preset recovering via lease expiry, and a headless suite check:

```text
$ lyapunov demo --no-open
Starting LYAPUNOV playground with: docker compose -f .../docker-compose.yml up -d postgres kafka reliability-api worker consumer
LYAPUNOV playground ready: http://127.0.0.1:8081/

Preset: worker kill after publish: verdict=PASS failed=[] enqueued=3 published=3 durationMs=31146
$ lyapunov verify -f examples/lyapunov-suite.yaml
... "verdict" : "PASS" ...
verify: PASS
```

---

## Overview

In distributed systems, events can be lost, delivered more than once, processed out of order, or blocked by a failure. LYAPUNOV addresses these problems with:

- **Transactional outbox** in PostgreSQL (`outbox_events`) with per-aggregate sequence allocation
- **Lease-based relay worker** with claim-token fencing, retry backoff, DEAD-letter escalation, and worker heartbeats
- **Kafka publishing** with delivery metadata in record headers
- **Idempotent consumer** using a PostgreSQL inbox (`consumer_inbox`) and a projection (`consumer_processed_events`)
- **Bounded poison-pill handling** with durable attempt counts in `consumer_dead_letters`
- **Three verification modes plus publish-window evidence**: live Kafka verification, a deterministic in-memory fault simulator, real-process recovery evidence, and publish-window crash/deduplication evidence
- **Cross-process fault injection** through a durable PostgreSQL control channel, including real worker process crashes
- **Real-process recovery evidence** that launches, fails, restarts and verifies an actual worker process
- **Observability** through worker heartbeats, retry/DLQ/latency/recovery metrics, Prometheus alerts and provisioned Grafana dashboards

**Delivery model:** at-least-once delivery with consumer-side database deduplication. This provides effectively-once database processing per `(consumer_name, event_id)`; it does not guarantee exactly-once execution of arbitrary external side effects.

**Integration boundary:** `POST /api/v1/events` stores an event in LYAPUNOV's own PostgreSQL database in its own transaction; it cannot atomically include a write to your application's separate database. For a real "save business data + enqueue event" transaction, your application and LYAPUNOV's outbox tables must share one PostgreSQL database and one JDBC transaction (`OutboxRepository.enqueue(connection, ...)`). See [docs/INTEGRATING_YOUR_APPLICATION.md](docs/INTEGRATING_YOUR_APPLICATION.md).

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
    CQ[("chaos_commands")] --> W
    CQ --> F
    X["ReliabilityEvidenceCli"] -->|"launches / kills / restarts"| W
    X --> CQ
    X --> ER["JSON + Markdown evidence"]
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
| `postgres` | 5432 | PostgreSQL 16; schema managed by Flyway migrations on service startup |
| `kafka` | 9092 | Apache Kafka 3.7 (KRaft) |
| `api` | 127.0.0.1:8080 | Health/readiness API (`/api/v1/health`, `/api/v1/health/ready`) |
| `reliability-api` | 127.0.0.1:8081 | Authenticated Reliability API + bundled developer workbench UI at `/` |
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
7. **Schema:** versioned Flyway migrations (`V001`–`V013` in `src/main/resources/db/migration/`) are the single source of truth. Services apply pending migrations at startup (`SchemaBootstrap` → `SchemaMigrationRunner`) under an advisory lock and verify schema drift; see [MIGRATIONS.md](docs/MIGRATIONS.md).
8. **Verification:** `ReliabilityVerifier` compares `outbox_events` against live Kafka headers over **retained Kafka history** (rows provably outside Kafka's per-partition retention frontier are counted separately as `Outside Kafka retention`, not `Missing`) and exits non-zero on missing, duplicate, unexpected, or out-of-order events, and when a retention boundary is inconclusive. `ExperimentRunner` is a separate deterministic in-memory simulator.

## Fault Verification and Evidence Harnesses

| Mode | Class | What it does | Scope |
| --- | --- | --- | --- |
| **Live verification** | `com.lyapunov.verifier.ReliabilityVerifier` | Reads expected events from PostgreSQL `outbox_events` with per-partition retention scoping, consumes retained Kafka records, parses `lyapunov-*` headers, compares with `EventVerifier` | Requires running PostgreSQL + Kafka (or the Compose stack) |
| **Deterministic simulation** | `com.lyapunov.verifier.ExperimentRunner` | Generates a synthetic in-memory event stream, injects `DROP`, `DUPLICATE`, or `REORDER`, verifies the report, writes JSON | **Simulation only** — no Kafka or PostgreSQL involved |
| **Real-process evidence** | `com.lyapunov.evidence.ReliabilityEvidenceCli` | Launches the actual worker OS process, injects an application-level broker-failure simulation and a worker crash through PostgreSQL, observes retries/recovery, restarts the process and verifies Kafka | Requires running PostgreSQL + Kafka and a packaged jar |
| **Publish-window evidence** | `com.lyapunov.evidence.PublishWindowEvidenceCli` | Crashes a real relay after Kafka acknowledgement but before PostgreSQL publication, waits for the consumer group to commit both copies, then asserts one business effect | Requires running PostgreSQL + Kafka and a packaged jar |
| **Consumer inbox deduplication evidence** | `com.lyapunov.evidence.ConsumerDeduplicationEvidenceCli` | Redelivers one event physically and via consumer-group offset rewind across fresh `KafkaInboxConsumer` instances, plus a distinct-event control, proving transactional inbox deduplication | Requires running PostgreSQL + Kafka; `--cleanup` removes only that run's data |
| **Worker crash and recovery evidence** | `com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli` | Hard-kills a real relay JVM mid-batch (`Process.destroyForcibly()`, no `chaos_commands`), proves lease-expiry reclaim with claim-token rotation by a fresh relay JVM and one business effect per event at the consumer | Requires running PostgreSQL + Kafka and a packaged jar; `--cleanup` removes only that run's data |

The simulation validates verifier logic but is not infrastructure evidence. Live verification reports only what is observable at check time. `ReliabilityEvidenceCli` and `PublishWindowEvidenceCli` use real worker OS processes and durable PostgreSQL fault commands: an application-level `ChaosException` hook makes publishing fail inside the worker **without stopping Kafka or breaking the network**, and `WORKER_CRASH` makes the worker process exit with code `70` before a new process drains the queued events. `WorkerCrashRecoveryEvidenceCli` instead uses a real OS hard kill (`Process.destroyForcibly()`, no JVM shutdown hook and no `chaos_commands`) so abandoned leases must expire before a fresh relay JVM reclaims them, and `ConsumerDeduplicationEvidenceCli` injects no fault (controlled redelivery and offset rewind only). Delivery is **at-least-once Kafka delivery with transactional consumer inbox deduplication**, never claimed as exactly-once Kafka delivery. See [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md).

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

For binary installation, source installation and environment variables, see [docs/INSTALLATION.md](docs/INSTALLATION.md).

### Start the stack

```bash
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
docker compose up --build -d
docker compose ps
```

The first build compiles the application inside Docker and may take a few minutes.

> **Local demo only:** PostgreSQL and Kafka host ports are bound to `127.0.0.1`, use a default development password and plaintext Kafka listeners. Beyond local development, supply secrets and configure TLS/SASL in an environment-specific deployment; do not expose this stack directly.

### One-command playground

From a source checkout (Docker must be running), build the shaded jar and run `lyapunov demo` (alias `lyapunov up`). It starts the playground services (`postgres`, `kafka`, `reliability-api`, `worker`, `consumer`), waits for the API health endpoint, and opens the workbench in your browser:

```bash
./mvnw -q -DskipTests package
java -jar "$(ls target/*-all.jar)" demo
```

```powershell
.\mvnw.cmd -q -DskipTests package
$jar = (Get-Item target\*-all.jar).FullName
java -jar $jar demo
```

Useful flags: `--no-open` (headless/CI: print the URL without opening a browser), `--skip-up` (stack already running; only wait and open), `--compose-file <path>`, and `--timeout-seconds <n>`. Stop the playground with `docker compose down`. The manual `docker compose up --build -d` flow above remains supported.

### Check health

```bash
curl http://localhost:8080/api/v1/health
curl http://localhost:8081/health
```

### Open the developer workbench

Browse to `http://127.0.0.1:8081/` and click **Local demo** (or enter your configured API token), then **Connect**. The React + TypeScript workbench provides a dashboard, event composer with JSON payload editing, principal-scoped event collections, an event lifecycle inspector, declarative scenario execution on the existing chaos engine, dead-letter operations and live metrics. Built static assets are bundled in the shaded JAR and Docker image, so no separate frontend service is required. See [docs/WORKBENCH.md](docs/WORKBENCH.md).

### Create an event and watch it flow

```bash
curl -X POST http://localhost:8081/api/v1/events \
  -H "Authorization: Bearer local-demo-token" \
  -H "Idempotency-Key: order-1-created" \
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

### Integrate your own application (end-to-end sample)

The curl example above injects a standalone test event; it is **not** an atomic "save my order and enqueue its event" integration. For that, use the same PostgreSQL transaction for your business row and the outbox row:

```bash
./mvnw -q -DskipTests package
export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'

JAR=$(ls target/*-all.jar)
java -cp "$JAR" com.lyapunov.sample.SampleOrderCli init
java -cp "$JAR" com.lyapunov.sample.SampleOrderCli demo-atomicity
java -cp "$JAR" com.lyapunov.sample.SampleOrderCli create order-sample-1 1250
```

`demo-atomicity` proves one committed order/outbox pair and one rolled-back failure leave no partial rows. `create` writes `sample_orders` and `outbox_events` in one transaction; the relay and inbox consumer then carry it through Kafka to `consumer_processed_events`. Full explanation, code, and separate-database guidance are in [docs/INTEGRATING_YOUR_APPLICATION.md](docs/INTEGRATING_YOUR_APPLICATION.md).

### Run the live verifier

The verifier uses the same application image and environment as the `consumer` service, but runs as a one-off process:

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  consumer
```

The verifier scopes expected PostgreSQL rows to **retained Kafka history only**: each partition is read from its real `beginningOffset` to its captured `endOffset`, and its retention frontier is derived per partition from the minimum retained Kafka record timestamp (with a configurable clock-skew allowance). Only unobserved `PUBLISHED` rows whose latest confirmed publish (`EVENT_PUBLISHED` history timestamp, not `created_at`) is provably older than their own partition's frontier are counted in `Outside Kafka retention`. Unobserved `PENDING`/`CLAIMED`/`DEAD` rows and rows published inside the retained window still count as `Missing`. If a trustworthy boundary cannot be established (for example a fully expired empty partition with `beginOffset > 0`, negative/missing Kafka timestamps, or `cleanup.policy` containing `compact`), the verdict is `INCONCLUSIVE` rather than a false `PASS`.

Exit codes: `0` only when reliable (`Verdict : PASS`, `RELIABLE : true`); `1` for `FAIL` or `INCONCLUSIVE` (also unmatched correlation ID or failed Kafka/DB read during verification); `2` for invalid CLI arguments or invalid/missing environment configuration. Run it after the worker has drained the outbox. The verifier always reads the topic to its end offsets and returns `INCONCLUSIVE` (exit `1`) if it cannot finish reading within `LYAPUNOV_VERIFIER_TIMEOUT_SECONDS` (default `30`).

By default it compares the whole `outbox_events` table against the configured topic (`Scope : whole table` after the report block). Evidence harnesses and other runs write their own generated Kafka topics while sharing the same database, so those rows are published inside the retained time window on *other* topics and correctly appear as `Missing` (not `Outside Kafka retention`) when checking `lyapunov.events`. To verify one run, set `LYAPUNOV_VERIFIER_CORRELATION_ID` to compare only outbox rows with that `correlation_id` against Kafka records carrying the matching `lyapunov-correlation-id` header:

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  -e LYAPUNOV_VERIFIER_CORRELATION_ID=<correlation-id> \
  consumer
```

A scoped check fails (exit `1`, `Verdict : INCONCLUSIVE`) when no outbox rows match the ID, and still counts `PENDING` and `DEAD` rows as missing. Physical retention timestamps are always computed across all retained records on a partition, never just one correlation's records.

To supply an explicit publish-time cutoff instead of deriving one from Kafka timestamps, pass `--since <ISO-8601>` (or `LYAPUNOV_VERIFIER_SINCE=<ISO-8601>`; `--since` takes precedence):

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  -e LYAPUNOV_VERIFIER_CORRELATION_ID=<correlation-id> \
  consumer --since 2026-12-28T00:00:00Z
```

With `--since`, unobserved `PUBLISHED` rows with `last_published_at < since` count as outside the requested window and Kafka timestamp/compaction checks are bypassed. Clock-skew margin for automatic Kafka-derived boundaries defaults to `60` seconds and can be tuned with `LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS` (non-negative decimal seconds); rows published within that margin of a partition's oldest retained timestamp are conservatively kept in scope (`Missing` if absent). Full rules, timestamp inequalities, limits, and real measured reports are in [docs/RELIABILITY_EVIDENCE.md#retention-aware-live-verification](docs/RELIABILITY_EVIDENCE.md#retention-aware-live-verification).

### Run the deterministic simulation

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ExperimentRunner \
  consumer 42 DROP 10
```

This writes a JSON report under `reports/experiments` inside the container. For local runs, use the shaded CLI jar or `mvn` classpath as described in the docs.

### Run real-process failure and recovery evidence

Build the jar, start PostgreSQL and Kafka, and stop the long-lived Compose worker/consumer so the harness owns the process under test:

```bash
./mvnw -DskipTests package
docker compose up -d postgres kafka
docker compose stop worker consumer

export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'

JAR=$(ls target/*-all.jar)
java -cp "$JAR" \
  com.lyapunov.evidence.ReliabilityEvidenceCli \
  --report-dir reports/evidence
```

A `PASS` verdict means the worker was observed before the fault, retried an application-level broker-failure simulation, recovered, exited with code `70` on an injected crash, stayed queued while down, drained after restart, and produced one observed copy of each injected event in that run. The `BROKER_OUTAGE` fault throws inside `KafkaEventPublisher` and does **not** stop Kafka, isolate the network, or simulate a real broker outage. Delivery is still **at-least-once** with transactional inbox deduplication; one observed copy in a run is not a general exactly-once Kafka guarantee. Reports are written to `reports/evidence`. Details are in [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md).

Run `com.lyapunov.evidence.PublishWindowEvidenceCli` for the publish-window crash experiment: it kills a real relay after Kafka acknowledgement but before PostgreSQL marks the event `PUBLISHED`, waits for the consumer group to commit past both Kafka copies, then proves duplicate delivery produces only one business effect through the transactional inbox.

### Run real consumer deduplication evidence

`ConsumerDeduplicationEvidenceCli` exercises the unmodified `KafkaInboxConsumer` (with the real `JdbcInboxProcessor` and `JdbcKafkaInboxWork` behind a pass-through counting work decorator) on a real broker and PostgreSQL. It publishes one uniquely identified event through the real `OutboxRelayWorker`, processes it, delivers the identical event again as a second physical Kafka record, rewinds the consumer group offset to replay both records with fresh consumer instances, and finishes with a distinct-event negative control.

```bash
# On shared local Compose, pause the long-lived worker so it cannot claim the experiment's outbox rows
docker pause lyapunov-worker
JAR=$(ls target/*-all.jar)
LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov' \
LYAPUNOV_DB_USER='lyapunov' \
LYAPUNOV_DB_PASSWORD='password' \
KAFKA_BOOTSTRAP_SERVERS='localhost:9092' \
java -cp "$JAR" \
  com.lyapunov.evidence.ConsumerDeduplicationEvidenceCli \
  --report-dir reports/evidence \
  --report-name consumer-inbox-dedup \
  --cleanup
docker unpause lyapunov-worker
```

Measured on local Compose (2026-12-29): 4 target deliveries consumed and offset-committed (2 physical Kafka records plus group-offset replay) produced **3 duplicate detections, 1 business-work execution, 1 `consumer_inbox` row and 1 `consumer_processed_events` effect**, 0 dead letters, and 1 separate business effect for the distinct control event. `--cleanup` removes only that run's `consumer_name` rows, outbox IDs, group offsets and auto-generated topic afterwards. Exit codes: `0` all steps PASS, `1` failure, `2` invalid arguments (checked before touching DB/Kafka). Note that a correlation-scoped `ReliabilityVerifier` run against this topic intentionally reports `Duplicates: 1` (`FAIL`) because the topic physically holds two copies — physical copies and business effects are different things. See [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md#real-consumer-inbox-deduplication-experiment).

### Run worker crash and recovery evidence (hard OS process kill)

`WorkerCrashRecoveryEvidenceCli` (Phase 3) launches real, unmodified `OutboxRelayWorkerCli` and `KafkaInboxConsumerCli` child JVMs against real PostgreSQL and Kafka, hard-kills worker A mid-batch with `Process.destroyForcibly()` while many claimed outbox leases are still unexpired, and then starts a fresh worker B child JVM. It proves recovery through PostgreSQL lease expiry and `claim_token` rotation (not `retry_count`, which lease reclaim does not bump), and proves transactional inbox deduplication by comparing physical Kafka record counts against committed business effects. It writes nothing to `chaos_commands`.

```bash
# Build the shaded jar first: ./mvnw -DskipTests package
# On shared local Compose, pause the long-lived worker so it cannot claim this run's outbox rows
trap 'docker unpause lyapunov-worker' EXIT
docker pause lyapunov-worker

JAR=$(ls target/*-all.jar)
LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov' \
LYAPUNOV_DB_USER='lyapunov' \
LYAPUNOV_DB_PASSWORD='password' \
KAFKA_BOOTSTRAP_SERVERS='localhost:9092' \
java -cp "$JAR" \
  com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli \
  --report-dir reports/evidence \
  --report-name worker-crash-recovery \
  --cleanup
```

Measured on local Compose (2026-12-29 UTC, Windows host, 200 events on a 3-partition per-run topic, `worker-batch-size=100`, `lease-seconds=5`, `--cleanup`):

- **Hard kill during live claims:** worker A had claimed 100 rows; at the kill trigger `publishedBeforeKill = 5` and `abandonedClaimedAtKill = 95`, all 95 still `CLAIMED` by A with unexpired leases (`minLeaseRemainingAtKillMillis = 3514`). After `destroyForcibly()` A was not alive and exited non-zero (`workerAExitCode = 1` on Windows `TerminateProcess`; `137` on Linux SIGKILL). Because no JVM shutdown hook ran, A's `worker_heartbeats` row stayed `RUNNING` with an unchanged `last_seen_at` (`workerAHeartbeatFrozenAfterKill = true`), and worker B ran in a separate JVM with a different `instance_id`.
- **Lease-gated recovery:** worker B reclaimed **95/95** abandoned rows only after lease expiry (`abandonedReclaimedByWorkerB = 95`), rotated **95/95** `claim_token`s (read from append-only `event_history` `details->>'claimToken'`, since `markPublished` nulls `outbox_events.claim_token`), with **0 premature reclaims** (`prematureReclaimCount = 0`, 100 ms transaction-timestamp tolerance) and **0** reclaims of the 5 already-`PUBLISHED` rows. Kill → first reclaim observed was `7070` ms and kill → all 200 `PUBLISHED` was `12316` ms. Both latencies are dominated by remaining lease time plus fresh child JVM startup/Flyway validation, not a hot-standby bound. Outbox ended `200 PUBLISHED / 0 PENDING / 0 CLAIMED` with `200` `EVENT_PUBLISHED` history rows.
- **Real at-least-once duplicate absorbed by the inbox:** consumer log shows worker A had already delivered **6** Kafka records before dying while only 5 were marked `PUBLISHED` — one event died inside the publish-to-`markPublished` window. Worker B legitimately republished that event after lease reclaim, so Kafka physically held **201 records for 200 distinct event IDs** (`extraPhysicalKafkaCopies = 1`). The consumer consumed and offset-committed all **201** records and still produced **200** `consumer_inbox` rows (all processed), **200** `consumer_processed_events` business-effect rows, **0** dead letters, and 3/3 partitions caught up.
- **Honest verifier cross-check:** Phase 1 `ReliabilityVerifier` on the same correlation ID reported `Expected: 200`, `Missing: 0`, `Duplicates: 1`, `RELIABLE: false`, exit code `1` (`verifierRawVerdict = FAIL`) because two physical Kafka records exist for one event. The harness report verdict is still `PASS` because its claim is **at-least-once delivery + transactional inbox deduplication**, never zero physical Kafka copies. (`extraPhysicalKafkaCopies` can be `0` on runs where the kill lands outside that window.)

Exit codes: `0` PASS, `1` FAIL, `2` invalid arguments/missing infra config (CLI options and cross-field ranges are checked before `--help`; plain `--help` exits `0` without touching infra). `--cleanup` defaults to `false` and removes only this run's rows, consumer group offsets and auto-created topic. All recovery times above are local wall-clock measurements, not formal stability proofs. See [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md#real-worker-crash-and-recovery-experiment).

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
$jar = (Get-Item target\*-all.jar).FullName
java -jar $jar --help
```

Commands:

```text
lyapunov demo
lyapunov status
lyapunov workers list
lyapunov events create --aggregate-type ... --aggregate-id ... --event-type ... --payload ...
lyapunov events dead --limit 50 --offset 0
lyapunov consumer-dead-letters list --status OPEN --limit 50 --offset 0
lyapunov consumer-dead-letters show 42
lyapunov consumer-dead-letters replay 42 --reason "fix deployed"
lyapunov consumer-dead-letters skip 42 --reason "invalid payload"
lyapunov chaos status
lyapunov chaos arm BROKER_OUTAGE 5000 --by local-operator
lyapunov chaos clear
lyapunov verify -f lyapunov-suite.yaml
lyapunov dupcheck --topic lyapunov.events --partition 0 --offset 12 --group lyapunov-consumer --jdbc-url ... --db-user ... --query "SELECT ..."
```

`lyapunov status` through `lyapunov chaos` talk to the authenticated Reliability API (default `http://127.0.0.1:8081`, override with `--api-url` or `LYAPUNOV_API_URL`, and pass `--api-token` or `LYAPUNOV_API_TOKEN`; Compose defaults to `local-demo-token`). `lyapunov dupcheck` works directly against local Kafka and PostgreSQL instead of the REST API; see [docs/DUPCHECK.md](docs/DUPCHECK.md). `lyapunov --version` reports `LYAPUNOV <version>`, read from the Maven-filtered build version in `pom.xml`.

### Monitoring

- Prometheus: `http://127.0.0.1:9090` (`/api/v1/alerts` includes LYAPUNOV reliability alerts)
- Grafana: `http://127.0.0.1:3000` (default development login `admin` / `admin`, override with `GRAFANA_PASSWORD`)
- Worker metrics textfile: `lyapunov-workers.prom`, written by `metrics-updater` and exposed by `node-exporter`
- Reliability metrics textfile: `lyapunov-reliability.prom`, covering retries, DLQ counts, latency and recovery candidates
- Dashboards: `LYAPUNOV Worker Metrics` and `LYAPUNOV Reliability: Retry, DLQ, Latency and Recovery`

## Project Structure

```text
LYAPUNOV/
├── docker/
│   ├── grafana/                 # provisioned datasource + worker/reliability dashboards
│   ├── prometheus/              # scrape config + alert rules
├── docs/                        # component, API, operations and development docs
├── reports/
│   ├── evidence/                # committed real-process and benchmark evidence
│   └── experiments/             # committed deterministic simulation reports
├── scripts/
│   ├── legacy/                  # historical batch overlay scripts (reference only)
│   ├── install-lyapunov.ps1
│   ├── install-lyapunov.sh
│   ├── lyapunov
│   └── lyapunov.cmd
├── src/main/java/com/lyapunov/
│   ├── api/                     # ReliabilityApiServer (REST API)
│   ├── benchmark/               # database inbox load benchmark
│   ├── chaos/                   # fault model, controller and DB control channel
│   ├── cli/                     # unified CLI + service entry points
│   ├── config/                  # environment helpers
│   ├── evidence/                # real-process evidence harness and reports
│   ├── failure/                 # failure fingerprinting
│   ├── health/                  # health probes + Health API server
│   ├── inbox/                   # inbox consumer, processor and projection
│   ├── metrics/                 # Prometheus textfile formatter
│   ├── model/
│   ├── repository/              # outbox, history, heartbeat repositories
│   ├── sample/                  # Single-transaction application integration example
│   ├── schema/                  # Flyway migration runner, drift checker and CLI
│   ├── verifier/                # live verifier + simulation harness
│   └── worker/                  # relay worker + Kafka publisher
├── src/main/resources/
│   ├── db/migration/            # V001–V013 Flyway migrations
│   ├── db/rollback/             # U001–U013 reviewed down scripts
│   ├── logback.xml
│   └── lyapunov-version.properties
├── src/test/                    # unit + Testcontainers integration tests
├── src/assembly/                # zip/tar.gz distribution descriptor
├── src/main/dist/bin/           # POSIX + Windows distribution launchers
├── docker-compose.yml
├── Dockerfile
└── pom.xml
```

## Documentation

- [Documentation index](docs/README.md)
- [Installation](docs/INSTALLATION.md) and [release/packaging](docs/RELEASE_AND_PACKAGING.md)
- [Infrastructure & Compose services](docs/INFRASTRUCTURE.md)
- [Integrating your application](docs/INTEGRATING_YOUR_APPLICATION.md) — transaction boundary and end-to-end sample
- [REST API](docs/REST_API.md)
- [Distributed tracing and correlation IDs](docs/DISTRIBUTED_TRACING.md)
- [Consumer inbox, deduplication and dead letters](docs/CONSUMER_INBOX_IDEMPOTENCY.md)
- [Single-record idempotency check (`lyapunov dupcheck`)](docs/DUPCHECK.md)
- [Dead-letter queue operations](docs/DEAD_LETTER_OPERATIONS.md)
- [Health checks and readiness](docs/HEALTH_CHECKS_AND_READINESS.md)
- [Worker heartbeats](docs/WORKER_HEARTBEATS.md) and [automatic heartbeats](docs/AUTOMATIC_WORKER_HEARTBEATS.md)
- [Prometheus worker metrics](docs/PROMETHEUS_WORKER_METRICS.md)
- [Outbox status and observability](docs/OUTBOX_STATUS_AND_OBSERVABILITY.md)
- [Failure fingerprinting](docs/FAILURE_FINGERPRINTING.md)
- [Reliability evidence and fault injection](docs/RELIABILITY_EVIDENCE.md)
- [Load testing and failure injection](docs/LOAD_TESTING_AND_FAILURE_INJECTION.md)
- [Development history](docs/DEVELOPMENT_LOG.md)

## Known Limitations

- **Local/demo-only deployment:** the default Compose stack binds all host ports to `127.0.0.1` with a documented demo token and development database password, and Kafka uses plaintext listeners. The Reliability REST API fails closed when no tokens are configured. Replicated durable infrastructure, TLS/SASL, secret management, backups/restore, network policies and health-based rolling deployments are documented as a reference in [docs/PRODUCTION_DEPLOYMENT.md](docs/PRODUCTION_DEPLOYMENT.md); see [docs/INFRASTRUCTURE.md](docs/INFRASTRUCTURE.md#localdemo-only-deployment-boundary) and [docs/REST_API.md](docs/REST_API.md#authentication-and-authorization).
- `POST /api/v1/events` writes only to LYAPUNOV's PostgreSQL database in its own transaction; it cannot atomically include a write to a separate business database. See [docs/INTEGRATING_YOUR_APPLICATION.md](docs/INTEGRATING_YOUR_APPLICATION.md) for the single-transaction integration pattern, its limits, and required idempotency patterns for external side effects (HTTP, email, payments).
- Kafka and PostgreSQL run as single-node containers; this is not a production HA deployment.
- `ExperimentRunner` is an in-memory simulation and the live verifier checks an observable snapshot. Real faults are injected by `ReliabilityEvidenceCli` / `lyapunov chaos`, not by those two tools.
- The live verifier is retention-aware over Kafka's currently retained history (`Verification scope : Retained Kafka history only`), not over deleted log prefixes or a reset Kafka volume. It infers retention boundaries from record timestamps and `aggregateType:aggregateId` key hashing (the default `DefaultPartitioner` murmur2 rule); if a custom `partitioner.class` or mid-window partition-count change altered historical partition placement, or if a boundary is untrustworthy (fully expired empty partition with `beginOffset > 0`, invalid/future timestamps, `cleanup.policy` containing `compact`), it returns `INCONCLUSIVE` rather than guessing. Whole-table mode on a shared database still flags events published to other per-run topics as `Missing`; scope isolated runs with `LYAPUNOV_VERIFIER_CORRELATION_ID` or `--since`. See [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md#retention-aware-live-verification).
- `InboxLoadBenchmark` measures database inbox operations only, not end-to-end pipeline throughput. Real-process evidence is measured separately by `ReliabilityEvidenceCli`.
- Outbox claim leases are fixed at claim time and are **not renewed** while a claimed batch publishes (worker heartbeats run on a separate timer and do not extend leases). If a live worker publishes a batch more slowly than `LYAPUNOV_WORKER_LEASE_SECONDS`, later `markPublished` calls fail their lease/claim-token fence (`staleClaimCount` increments) and other workers can reclaim and republish those rows after expiry — at-least-once duplicates that consumer inbox deduplication absorbs, not a duplicate-free Kafka log. Also, a hard-killed worker (`SIGKILL` / `Process.destroyForcibly()`) never runs its shutdown hook, so its `worker_heartbeats` row stays `RUNNING` with a stale `last_seen_at`; health checks use heartbeat age (`LYAPUNOV_HEARTBEAT_STALE_SECONDS`, default 60), while outbox recovery itself depends solely on `outbox_events.lease_expires_at`.
- Consumer dead-letter inspection, replay and skip are available through the authenticated REST API (`dlq:operator`) and the unified `lyapunov consumer-dead-letters` CLI; `ConsumerDeadLetterCli` remains a standalone local tool. See [docs/DEAD_LETTER_OPERATIONS.md](docs/DEAD_LETTER_OPERATIONS.md).
- `lyapunov dupcheck` checks only the state visible to one read-only `SELECT`, supports localhost brokers only, and injects a real duplicate Kafka record. A consumer that commits offsets before completing its work can yield a false `PASS`; see [docs/DUPCHECK.md](docs/DUPCHECK.md#limits).
- Chaos faults are bounded operational tests for local/staging environments. Do not arm `WORKER_CRASH` or `CONSUMER_STALL` against production services.
- The project version is defined once in `pom.xml` and mirrored in `frontend/package.json`; tagged releases are handled by [.github/workflows/release.yml](.github/workflows/release.yml).
