<p align="center"><img src="docs/assets/lyapunov-social.png" alt="LYAPUNOV" /></p>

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

![LYAPUNOV workbench Scenario Runner with one-click chaos presets](docs/assets/workbench-chaos-presets.png)

*The workbench Scenario Runner — one-click chaos presets (Broker Timeout, Duplicate Delivery, Worker Kill in Publish Window, Consumer Stall) against the real outbox/Kafka/inbox stack.*

Package-manager installs:

```bash
brew install bagichethan-decode/tap/lyapunov   # Homebrew (macOS/Linux)

# No source checkout? The release tarball demo is self-contained: it extracts its
# bundled playground compose (published GHCR image, loopback ports) and starts
# PostgreSQL + Kafka + API + worker + consumer, so events really flow end to end:
tar -xzf lyapunov-<version>-bin.tar.gz
cd lyapunov-<version>
./bin/lyapunov demo        # Windows: bin\lyapunov.cmd demo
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

Measured highlights from local Compose runs (full narratives and non-claims in [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md)):

| Experiment | Measured result |
| --- | --- |
| Worker hard-kill recovery | **95/95** abandoned claims reclaimed only after lease expiry (0 premature, 95/95 tokens rotated); **201** physical Kafka records → **200** business effects, 0 dead letters |
| Consumer inbox dedup | 4 deliveries (2 physical + offset-replay) → **1** business effect, 3 duplicate detections, 0 dead letters |
| Publish-window crash | Duplicate Kafka copy after crash-before-mark → **1** business effect, group committed past both copies |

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

Prerequisites: Java 21 (to build/run from source), Docker Desktop (running), and Git. Binary/source installs and environment variables: [docs/INSTALLATION.md](docs/INSTALLATION.md).

### Fastest path: one-command playground

From a source checkout, build the shaded jar and run `lyapunov demo` (alias `lyapunov up`). It starts `postgres`, `kafka`, `reliability-api`, `worker` and `consumer`, waits for health, and opens the workbench:

```bash
./mvnw -q -DskipTests package
java -jar "$(ls target/*-all.jar)" demo
```

```powershell
.\mvnw.cmd -q -DskipTests package
$jar = (Get-Item target\*-all.jar).FullName
java -jar $jar demo
```

Flags: `--no-open` (headless/CI), `--skip-up` (already running), `--compose-file`, `--timeout-seconds`. Manual alternative without a local build: `docker compose up --build -d` in a checkout (first build may take minutes); stop with `docker compose down`.

> **Local demo only:** ports bind to `127.0.0.1` with demo credentials and plaintext Kafka — do not expose this stack directly; see [docs/INFRASTRUCTURE.md](docs/INFRASTRUCTURE.md#localdemo-only-deployment-boundary).

### Verify and open the workbench

```bash
curl http://localhost:8080/api/v1/health
curl http://localhost:8081/health
```

Browse to `http://127.0.0.1:8081/` and click **Local demo** (or enter your API token) → **Connect**. The bundled React workbench (dashboard, composer, inspector, scenario runner with chaos presets, DLQ, metrics) needs no separate frontend service — see [docs/WORKBENCH.md](docs/WORKBENCH.md).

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

A `PASS` means the worker retried the application-level broker-failure hook, recovered, exited `70` on the injected crash, stayed queued while down, then drained — one observed copy per injected event in that run. `BROKER_OUTAGE` throws inside `KafkaEventPublisher`; it does **not** stop Kafka or the network. Reports land in `reports/evidence`; details: [docs/RELIABILITY_EVIDENCE.md](docs/RELIABILITY_EVIDENCE.md).

Run `com.lyapunov.evidence.PublishWindowEvidenceCli` to kill a relay after Kafka ack but before `PUBLISHED`: both copies are consumed and committed past, yet only one business effect lands. Details: [docs/RELIABILITY_EVIDENCE.md#run-the-publish-window-crash-experiment](docs/RELIABILITY_EVIDENCE.md#run-the-publish-window-crash-experiment).

### Run real consumer deduplication evidence

`ConsumerDeduplicationEvidenceCli` redelivers one event as a second physical Kafka record and replays both via consumer-group offset rewind across fresh consumer instances (plus a distinct-event control), using the unmodified `KafkaInboxConsumer` on a real broker and PostgreSQL.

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

Measured: **4 deliveries → 1 business effect** (3 duplicate detections, 0 dead letters; the distinct control event processed separately). `--cleanup` removes only this run's data; exit codes `0/1/2` = PASS/FAIL/invalid args. A correlation-scoped verifier intentionally flags the physical duplicate (`Duplicates: 1`) — copies ≠ effects. Full run: [docs/RELIABILITY_EVIDENCE.md#real-consumer-inbox-deduplication-experiment](docs/RELIABILITY_EVIDENCE.md#real-consumer-inbox-deduplication-experiment).

### Run worker crash and recovery evidence (hard OS process kill)

`WorkerCrashRecoveryEvidenceCli` hard-kills a real relay JVM mid-batch (`Process.destroyForcibly()`, no shutdown hook, nothing written to `chaos_commands`); a fresh relay JVM must wait for lease expiry, then reclaim with rotated claim tokens.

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

Measured (200 events, hard kill mid-batch, local Compose): **95/95** abandoned claims reclaimed only after lease expiry (0 premature, 95/95 `claim_token`s rotated); Kafka held **201 physical records → 200 business effects**, 0 dead letters. The verifier honestly flags the duplicate copy (`Duplicates: 1`, FAIL) while the harness verdict is PASS — the claim is at-least-once delivery + inbox deduplication, never zero copies.

Exit codes `0/1/2` = PASS/FAIL/invalid; `--cleanup` removes only this run's rows, offsets and topic. Recovery times are local measurements, not stability proofs. Full narrative: [docs/RELIABILITY_EVIDENCE.md#real-worker-crash-and-recovery-experiment](docs/RELIABILITY_EVIDENCE.md#real-worker-crash-and-recovery-experiment).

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

- **Local/demo only:** loopback-bound ports, demo token/password, plaintext Kafka; the API fails closed with no tokens configured. Hardened reference: [PRODUCTION_DEPLOYMENT](docs/PRODUCTION_DEPLOYMENT.md), [INFRASTRUCTURE](docs/INFRASTRUCTURE.md#localdemo-only-deployment-boundary), [REST_API auth](docs/REST_API.md#authentication-and-authorization).
- **Own-database only:** `POST /api/v1/events` is one PostgreSQL transaction in LYAPUNOV's DB — it cannot atomically write a separate business DB. See [INTEGRATING_YOUR_APPLICATION](docs/INTEGRATING_YOUR_APPLICATION.md) for the pattern and external-side-effect idempotency.
- **Single-node infra:** PostgreSQL and Kafka run as single containers — not production HA.
- **Simulation ≠ infrastructure:** `ExperimentRunner` is in-memory and the live verifier is a snapshot; real faults come from the evidence harnesses / `lyapunov chaos`.
- **Retention-scoped verification:** the verifier checks retained Kafka history only and returns `INCONCLUSIVE` on untrustworthy boundaries (compaction, expired-empty partitions, custom partitioners). Scope runs by correlation ID or `--since`. Details: [RELIABILITY_EVIDENCE](docs/RELIABILITY_EVIDENCE.md#retention-aware-live-verification).
- **Benchmark scope:** `InboxLoadBenchmark` measures DB inbox operations only; end-to-end evidence is `ReliabilityEvidenceCli`.
- **Fixed leases:** claim leases are not renewed mid-batch — a slow worker hits the claim-token fence and rows are reclaimed/republished after expiry (duplicates absorbed by the inbox). Hard-killed workers leave stale heartbeats; recovery keys off `lease_expires_at`.
- **DLQ operations:** authenticated API (`dlq:operator`) + unified CLI; standalone `ConsumerDeadLetterCli` remains. See [DEAD_LETTER_OPERATIONS](docs/DEAD_LETTER_OPERATIONS.md).
- **`dupcheck` limits:** one read-only snapshot, localhost brokers only, injects a real duplicate; early-offset-commit consumers can false-PASS. See [DUPCHECK limits](docs/DUPCHECK.md#limits).
- **Chaos safety:** bounded local/staging tests only — do not arm `WORKER_CRASH`/`CONSUMER_STALL` in production.
- **Version:** defined once in `pom.xml`, mirrored in `frontend/package.json`; releases via [release.yml](.github/workflows/release.yml).

