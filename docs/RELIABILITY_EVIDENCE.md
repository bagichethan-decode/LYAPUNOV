# Reliability evidence and fault injection

LYAPUNOV has three distinct verification modes plus a publish-window evidence harness. They answer different questions and must not be confused.

| Mode | Entry point | What it proves |
| --- | --- | --- |
| **Live verifier** | `com.lyapunov.verifier.ReliabilityVerifier` | PostgreSQL outbox rows match Kafka headers at check time |
| **Deterministic simulation** | `com.lyapunov.verifier.ExperimentRunner` | The verifier/report logic detects DROP, DUPLICATE and REORDER faults in memory |
| **Real-process evidence** | `com.lyapunov.evidence.ReliabilityEvidenceCli` | An actual worker OS process fails, retries, recovers, is killed, and is restarted successfully |
| **Publish-window evidence** | `com.lyapunov.evidence.PublishWindowEvidenceCli` | A real relay dies after Kafka acknowledgement but before PostgreSQL publication, then duplicate delivery is shown to produce one business effect |

The last two modes are real-process evidence. They launch `OutboxRelayWorkerCli` and, for the publish-window scenario, `KafkaInboxConsumerCli` with `ProcessBuilder`, inject faults through PostgreSQL `chaos_commands`, observe durable state in PostgreSQL, verify Kafka with fresh consumer groups, and write JSON/Markdown evidence.

Because the evidence harnesses share `outbox_events` but publish to unique generated Kafka topics, check a specific run with `LYAPUNOV_VERIFIER_CORRELATION_ID=<id>` on `ReliabilityVerifier`. That scopes both the outbox query and the Kafka `lyapunov-correlation-id` header to one ID, fails if no outbox rows match, and still counts `PENDING` and `DEAD` rows as missing. Unset keeps the default whole-table scope (`Scope : whole table`). Both modes read the topic to its end offsets.

---

## Prerequisites

```bash
./mvnw -DskipTests package
docker compose up -d postgres kafka
```

For an uncontaminated run, stop the long-lived Compose worker and consumer. The harness starts its own worker process and uses its own unique Kafka topic:

```bash
docker compose stop worker consumer
```

Set the database and Kafka environment:

```bash
export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
```

PowerShell:

```powershell
$env:LYAPUNOV_JDBC_URL = 'jdbc:postgresql://localhost:5432/lyapunov'
$env:LYAPUNOV_DB_USER = 'lyapunov'
$env:LYAPUNOV_DB_PASSWORD = 'password'
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
```

---

## Run the evidence harness

```bash
java -cp target/lyapunov-0.2.0-all.jar \
  com.lyapunov.evidence.ReliabilityEvidenceCli \
  --report-dir reports/evidence
```

Useful options:

| Option | Default | Meaning |
| --- | --- | --- |
| `--events N` | `6` | Baseline events before any fault |
| `--failure-events N` | `3` | Events published during an application-level broker-failure simulation |
| `--restart-events N` | `3` | Events queued while the worker process is down |
| `--fault-duration-ms N` | `4000` | Bounded lifetime of each injected fault |
| `--timeout-seconds N` | `60` | Per-phase verification timeout |
| `--report-dir PATH` | `reports/evidence` | Output directory |
| `--report-name NAME` | `real-process-failure-recovery` | Output basename |
| `--classpath CP` | detected from `target/` | Classpath for child worker processes |
| `--worker-id ID` | `lyapunov-evidence-worker` | Logical worker id |
| `--topic TOPIC` | generated per run | Kafka topic under test |

Exit codes: `0` means every step passed, `1` means a verification step failed, `2` means a bad invocation.

### Run the publish-window crash experiment

```bash
java -cp target/lyapunov-0.2.0-all.jar \
  com.lyapunov.evidence.PublishWindowEvidenceCli \
  --report-dir reports/evidence
```

This harness uses its own topic, worker id and consumer name. It arms `POST_PUBLISH_CRASH`, waits for the relay process to exit with code `70`, confirms the outbox row is still `CLAIMED` and not `PUBLISHED`, confirms Kafka accepted the record, lets the lease expire, restarts the relay and observes the duplicate Kafka copy. It then starts the real inbox consumer and waits for the consumer group's committed offset to reach the topic's log end offset, proving both copies were consumed and committed, before asserting exactly one row in `consumer_processed_events` and exactly one processed `consumer_inbox` row. A `PASS` therefore proves the duplicate was handled, not merely that the first copy was applied.

The new `consumer_committed_both_copies` step records the expected log end offset and the actual committed offset for the consumer group. `committedPastBothCopies`, `expectedCommittedOffset` and `committedOffset` are also included in the report metrics.

Useful options include `--lease-seconds N`, `--fault-duration-ms N`, `--timeout-seconds N`, `--consumer-name NAME`, `--topic TOPIC`, `--report-dir PATH` and `--report-name NAME`.

CI runs this harness and the general recovery harness on Java 21, asserts both JSON verdicts are `PASS`, asserts the publish-window metrics for two Kafka copies, a committed offset past both copies and a single business effect/inbox row, and uploads both evidence sets as artifacts.

---

## What the harness observes

1. **worker_start** — the real `OutboxRelayWorkerCli` process becomes `RUNNING` in `worker_heartbeats`.
2. **baseline_delivery** — events are `PUBLISHED` in PostgreSQL and observed in Kafka before faults.
3. **fault_armed_broker_outage** — a bounded `BROKER_OUTAGE` application-level fault command is written to `chaos_commands`.
4. **fault_injected** — the publisher hook throws before `producer.send`, producing `ChaosException` failure fingerprints and persisted `retry_count` increments.
5. **fault_recovery** — after the fault expires, the same events are published and observed in Kafka.
6. **fault_armed_worker_crash** — a bounded `WORKER_CRASH` command is armed.
7. **process_crash** — the OS process exits with code `70` and the heartbeat is marked `STOPPED`.
8. **events_queued_while_process_down** — new events remain `PENDING` in PostgreSQL while no worker is alive.
9. **process_recovery** — a freshly launched worker drains those events and publishes them to Kafka.
10. **end_to_end_reliability** — a fresh Kafka consumer group observes one copy of every expected event in order during this run. This is evidence for the run, not a general exactly-once Kafka guarantee; the delivery model remains at-least-once with transactional inbox deduplication.

The harness clears all chaos commands in a `finally` block so a failed run cannot leave a fault armed.

### Injected faults vs real infrastructure outages

`BROKER_OUTAGE`, `DATABASE_OUTAGE`, `SLOW_PUBLISH`, `POST_PUBLISH_CRASH`, `WORKER_CRASH`, `CONSUMER_STALL` and `DUPLICATE_DELIVERY` are **application-level fault injections** driven by the PostgreSQL `chaos_commands` control channel. They exercise LYAPUNOV's real retry, dead-letter, crash and inbox-deduplication code paths, but they do **not** stop the Kafka broker, isolate the network, or fail the PostgreSQL server. `BROKER_OUTAGE` throws in `KafkaEventPublisher` before `producer.send`; `BrokerOutageFaultIsApplicationLevelTest` verifies that an independent producer can still publish to the same running broker while that fault is armed. A real broker or network outage requires stopping or isolating infrastructure in a separate experiment.

---

## Reports

Committed example output lives in `reports/evidence/`:

- `real-process-failure-recovery.json` — machine-readable verdict, summary, metrics and steps.
- `real-process-failure-recovery.md` — reviewer-friendly evidence card.
- `real-process-failure-recovery-worker.log` — stdout/stderr of the real worker process, truncated at the start of each run.
- `publish-window-dedup.json` / `publish-window-dedup.md` — publish-window crash and duplicate-delivery evidence.
- `publish-window-dedup-crash-worker.log`, `publish-window-dedup-replay-worker.log`, `publish-window-dedup-consumer.log` — stdout/stderr of the three real processes used by that scenario.
- `inbox-load-benchmark.md` — database persistence benchmark results and caveats.
- `reliability-metrics.prom` — text exposition sample from the reliability metrics exporter.

See [LOAD_TESTING_AND_FAILURE_INJECTION.md](LOAD_TESTING_AND_FAILURE_INJECTION.md) for the benchmark method.

---

## Operator fault CLI

Faults can also be injected manually into running Compose services. The command channel is PostgreSQL, so it reaches processes other than the CLI itself:

```bash
java -cp target/lyapunov-0.2.0-all.jar com.lyapunov.chaos.ChaosCli status
java -cp target/lyapunov-0.2.0-all.jar com.lyapunov.chaos.ChaosCli arm BROKER_OUTAGE 5000 --by operator
java -cp target/lyapunov-0.2.0-all.jar com.lyapunov.chaos.ChaosCli clear
```

Or through the unified launcher:

```bash
lyapunov chaos status
lyapunov chaos arm SLOW_PUBLISH 5000 --by operator
lyapunov chaos clear
```

Available faults:

| Fault | Effect | Wired into |
| --- | --- | --- |
| `BROKER_OUTAGE` | Publishing throws `ChaosException` before `producer.send` (application-level simulation; broker stays up) | `KafkaEventPublisher` |
| `DATABASE_OUTAGE` | Outbox writes throw `ChaosException` | `JdbcOutboxStore` |
| `SLOW_PUBLISH` | Publishing sleeps before success | `KafkaEventPublisher` |
| `POST_PUBLISH_CRASH` | Kafka acknowledges, then the relay exits `70` before the outbox is marked `PUBLISHED` | `KafkaEventPublisher`, `OutboxRelayWorkerCli` |
| `WORKER_CRASH` | Worker process exits `70` after marking heartbeat stopped | `OutboxRelayWorkerCli` |
| `CONSUMER_STALL` | Consumer stops polling | `KafkaInboxConsumerCli` |
| `DUPLICATE_DELIVERY` | Consumer reprocesses the same record | `KafkaInboxConsumer` |

`WORKER_CRASH` and `CONSUMER_STALL` are destructive to availability by design. Always use a bounded duration and call `clear` afterwards. Do not arm them against production services.
