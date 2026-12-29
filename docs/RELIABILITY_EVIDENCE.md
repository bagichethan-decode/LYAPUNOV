# Reliability evidence and fault injection

LYAPUNOV has three distinct verification modes plus a publish-window evidence harness. They answer different questions and must not be confused.

| Mode | Entry point | What it proves |
| --- | --- | --- |
| **Live verifier** | `com.lyapunov.verifier.ReliabilityVerifier` | PostgreSQL outbox rows match Kafka headers over **retained Kafka history** at check time (retention-deleted rows separated from `Missing`) |
| **Deterministic simulation** | `com.lyapunov.verifier.ExperimentRunner` | The verifier/report logic detects DROP, DUPLICATE and REORDER faults in memory |
| **Real-process evidence** | `com.lyapunov.evidence.ReliabilityEvidenceCli` | An actual worker OS process fails, retries, recovers, is killed, and is restarted successfully |
| **Publish-window evidence** | `com.lyapunov.evidence.PublishWindowEvidenceCli` | A real relay dies after Kafka acknowledgement but before PostgreSQL publication, then duplicate delivery is shown to produce one business effect |

The last two modes are real-process evidence. They launch `OutboxRelayWorkerCli` and, for the publish-window scenario, `KafkaInboxConsumerCli` with `ProcessBuilder`, inject faults through PostgreSQL `chaos_commands`, observe durable state in PostgreSQL, verify Kafka with fresh consumer groups, and write JSON/Markdown evidence.

Because the evidence harnesses share `outbox_events` but publish to unique generated Kafka topics, check a specific run with `LYAPUNOV_VERIFIER_CORRELATION_ID=<id>` on `ReliabilityVerifier`. That scopes both the outbox query and the Kafka `lyapunov-correlation-id` header to one ID, fails (exit `1`, `Verdict : INCONCLUSIVE`) if no outbox rows match, and still counts `PENDING` and `DEAD` rows as missing. Unset keeps the default whole-table scope (`Scope : whole table`, printed after the report block). Both modes read the topic from its current Kafka `beginningOffset` to its end offsets (`Retained Kafka history only`).

## Retention-aware live verification

PostgreSQL's `outbox_events` is an append-only historical ledger while Kafka's log is bounded by retention (on Compose, `retention.ms = 7 days` and segment roll-based deletion). Comparing raw row counts (`300` historical rows vs `59` unique records still in Kafka) conflates **retention deletion** with **delivery failure**. `ReliabilityVerifier` separates them using real database and broker observations — never hardcoded thresholds.

### Timestamp relationship (`created_at` vs Kafka `CreateTime` vs `last_published_at`)

The verifier never assumes PostgreSQL timestamps and Kafka timestamps are interchangeable:

- `outbox_events.created_at` is the **outbox insert** timestamp. With retries, backoff, or worker downtime, a row can be published to Kafka minutes or days after `created_at`. Using `created_at` as a publish-time proxy would wrongly label late-published events as "outside retention". On the local stack we measured `created_at` `0.27–0.66 s` before Kafka `CreateTime` for freshly relayed rows, and by days for backlogged rows.
- Kafka `ConsumerRecord.timestamp()` is the broker-stored timestamp (`CreateTime` on LYAPUNOV topics — the producer JVM clock at `producer.send(...)` time, not broker `LogAppendTime` unless the topic overrides `message.timestamp.type`).
- `last_published_at` is `MAX(event_history.occurred_at) WHERE action = 'EVENT_PUBLISHED'` for the event. `OutboxRepository.markPublished` writes that history row (transaction timestamp `NOW()` on the PostgreSQL server) inside the transaction that runs **after** `producer.send().get()` acknowledged the record. Therefore, absent clock skew, `CreateTime` precedes `last_published_at` by roughly one round-trip (measured `4–102 ms` on local Compose).

Combining the two clocks requires an explicit skew allowance (`clockSkew`, env `LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS`, default `60` seconds, decimal seconds allowed):

```text
Outside retention (partition p)  iff  last_published_at + clockSkew  <  boundary(p)
```

Because `last_published_at` is normally *later* than `CreateTime`, adding `clockSkew` to `last_published_at` is conservative in the right direction: we only claim "outside retention" when the event was last confirmed published clearly before partition `p`'s retained timestamp frontier. Equality (`last_published_at + clockSkew == boundary(p)`) is treated as **in window** (strict `<`). Events published within `clockSkew` of the oldest retained record stay expected and are reported `Missing` if unobserved — preferring a false `Missing` over a false `PASS`.

### Partition boundaries and key mapping

- The verifier reads the PostgreSQL snapshot **before** fetching Kafka end offsets, then consumes from `beginningOffset` to the captured `endOffset` per partition. Any row marked `PUBLISHED` in the DB snapshot has a Kafka record offset `< endOffset`. If the consumer fails to reach the captured end offsets within `LYAPUNOV_VERIFIER_TIMEOUT_SECONDS` (default `30`), the read is treated as failed and the verdict is `INCONCLUSIVE` (exit `1`) — a partial read is never reported as `PASS`.
- Retention is a property of the **physical partition log**, not of one correlation ID. Per-partition `beginningOffset`, `endOffset`, physical retained record count, and timestamp statistics are computed over **all** retained records read, even when `LYAPUNOV_VERIFIER_CORRELATION_ID` filters `Observed events` by the `lyapunov-correlation-id` header.
- `boundary(p)` is the **minimum retained record timestamp** (`minRetainedTimestampMs`) observed on partition `p`, which stays conservative even if record timestamps are non-monotonic.
- Expected rows are mapped to partitions using the exact producer formula from `KafkaEventPublisher` and Kafka 3.7's `DefaultPartitioner` (`BuiltInPartitioner.partitionForKey`):
  `key = (aggregateType + ":" + aggregateId)` in UTF-8; `partition = Utils.toPositive(Utils.murmur2(keyBytes)) % partitionCount`, using the topic's current partition count. This mapping is independent of correlation filtering.

### Exact row classification rules

| Outbox row condition | Expected set? | Counted as | Inconclusive trigger? |
| --- | --- | --- | --- |
| Event ID observed in scoped Kafka records (at least once) | Yes — always | Not missing; duplicate/order checks still run | No (being observed never causes inconclusive) |
| Unobserved, `status` is not `PUBLISHED` (`PENDING`, `CLAIMED`, `DEAD`) | Yes | `Missing` | Never (retention cannot explain an unpublished row's absence) |
| Unobserved `PUBLISHED`, `partition(p).beginningOffset == 0` | Yes | `Missing` (never truncated, so retention cannot explain absence) | No |
| Unobserved `PUBLISHED`, auto mode, `beginningOffset > 0`, valid trustworthy `boundary(p)`, `last_published_at + clockSkew < boundary(p)` | No | `Outside Kafka retention` | No |
| Unobserved `PUBLISHED`, auto mode, `beginningOffset > 0`, inside window / equality / within skew | Yes | `Missing` | No |
| Unobserved `PUBLISHED`, auto mode, `beginningOffset > 0`, but `last_published_at` is `NULL`, or `boundary(p)` has invalid timestamps (`< 0` or `NO_TIMESTAMP_TYPE`), or `minRetainedTimestamp` is `NULL` on a fully expired partition (`beginningOffset > 0`, 0 retained records), or `boundary(p) > now + clockSkew` (implausible future) | Yes — not silently excluded | Listed under `Missing` in counts | **Yes → `Verdict : INCONCLUSIVE` (exit 1)** |
| Unobserved `PUBLISHED`, `--since T` supplied | Yes iff `last_published_at >= T` or `last_published_at` is `NULL`; otherwise moved to outside window | `Outside Kafka retention` if `last_published_at < T` | Only if `last_published_at` is `NULL` |

Additional policy rule: in automatic mode (no `--since`), the verifier reads the topic's `cleanup.policy` through Kafka `AdminClient`. If it contains `compact` (log compaction deletes individual keys regardless of age), or the policy cannot be read, the verdict is `INCONCLUSIVE` (exit `1`) because a time boundary alone cannot explain key compaction. Passing `--since T` (CLI) or `LYAPUNOV_VERIFIER_SINCE=T` (environment; `--since` wins if both are set) states an explicit user cutoff on `last_published_at` and bypasses Kafka-timestamp boundary inference and `cleanup.policy` inference entirely; you are then responsible for choosing `T` to match retained history. A partition with `beginningOffset == 0` and `endOffset == 0` (never written to) needs no timestamp boundary; an empty outbox scope against an empty topic yields `Expected events : 0`, `RELIABLE : true` (`PASS`).

`EventVerifier` semantics for counts inside the block:
- `Expected events` = expected rows in scope after moving provably outside-retention rows out (observed rows are never moved out).
- `Observed events` = scoped Kafka records read (counts duplicate records individually).
- `Missing` = distinct expected event IDs with no observed record.
- `Duplicates` = duplicate delivery count (`Observed events` minus distinct observed event IDs; each extra occurrence of the same event ID adds 1).
- `Ordering issues` = per-aggregate sequence regressions or two different event IDs sharing one `(aggregateType, aggregateId, sequence)` in observed stream order.
- `Unexpected` = distinct observed event IDs not in the expected set. Because observed rows always stay in expected, a retained replay of an old row is never flagged `Unexpected`.
- `RELIABLE` is `true` **only** when `Verdict : PASS` (all of `Missing`, `Duplicates`, `Ordering issues`, `Unexpected` are `0` **and** no inconclusive condition was triggered).

Report layout and exit codes:
- The report begins with the exact fixed block (all labels padded to 24 characters before `: `), ending at `RELIABLE                : true|false`. Extra lines — `Verdict : PASS|FAIL|INCONCLUSIVE`, `Scope`, `Retention boundary`, per-partition `Partition retention` diagnostics, `Inconclusive reason` lines, and event ID lists (capped at 20 IDs plus `... (N total)`) — always appear **after** that block.
- Exit codes: `0` iff `PASS` (`RELIABLE : true`); `1` for `FAIL`, `INCONCLUSIVE`, unmatched `LYAPUNOV_VERIFIER_CORRELATION_ID`, or DB/Kafka failure preventing a complete verification; `2` for bad CLI arguments or bad/missing environment configuration (e.g. malformed `--since` ISO-8601 instant, negative `LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS`, non-positive `LYAPUNOV_VERIFIER_TIMEOUT_SECONDS`, missing DB credentials).

Limits to be aware of:
- **Custom partitioners or repartitioning:** key-hash partition mapping assumes the default key partitioner and current partition count. If a producer uses a custom `partitioner.class` or topic partitions were increased after events were published, historical partition placement may differ from computed mapping; `ReliabilityVerifier` returns `INCONCLUSIVE` on untrustworthy boundaries, but cannot detect custom partitioner placement when timestamps look valid.
- **Cross-topic evidence runs:** retention only explains absence caused by log truncation on *this* topic. Rows published to other topics (or never published) inside this topic's retained time window remain `Missing` — this is intentional. Use `LYAPUNOV_VERIFIER_CORRELATION_ID` or a per-run topic to isolate experiments on a shared database.
- **Concurrent writes during verification:** live producers writing to the same scope between the DB snapshot and the end of Kafka reads can appear as `Unexpected` or affect duplicate counts. Run after the outbox has drained or against a quiesced correlation scope.

### Real measured local runs (2026-12-28, local Compose Kafka 3.7 + PostgreSQL 16)

**1. Whole-table run on the real shared `lyapunov.events` topic** (300 `PUBLISHED` outbox rows; physical Kafka `logStartOffset = 1`, `endOffset = 62`, `cleanup.policy = delete`). Note how only the single November row (`67d3e68a-...`, last published before the oldest retained timestamp `2026-12-16T16:33:09.010Z`) is attributed to retention; 240 rows published on Dec 21–26 to *other* per-run topics remain `Missing`, and the real duplicate deliveries of `bdde4d56-...` are still reported. Verdict `FAIL`, exit `1` — never a false `PASS`:

```text
=== LYAPUNOV RELIABILITY REPORT ===

Mode                    : live
Topic                   : lyapunov.events
Expected events         : 299
Observed events         : 61
Missing                 : 240
Duplicates              : 2
Ordering issues         : 0
Unexpected              : 0
Outside Kafka retention : 1

Verification scope      : Retained Kafka history only

RELIABLE                : false
```

**2. Controlled multi-partition retention deletion on the same live Compose broker** (new 3-partition topic, correlation-scoped batch A = 30 published rows, 4 s pause, batch B = 30 published rows; real `AdminClient.deleteRecords` advancing `logStartOffset` to `10`, `12`, and `8` on partitions `0`, `1`, `2`; `LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS=2` for the tightly spaced batches). Batch A is provably outside retention and the report is a true `PASS` (`exit 0`):

```text
=== LYAPUNOV RELIABILITY REPORT ===

Mode                    : live
Topic                   : lyapunov-retention-live-016bd8b8
Expected events         : 30
Observed events         : 30
Missing                 : 0
Duplicates              : 0
Ordering issues         : 0
Unexpected              : 0
Outside Kafka retention : 30

Verification scope      : Retained Kafka history only

RELIABLE                : true
```

Then publishing one more row with the same correlation ID to a *different* topic after truncation (`last_published_at` inside the retained window) and re-running the identical verifier command yields `Expected events : 31`, `Missing : 1`, `Outside Kafka retention : 30`, `RELIABLE : false`, `Verdict : FAIL`, exit `1` — retention scoping does not mask a real missing event. (Topic names above are per-run; the synthetic demo rows and topics were cleaned up afterwards so the shared local ledger was left untouched.)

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
