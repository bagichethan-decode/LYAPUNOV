# Reliability evidence and fault injection

LYAPUNOV has three core verification modes plus dedicated real-infrastructure evidence harnesses (publish-window crash, consumer inbox deduplication, and worker hard-kill lease recovery). They answer different questions and must not be confused.

| Mode | Entry point | What it proves |
| --- | --- | --- |
| **Live verifier** | `com.lyapunov.verifier.ReliabilityVerifier` | PostgreSQL outbox rows match Kafka headers over **retained Kafka history** at check time (retention-deleted rows separated from `Missing`) |
| **Deterministic simulation** | `com.lyapunov.verifier.ExperimentRunner` | The verifier/report logic detects DROP, DUPLICATE and REORDER faults in memory |
| **Real-process evidence** | `com.lyapunov.evidence.ReliabilityEvidenceCli` | An actual worker OS process fails, retries, recovers, is killed, and is restarted successfully |
| **Publish-window evidence** | `com.lyapunov.evidence.PublishWindowEvidenceCli` | A real relay dies after Kafka acknowledgement but before PostgreSQL publication, then duplicate delivery is shown to produce one business effect |
| **Consumer inbox deduplication evidence** | `com.lyapunov.evidence.ConsumerDeduplicationEvidenceCli` | Physical redelivery and consumer-group offset replay across fresh `KafkaInboxConsumer` instances are absorbed by PostgreSQL inbox deduplication into one business effect per event ID, with a distinct-event negative control |
| **Worker crash and recovery evidence** | `com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli` | A real relay JVM hard-killed mid-batch leaves `RUNNING` heartbeats and unexpired leases that a fresh relay JVM reclaims only after lease expiry with rotated claim tokens; at-least-once duplicates yield one business effect per event |

`ReliabilityEvidenceCli` and `PublishWindowEvidenceCli` launch `OutboxRelayWorkerCli` (and for the publish-window scenario `KafkaInboxConsumerCli`) with `ProcessBuilder`, inject faults through PostgreSQL `chaos_commands`, observe durable state in PostgreSQL, verify Kafka with fresh consumer groups, and write JSON/Markdown evidence. `WorkerCrashRecoveryEvidenceCli` also launches real `OutboxRelayWorkerCli` and `KafkaInboxConsumerCli` OS processes, but kills worker A with `Process.destroyForcibly()` (an OS hard kill with no JVM shutdown hook and no `chaos_commands` rows) and measures PostgreSQL lease-expiry recovery. `ConsumerDeduplicationEvidenceCli` drives four in-process `KafkaInboxConsumer` instances (with real `JdbcInboxProcessor` and `JdbcKafkaInboxWork`) through explicit redelivery and offset rewind without injecting faults. All delivery is **at-least-once Kafka delivery with transactional consumer inbox deduplication**, not exactly-once Kafka delivery.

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
java -cp target/lyapunov-0.3.1-all.jar \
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
java -cp target/lyapunov-0.3.1-all.jar \
  com.lyapunov.evidence.PublishWindowEvidenceCli \
  --report-dir reports/evidence
```

This harness uses its own topic, worker id and consumer name. It arms `POST_PUBLISH_CRASH`, waits for the relay process to exit with code `70`, confirms the outbox row is still `CLAIMED` and not `PUBLISHED`, confirms Kafka accepted the record, lets the lease expire, restarts the relay and observes the duplicate Kafka copy. It then starts the real inbox consumer and waits for the consumer group's committed offset to reach the topic's log end offset, proving both copies were consumed and committed, before asserting exactly one row in `consumer_processed_events` and exactly one processed `consumer_inbox` row. A `PASS` therefore proves the duplicate was handled, not merely that the first copy was applied.

The new `consumer_committed_both_copies` step records the expected log end offset and the actual committed offset for the consumer group. `committedPastBothCopies`, `expectedCommittedOffset` and `committedOffset` are also included in the report metrics.

Useful options include `--lease-seconds N`, `--fault-duration-ms N`, `--timeout-seconds N`, `--consumer-name NAME`, `--topic TOPIC`, `--report-dir PATH` and `--report-name NAME`.

CI runs this harness and the general recovery harness on Java 21, asserts both JSON verdicts are `PASS`, asserts the publish-window metrics for two Kafka copies, a committed offset past both copies and a single business effect/inbox row, and uploads both evidence sets as artifacts.

---

## Real consumer inbox deduplication experiment

`com.lyapunov.evidence.ConsumerDeduplicationEvidenceCli` is a dedicated Phase 2 experiment that measures transactional consumer inbox deduplication on real PostgreSQL and a real Kafka broker. Unlike the publish-window harness (which kills a relay process between Kafka ack and PostgreSQL `PUBLISHED`), this harness controls redelivery explicitly and runs **four separate `KafkaInboxConsumer` instances** against the same `consumer_name` and `group.id` so in-memory caching cannot explain the result.

### What actually runs

- **Publisher:** real `OutboxRelayWorker` + `KafkaEventPublisher` (`acks=all`, idempotence enabled) publishing an enqueued `outbox_events` row to a dedicated 3-partition topic (unique per run by default).
- **Consumer:** unmodified `KafkaInboxConsumer` (manual commits, `commitSync` per record) calling unmodified `JdbcInboxProcessor` and the real `JdbcKafkaInboxWork` business projection.
- **Only wrapper:** a pass-through `KafkaInboxWork` decorator that calls `JdbcKafkaInboxWork.execute` first and then increments a counter per `lyapunov-event-id`. It writes nothing extra and changes no SQL.

### Sequence and what is measured

1. **Publish:** enqueue one event `E1` with a unique UUID `event_id` and unique `correlation_id`; relay it once; verify `outbox_events.status = 'PUBLISHED'` and record its Kafka partition and offset.
2. **Round 1 (initial processing):** a fresh `KafkaInboxConsumer` polls until its committed offset on `E1`'s partition is past the first record. Asserts `processAvailable` committed 1 record, `work.execute` ran 1 time, `consumer_inbox` has 1 processed row (`processed_at IS NOT NULL`), `consumer_processed_events` has 1 row.
3. **Redeliver identical record:** produce a second physical Kafka record with the **same topic, partition, key, value and every header (including `lyapunov-event-id`)** at a new offset. Assert physical copy count for `event_id` in the topic is 2 and partition end offset advanced by 1.
4. **Round 2 (second delivery, fresh consumer instance):** run a brand-new `KafkaInboxConsumer` (same `consumer_name`, same `group.id`, zero prior in-memory state) until group committed offset reaches past the second record. Asserts 1 record consumed and offset-committed, **0** `work.execute` invocations, **1** duplicate detection, still 1 `consumer_inbox` row and 1 business effect row.
5. **Round 3 (consumer-group offset rewind):** close the consumer, call `AdminClient.alterConsumerGroupOffsets` to reset the partition offset back to `E1`'s first offset, and run another fresh `KafkaInboxConsumer` until both records are consumed and committed again. Asserts 2 committed records, **0** `work.execute` invocations, **2** duplicate detections, still 1 inbox row and 1 business effect.
6. **Negative control (`distinct_event_control`):** enqueue and relay a different event `E2` with a different UUID and consume with another fresh consumer instance. Asserts `E2` produces 1 business effect, `E1` still has 1, total business effects = 2 and total `work.execute` invocations across all rounds = 2. This proves the harness is not vacuously reporting zero work.

#### How duplicate detections are counted (and why not from table counts alone)

`KafkaInboxConsumer.processAvailable` returns the number of Kafka records whose offsets it committed — **including** records that took `JdbcInboxProcessor`'s `InboxProcessingResult.DUPLICATE` branch (duplicates have their offsets committed deliberately so poison records cannot block a partition). It discards the `InboxProcessingResult` enum return value.

Inside `JdbcInboxProcessor`, `work.execute` is invoked **only** on the `PROCESSED` branch, inside the same database transaction as `INSERT INTO consumer_inbox ... ON CONFLICT (consumer_name, event_id) DO NOTHING` and `consumer_processed_events`. On the `DUPLICATE` branch `work.execute` is never called and the transaction only refreshes `correlation_id` if previously null. Also note `JdbcKafkaInboxWork` itself writes with `ON CONFLICT (consumer_name, event_id) DO NOTHING`, and `consumer_processed_events` has primary key `(consumer_name, event_id)` — so checking `consumer_processed_events` row count alone would look identical even if work were wrongly re-executed.

Therefore the harness counts both independently:
- `workExecutions` = pass-through decorator invocation count (only incremented after `delegate.execute` returns without throwing).
- `duplicateDetections = committedRecords - workExecutions`, valid **because** the report asserts `deadLetterRows = 0` and each round's `processAvailable` returned without throwing (any non-dead-lettered committed record either ran `work.execute` and committed, or took the `DUPLICATE` branch and committed). The harness also cross-checks `committedRecords` against the consumer group's committed offset in Kafka via `AdminClient.listConsumerGroupOffsets`.

Global `ChaosController` (checked inside `processAvailable` for faults such as `DUPLICATE_DELIVERY`) is reset at harness start and in `finally`, so fault hooks do not perturb counts.

### Limits and non-claims

- **Delivery model is at-least-once Kafka delivery + transactional consumer inbox deduplication**, not "exactly-once Kafka delivery". Kafka physically holds 2 copies of `E1` at report time; what is proven is that 4 delivered record instances yielded 1 business-work execution.
- Deduplication scope is `(consumer_name, event_id)`. A different `consumer_name` processing the same event is a separate subscriber and will process it once for itself. Event ID collision with a different `event_type` raises `SQLException` rather than silently deduplicating.
- Business state protected is state written through the inbox transaction connection. External side effects (HTTP calls, payments, emails) are outside that transaction and still require their own idempotency keys (see [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md)).
- Do **not** run `ReliabilityVerifier` expecting `PASS` on this topic while the two physical copies are retained: `EventVerifier` correctly reports `Duplicates : 1` and `Verdict : FAIL` for duplicate physical Kafka records. This experiment measures consumer-side absorption of at-least-once duplicates, not absence of duplicates on the broker.

### Command and options

```bash
# Local Compose: pause long-lived worker so it cannot claim this run's PENDING outbox rows
docker pause lyapunov-worker

export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'

java -cp target/lyapunov-0.3.1-all.jar \
  com.lyapunov.evidence.ConsumerDeduplicationEvidenceCli \
  --report-dir reports/evidence \
  --report-name consumer-inbox-dedup \
  --cleanup

docker unpause lyapunov-worker
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--timeout-seconds N` | `60` | Per-phase timeout (positive integer) |
| `--partitions N` | `3` | Partitions for an auto-created per-run topic |
| `--report-dir PATH` | `reports/evidence` | Output directory |
| `--report-name NAME` | `consumer-dedup` | Output basename (`.json` + `.md`) |
| `--topic TOPIC` | `lyapunov-dedup-<uuid>` | Topic name; user-supplied topics are never deleted by `--cleanup` |
| `--consumer-name NAME` | unique per run | Inbox `consumer_name` (1..200 chars) |
| `--group-id ID` | unique per run | Kafka consumer group id |
| `--cleanup` | `false` | After the scenario, delete **only** this run's `consumer_name` rows (`consumer_inbox`, `consumer_processed_events`, `consumer_dead_letters`), this run's outbox/event-history IDs, its consumer group offsets, and its topic **only if** `--topic` was not explicitly passed |
| `--jdbc-url`, `--db-user`, `--db-password`, `--bootstrap-servers` | env (`LYAPUNOV_JDBC_URL`/`LYAPUNOV_DB_USER`/`LYAPUNOV_DB_PASSWORD`/`KAFKA_BOOTSTRAP_SERVERS`, then local defaults) | Connection settings; `KafkaClientConfig.applySecurity` applies TLS/SASL env settings |

Exit codes: `0` every step PASS; `1` scenario failure or report write failure; `2` invalid CLI arguments (unknown flag, missing value, non-positive/non-numeric timeout or partitions, blank option values) validated **before** opening any DB or Kafka connection. `--help` / `-h` prints usage and exits `0` without touching infrastructure.

### Measured local run (2026-12-29, local Compose Kafka 3.7 + PostgreSQL 16)

Committed report: [`reports/evidence/consumer-inbox-dedup.json`](../reports/evidence/consumer-inbox-dedup.json) / [`.md`](../reports/evidence/consumer-inbox-dedup.md) (verdict `PASS`, elapsed `12.51s`, run with `--cleanup` on shared local Compose with `lyapunov-worker` paused and `lyapunov-consumer` left running under its own `consumer_name`).

| Phase | Records consumed & offsets committed | `work.execute` runs (target) | Duplicate detections | `consumer_inbox` rows | Business effect rows (target) | Group committed offset |
| --- | --- | --- | --- | --- | --- | --- |
| Round 1 (first delivery) | 1 | 1 | 0 | 1 | 1 | 1 |
| Round 2 (second physical copy, fresh consumer) | 1 | 0 | 1 | 1 | 1 | 2 |
| Round 3 (rewind to offset 0, replay both, fresh consumer) | 2 | 0 | 2 | 1 | 1 | 2 |
| **Total for target `E1`** | **4** | **1** | **3** | **1** | **1** | 2 |

Additional measured facts from the report: `kafkaCopiesInTopic = 2`, `deadLetterRows = 0`, `consumerInstancesStarted = 4` (fresh `KafkaInboxConsumer` instances per round, including the control), target initial partition `1` offset `0`, distinct control event produced `controlEventBusinessEffects = 1` (`workExecutionsIncludingControl = 2`, `totalConsumerBusinessEffectsAfterControl = 2`), and `--cleanup` deleted exactly `2` inbox rows, `2` projection rows, `6` event-history rows, `2` outbox rows, `0` dead-letter rows, the run's consumer group and the auto-generated topic (verified 0 remaining matching rows in PostgreSQL and 0 matching topics in Kafka afterwards).

Test coverage: `ConsumerDeduplicationEvidenceCliTest` (usage/validation/`duplicateDetections` arithmetic) and `ConsumerDeduplicationEvidenceIntegrationTest` (full end-to-end run against real Testcontainers `postgres:16-alpine` and `apache/kafka:3.7.0`, asserting every metric above and JSON/MD report contents).

---

## Real worker crash and recovery experiment

`com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli` is the Phase 3 experiment. It launches **real child OS processes** for both the relay worker (`com.lyapunov.cli.OutboxRelayWorkerCli`) and the inbox consumer (`com.lyapunov.cli.KafkaInboxConsumerCli`), hard-kills worker A mid-batch with `Process.destroyForcibly()` while it holds **unexpired** `CLAIMED` outbox leases, starts a brand-new worker B process, and proves lease-based recovery plus transactional inbox deduplication.

How this differs from earlier evidence harnesses:

- Unlike `ReliabilityEvidenceCli`'s `WORKER_CRASH` step (an application-level chaos command caught by the worker watchdog, producing exit code `70` and a `STOPPED` heartbeat), this harness **never writes to `chaos_commands`** and kills worker A at the OS process level without giving the JVM a chance to run shutdown hooks or `finally` cleanup.
- Unlike `PublishWindowEvidenceCli` (which targets one publish-window kill and asserts two Kafka copies and one business effect), this harness targets **lease expiry and claim abandonment at scale**: dozens of unexpired leases must survive the kill untouched, expire naturally, and be reclaimed and fenced by a separate replacement worker, while Kafka duplicates from in-flight publishes are absorbed by the inbox. The exact number of extra physical Kafka copies is **measured, not prescribed**.

### What actually runs

- **Worker A and Worker B:** two sequential, independent `java ... com.lyapunov.cli.OutboxRelayWorkerCli` child JVMs (unmodified production worker loop `OutboxRelayWorker.run` → `runOneCycle`). Worker B has a distinct `LYAPUNOV_WORKER_ID` **and** its own fresh `instance_id` UUID (each JVM generates one), so `claimed_by` / `worker_id` in PostgreSQL cleanly separates A's original claims from B's reclaims. Worker logs are written to `<report-dir>/<report-name>-worker-a.log` and `<report-name>-worker-b.log`.
- **Consumer:** one `java ... com.lyapunov.cli.KafkaInboxConsumerCli` child JVM (`KafkaInboxConsumer` + `JdbcInboxProcessor` + `JdbcKafkaInboxWork`, unmodified) started **before** worker A and kept running continuously through the kill, the lease-expiry wait, and worker B's recovery. Its log is written to `<report-name>-consumer.log`.
- **Harness process:** orchestrates topic creation via `AdminClient`, batch enqueue via `OutboxRepository.enqueue`, JDBC observations, consumer group offset catch-up via `AdminClient`, an in-process Phase 1 `ReliabilityVerifier` cross-check on a fresh consumer group, scoped cleanup, and `EvidenceReport` writing. Global `ChaosController` is reset before the run and in `finally`; `chaos_commands` is never inserted into or deleted from (tests assert its row count is unchanged).

### Sequence and exact semantics

1. **Topic and batch.** Creates a per-run topic (`--topic` default `lyapunov-crash-<12hex>`) with `--partitions` (default `3`) partitions, replication factor 1 and default `cleanup.policy=delete`. Enqueues `--events` rows (default `200`) via `OutboxRepository.enqueue` sharing one `correlation_id` (`crash-<uuid>`), with `aggregate_type = 'CRASH_ORDER'` and a **unique `aggregate_id` per event** (`crash-agg-<token>-<i>`). Consequences:
   - Every row has `sequence_number = 1` for its own aggregate, so `claimPendingEvents`'s per-aggregate head-of-line rule (`NOT EXISTS` earlier unpublished `sequence_number` for the same `(aggregate_type, aggregate_id)`) never serializes unrelated events behind a stuck predecessor.
   - Kafka record keys are `aggregateType:aggregateId` (murmur2 partitioning), so unique aggregate IDs spread the batch across all topic partitions and also avoid any same-aggregate ordering ambiguity in `EventVerifier` (which keys ordering checks by `AggregateKey`).
2. **Consumer starts first.** Launches `KafkaInboxConsumerCli` with a per-run unique `consumer_name` and `group.id` by default and waits for its `Inbox consumer started` log banner.
3. **Worker A starts.** Launches `OutboxRelayWorkerCli` with `LYAPUNOV_WORKER_ID` = worker A id, `LYAPUNOV_WORKER_BATCH_SIZE` = `--worker-batch-size`, `LYAPUNOV_WORKER_LEASE_SECONDS` = `--lease-seconds`, `LYAPUNOV_WORKER_POLL_MILLIS` = `--poll-millis` (default `50`), `LYAPUNOV_WORKER_HEARTBEAT_SECONDS` = `--heartbeat-seconds` (default `1`). `OutboxRelayWorker.run` writes an initial `RUNNING` heartbeat synchronously (with its `instance_id`) before the first `runOneCycle()`. Each cycle claims up to `worker-batch-size` rows in one transaction (`FOR UPDATE OF e SKIP LOCKED`) and then processes them sequentially: `publisher.publish(event)` (`KafkaEventPublisher`, `acks=all`, `enable.idempotence=true` enforced) followed by fenced `markPublished`.
4. **Kill-window trigger.** Polls PostgreSQL roughly every 10 ms using DB `clock_timestamp()` (not the harness wall clock) until both hold simultaneously for this `correlation_id`:
   - `COUNT(status = 'PUBLISHED') >= --min-published-before-kill`, **and**
   - `COUNT(status = 'CLAIMED' AND claimed_by = workerAId AND lease_expires_at > clock_timestamp()) >= --min-abandoned-claimed`.

   Because both must be satisfiable inside one worker claim batch, CLI validation enforces `worker-batch-size >= min-published-before-kill + min-abandoned-claimed` and `min-published-before-kill + min-abandoned-claimed <= events`. If worker A exits on its own before the trigger, the run fails immediately.
5. **Hard kill.** Records `killNanos = System.nanoTime()`, calls `workerA.destroyForcibly()` and `workerA.waitFor(15, SECONDS)`. Why `destroyForcibly()` specifically:

   | Mechanism | OS / JVM effect | Exit code | `worker_heartbeats.status` afterwards |
   | --- | --- | --- | --- |
   | `process.destroy()` (SIGTERM on Linux) | JVM runs shutdown hooks; `OutboxRelayWorker.close` calls `stopHeartbeatReporting()` → `markStopped` | `0` (graceful) | `STOPPED` |
   | `WORKER_CRASH` chaos command (`ReliabilityEvidenceCli`) | Fault thrown inside worker, caught by crash watchdog / clean close path | `70` | `STOPPED` |
   | `process.destroyForcibly()` (this experiment) | Linux `SIGKILL` / Windows `TerminateProcess` — **no** shutdown hook, **no** `finally` block | Non-zero (`137` on Linux SIGKILL; `1` from JDK `TerminateProcess` on Windows) | Stays `RUNNING` with frozen `last_seen_at` |

6. **Post-kill snapshot (taken strictly after A is dead).** Only after `waitFor` has returned and `workerA.isAlive()` is `false` does the harness read `outbox_events` for this `correlation_id`. Snapshotting after death eliminates any race where A marks a row `PUBLISHED` between the snapshot and the kill signal. It records:
   - `publishedBeforeKill` (IDs of rows already `PUBLISHED`),
   - `abandonedIds` (all rows still `status = 'CLAIMED'`; asserts `claimed_by == workerAId` and non-null `claim_token`),
   - per-event `lease_expires_at` and `claim_token` for every `CLAIMED` row (saved in memory because later updates overwrite them),
   - `unexpiredLeaseCountAtKill` and `minLeaseRemainingAtKillMillis` computed with PostgreSQL `clock_timestamp()` in the same query (must equal `abandonedClaimedAtKill` and be `> 0` respectively — this proves A died holding **live** leases that nobody stole early),
   - `workerADistinctClaimedEvents` from `event_history` (`action = 'EVENT_CLAIMED' AND worker_id = workerAId`).
7. **Worker B starts and reclaims after lease expiry.** Worker B is launched immediately after the snapshot (while A's abandoned leases are still unexpired) and polls with the same `lease-seconds` setting.
   - **Reclaim predicate:** `claimPendingEvents` selects rows matching `(status = 'PENDING' AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp())) OR (status = 'CLAIMED' AND lease_expires_at < clock_timestamp())`. Reclaim is therefore gated **purely on `outbox_events.lease_expires_at` using PostgreSQL's `clock_timestamp()`** — `worker_heartbeats` is never consulted.
   - **Why recovery is verified via `event_history` and `claim_token`, not `retry_count`:** lease reclaim assigns a fresh `claim_token`, sets `claimed_by` and a new `lease_expires_at`, and inserts an `EVENT_CLAIMED` row into `event_history` with `details.claimToken`, but it does **not** increment `retry_count` (only publish `recordFailure` increments `retry_count`). Asserting `retry_count` growth would wrongly fail on pure lease recovery.
   - **Why claim-token rotation is read from `event_history`:** `markPublished` sets `status = 'PUBLISHED', claimed_by = NULL, claim_token = NULL, lease_expires_at = NULL` fenced on `status = 'CLAIMED' AND claimed_by = ? AND claim_token = ? AND lease_expires_at > clock_timestamp()`. After publishing, `outbox_events.claim_token` is `NULL`. The harness instead reads append-only `event_history.details->>'claimToken'` for `workerBId`'s `EVENT_CLAIMED` rows and checks each abandoned event received a token different from A's token captured at snapshot. That same `claim_token` + lease fence is what prevents a stale token holder from marking a reclaimed row published.
   - **Premature reclaim accounting (`prematureReclaimCount`):** for each abandoned event ID, takes worker B's first `EVENT_CLAIMED` `occurred_at` and compares it to that event's snapshot `lease_expires_at` via `countPrematureReclaims(leaseExpiries, reclaimTimestamps, 100)`. The `100` ms tolerance exists because `event_history.occurred_at` defaults to `NOW()` (PostgreSQL **transaction start** timestamp), which can slightly precede the `clock_timestamp()` used inside the claim update. Only B claims on IDs present in `abandonedLeaseExpiries` are passed to this check (B also claims fresh `PENDING` rows that have no post-kill lease expiry in the map, and `countPrematureReclaims` intentionally throws on unknown keys). `minReclaimTimestampMinusLeaseExpiryMillis` reports `min(firstReclaimOccurredAt - leaseExpiresAt)` with zero tolerance subtracted for transparency.
   - **Timing metrics:** `killToFirstReclaimByBMillis` is measured from `killNanos` to when the harness's DB poll (every 40 ms) first observes a `EVENT_CLAIMED` row by worker B — so it includes commit visibility and polling granularity. `killToAllOutboxPublishedMillis` is measured from `killNanos` to when DB polling first observes all `batchSize` rows `PUBLISHED` (`PENDING = 0`, `CLAIMED = 0`, other statuses `0`).
8. **Drain, heartbeat freeze and consumer convergence.**
   - Asserts `outboxPublishedCount == batchSize`, `outboxPendingCount == outboxClaimedCount == outboxOtherStatusCount == 0`, `eventHistoryPublishedRowsForBatch == batchSize` (count of `EVENT_PUBLISHED` history rows for the `correlation_id` — one per outbox row marked `PUBLISHED` in DB, independent of physical Kafka duplicates), and `publishedBeforeKillReclaimedByB == 0` (no already-`PUBLISHED` row was reclaimed and republished by B).
   - Stops worker B cleanly (`destroy()` with `destroyForcibly()` fallback) and re-reads worker A's `worker_heartbeats` row: asserts `status` is still `RUNNING` and `last_seen_at` (millisecond epoch read from the row) is **identical** to the value read right after the kill (`workerAHeartbeatFrozenAfterKill = true`).
   - Waits (up to `--timeout-seconds`) until for this run's `consumer_name`:
     - `consumer_processed_events` has `batchSize` rows (and all `batchSize` event IDs belong to this batch: `consumerProcessedMatchingBatchIds == batchSize`), so `consumerBusinessEffectRows == batchSize` and `consumerDistinctBusinessEffectEventIds == batchSize`;
     - `consumer_inbox` has `batchSize` rows, all with `processed_at IS NOT NULL` (`consumerInboxRows == consumerProcessedInboxRows == batchSize`);
     - `consumer_dead_letters` has `0` rows for this `consumer_name` (`consumerDeadLetterRows == 0`);
     - `consumerGroupPartitionsCaughtUp == partitions`, computed via `AdminClient`: committed group offset (`listConsumerGroupOffsets`) `>=` latest log end offset (`listOffsets(OffsetSpec.latest())`) with end offset `> 0` on **every** partition. `KafkaInboxConsumer` calls `commitSync` per record including `DUPLICATE`-branch records, so offset catch-up and duplicate absorption are consistent with each other.

### Physical Kafka records vs `ReliabilityVerifier` vs business effects

Three different numbers answer three different questions, and this harness reports all of them side by side without conflating them:

| Layer | Question answered | Metric(s) | Can exceed `batchSize` after a hard kill? |
| --- | --- | --- | --- |
| PostgreSQL outbox state machine | How many outbox rows completed `PUBLISHED`? | `outboxPublishedCount`, `eventHistoryPublishedRowsForBatch` | No — each outbox row is marked `PUBLISHED` once (asserted `== batchSize`) |
| Kafka physical log | How many physical records were appended for this correlation ID? | `physicalKafkaRecordsForBatch`, `kafkaDistinctEventIds`, `kafkaUnknownEventIdsForCorrelation`, `extraPhysicalKafkaCopies = physicalKafkaRecordsForBatch - batchSize` | **Yes** — kill after `producer.send` ack but before `markPublished` commit leaves a `CLAIMED` row that a later worker republishes |
| Consumer business projection | How many distinct events produced a committed business effect? | `consumerBusinessEffectRows`, `consumerDistinctBusinessEffectEventIds` | No — PK `(consumer_name, event_id)` + transactional `consumer_inbox` deduplication |

How the consumer produces one effect from two physical Kafka records: `JdbcInboxProcessor` runs `JdbcKafkaInboxWork.execute` and the `INSERT INTO consumer_inbox ... ON CONFLICT (consumer_name, event_id) DO NOTHING` (plus `processed_at` update) inside **one** PostgreSQL transaction and only on the first-time `PROCESSED` branch; `JdbcKafkaInboxWork` also inserts `consumer_processed_events` with `ON CONFLICT (consumer_name, event_id) DO NOTHING` on PK `(consumer_name, event_id)`. On the `DUPLICATE` branch `work.execute` is not called and the Kafka offset is still committed by the consumer.

`ReliabilityVerifier` is then run in-process scoped to this run (`LYAPUNOV_JDBC_URL`/`LYAPUNOV_DB_USER`/`LYAPUNOV_DB_PASSWORD`/`KAFKA_BOOTSTRAP_SERVERS`, `LYAPUNOV_KAFKA_TOPIC` = run topic, `LYAPUNOV_VERIFIER_CORRELATION_ID` = run correlation ID, `LYAPUNOV_VERIFIER_GROUP_ID` = fresh UUID consumer group, `LYAPUNOV_VERIFIER_TIMEOUT_SECONDS = 30`). The harness parses its text report (`Expected events`, `Missing`, `Duplicates`, `Ordering issues`, `Unexpected`, `Outside Kafka retention`, `RELIABLE`, `Verdict`) and records:

- `verifierExpected`, `verifierMissing`, `verifierDuplicates`, `verifierOrderingIssues`, `verifierUnexpected`, `verifierOutsideRetention` (all asserted equal to `batchSize` / `0` except `verifierDuplicates`, which is observed honestly),
- `verifierExitCode`, `verifierReliable`, `verifierRawVerdict` (the exact verdict line printed by `ReliabilityVerifier`), and `verifierVerdict` (`"PASS"` iff `verifierReliable` is true, else `"FAIL"`).

**Crucial distinction:** on a fresh `cleanup.policy=delete` topic where `Missing = Unexpected = Ordering = OutsideRetention = 0`, `ReliabilityVerifier` returns `RELIABLE = true` / exit `0` / `PASS` **if and only if `Duplicates == 0`**. If a physical duplicate occurred (as in our committed local run), `ReliabilityVerifier` exits `1` with `verifierRawVerdict = FAIL` and `summary.verifierRawVerdict = "FAIL"` is stored in the harness `PASS` report. The harness never forces `verifierVerdict` to `PASS` on a duplicated topic, and its own top-level `verdict` is `PASS` because the experiment's hypothesis is **crash recovery + at-least-once delivery absorbed by transactional inbox deduplication**, not zero Kafka duplicates.

### Limits and non-claims

- **Guarantee claimed: at-least-once Kafka delivery + transactional consumer inbox deduplication.** Never exactly-once Kafka delivery. `KafkaEventPublisher` enforces `enable.idempotence=true` and `acks=all`, but Kafka producer idempotence deduplicates retries **within one producer session (producer ID / epoch)**; a replacement worker JVM is a new `KafkaProducer` with a new producer ID republishing an event whose earlier send already succeeded, so cross-process lease reclaim legitimately produces physical duplicates.
- **Wall-clock timings are local measurements, not stability proofs or SLOs.** `killToFirstReclaimByBMillis` and `killToAllOutboxPublishedMillis` include remaining lease time, fresh OS process + JVM startup, HikariCP pool and Flyway schema validation (`SchemaBootstrap.apply` runs on worker startup), Kafka producer/consumer initialization, and 40 ms harness polling intervals. No formal Lyapunov stability function or mathematical convergence theorem is proven by these numbers.
- **Outbox recovery does not use `worker_heartbeats`.** A `SIGKILL`ed worker leaves a `RUNNING` row in `worker_heartbeats` forever (with a frozen `last_seen_at`) unless cleaned up by an operator or `--cleanup`. Health checks detect this via heartbeat age (`LYAPUNOV_HEARTBEAT_STALE_SECONDS`, default 60 s), not via `status`. Outbox recovery latency therefore depends only on `lease_expires_at`, not on heartbeat staleness detection.
- **Leases are fixed at claim time, not extended during batch publishing.** `OutboxRelayWorker` heartbeats on a timer, but heartbeats do **not** renew `outbox_events.lease_expires_at`. For a live worker publishing slowly (large `--worker-batch-size`, slow broker, `--lease-seconds` too small), later events in the same batch can pass their lease expiry before `markPublished`: the fence rejects the mark (`staleClaimCount` increments), and another worker can reclaim and republish those rows after expiry — at-least-once duplicates absorbed by the inbox. In this experiment `--lease-seconds >= 2` (default `5`) is enforced and the harness kills A while `minLeaseRemainingAtKillMillis > 0` and B only after A is confirmed dead.
- **Partition catch-up assumes every partition received at least one record.** `consumerGroupPartitionsCaughtUp` requires `endOffset > 0` on each partition; if you configure a tiny `--events` relative to a large `--partitions` and a partition receives zero records, convergence will time out and exit `1`. Defaults (`events = 200`, `partitions = 3`) populate all partitions comfortably.
- **Deduplication scope is `(consumer_name, event_id)` inside the PostgreSQL inbox transaction.** A different `consumer_name` is a separate subscriber and processes the event once for itself. External side effects outside that DB transaction (HTTP calls, emails, payment APIs) are **not** made idempotent by `consumer_inbox`; they still require application-level idempotency keys (see [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md)).
- **Shared database / Compose interference:** `lyapunov-worker` from `docker-compose.yml` claims `PENDING` outbox rows **regardless of topic name** (it does not filter by topic in SQL). On shared local Compose you must pause or stop `lyapunov-worker` (or `docker compose stop worker`) during the run so A's claims and B's reclaims are not perturbed by a third worker. Compose's long-lived consumer uses its own `consumer_name` and topic and does not interfere with this run's consumer metrics.

### Command and options

Build the shaded jar (`./mvnw -DskipTests package`) if you want to run against `target/lyapunov-0.3.1-all.jar` (child JVM classpath resolution defaults to `LYAPUNOV_CLASSPATH` if set, then Surefire's test classpath under Maven tests, then `java.class.path` / `target/classes` + shade jar):

```bash
# On shared local Compose: pause the long-lived worker (claims all PENDING outbox rows regardless of topic)
trap 'docker unpause lyapunov-worker' EXIT
docker pause lyapunov-worker

export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'

java -cp target/lyapunov-0.3.1-all.jar \
  com.lyapunov.evidence.WorkerCrashRecoveryEvidenceCli \
  --events 200 \
  --min-published-before-kill 5 \
  --min-abandoned-claimed 50 \
  --lease-seconds 5 \
  --report-dir reports/evidence \
  --report-name worker-crash-recovery \
  --cleanup
```

Omit `--cleanup` (the default) to leave the run's `outbox_events`, `event_history`, inbox/projection rows, heartbeats, consumer group offsets and per-run topic in place for interactive inspection. Always use a unique `--report-name` when keeping old runs — the harness writes `<report-name>.json`, `<report-name>.md`, `<report-name>-worker-a.log`, `<report-name>-worker-b.log` and `<report-name>-consumer.log`, overwriting files with that exact basename.

| Option | Default | Validation and meaning |
| --- | --- | --- |
| `--events N` | `200` | Batch size, integer `> 0` |
| `--min-published-before-kill N` | `5` | Minimum `PUBLISHED` rows at kill trigger, integer `>= 1` |
| `--min-abandoned-claimed N` | `50` | Minimum unexpired `CLAIMED` rows at kill, integer `>= 1`; requires `minPub + minAbandoned <= events` |
| `--worker-batch-size N` | `100` | `LYAPUNOV_WORKER_BATCH_SIZE`, integer `>= min-published-before-kill + min-abandoned-claimed` |
| `--lease-seconds N` | `5` | `LYAPUNOV_WORKER_LEASE_SECONDS`, integer `>= 2` |
| `--timeout-seconds N` | `90` | Per-phase timeout in seconds (kill trigger, outbox drain, consumer convergence, Kafka scan), integer `>= 1` |
| `--partitions N` | `3` | Integer `1..100`. Partitions for an auto-created per-run topic; if `--topic` names an existing topic, its actual partition count must equal `--partitions` or step `topic_created_and_batch_enqueued` fails (exit `1`) |
| `--poll-millis N` | `50` | `LYAPUNOV_WORKER_POLL_MILLIS`, integer `>= 1` |
| `--heartbeat-seconds N` | `1` | `LYAPUNOV_WORKER_HEARTBEAT_SECONDS`, integer `>= 1` |
| `--topic NAME` | `lyapunov-crash-<12hex>` | Non-blank topic; auto-created with `partitions` and replication `1` if absent (`TopicExistsException` tolerated) |
| `--consumer-name NAME` | `lyapunov-crash-consumer-<12hex>` | Non-blank inbox `consumer_name` |
| `--group-id ID` | `lyapunov-crash-group-<12hex>` | Non-blank `LYAPUNOV_CONSUMER_GROUP_ID` |
| `--cleanup` or `--cleanup=true\|false` | `false` | Boolean `true`/`false` only (`--cleanup=maybe` → exit `2`). Bare flag only: `--cleanup false` with a space is rejected as a positional argument. Deletes **only** this run's rows, heartbeats, consumer group offsets and (only when `--topic` was not passed) topic after child processes stop |
| `--report-dir PATH` | `reports/evidence` | Non-blank output directory (created if missing) |
| `--report-name BASE` | `worker-crash-recovery` | Basename matching `[A-Za-z0-9][A-Za-z0-9._-]*` (no `/`, `\`, spaces or `..` prefix); do not pass `real-process-failure-recovery`, `publish-window-dedup` or `consumer-inbox-dedup` unless you intend to overwrite those reports |
| `--classpath CP` | auto-resolved | Child JVM classpath, returned verbatim when non-blank. Otherwise `LYAPUNOV_CLASSPATH` env, then `surefire.test.class.path` (so `mvn test` child JVMs always load freshly compiled `target/classes` rather than a stale shade jar), then `java.class.path` (prepending `target/classes` when `target/classes` exists and `java.class.path` is not already an `-all.jar` or classes path), then newest `target/*-all.jar` |
| `--jdbc-url`, `--db-user`, `--db-password`, `--bootstrap-servers` | env | Env fallbacks: `LYAPUNOV_JDBC_URL` (then `LYAPUNOV_DB_URL`), `LYAPUNOV_DB_USER`, `LYAPUNOV_DB_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`). Outside `--help`, `jdbc-url`, `db-user`, `db-password` and non-blank `bootstrap-servers` are required (checked before connecting); `KafkaClientConfig.applySecurity` applies TLS/SASL env settings |

CLI and exit-code contract:

- Supports `--key value`, `--key=value`, bare `--cleanup`, `--help` and `-h`. Rejects unknown options, positional arguments, duplicate options (across `--key value` and `--key=value` forms alike), missing values (including a space-separated value token starting with `--`), blank values, and non-integer integers with exit code `2`.
- **Validation order:** all CLI syntax, range and cross-field checks run **before** `--help` handling (so `--events=40 --help` or `--bogus --help` exits `2`). Plain `--help` / `-h` then prints usage and exits `0` without reading env infra vars or opening DB/Kafka connections. Without `--help`, infra env requirements are validated next and exit `2` on failure, also before opening DB/Kafka connections or spawning child JVMs.
- Exit codes: **`0`** every step `PASS` and `EvidenceReport.verdict = PASS` (and `--cleanup` succeeded if requested); **`1`** scenario failure, assertion failure, child-process early exit, timeout, `--cleanup` failure or report write failure; **`2`** invalid CLI arguments or missing/invalid infra configuration.
- Failure handling still writes the report: any exception inside the scenario is caught into a `scenario_error` step with `status = FAIL`, remaining child processes are stopped in `finally` (`destroy()` → 3 s `waitFor` → `destroyForcibly()`), and `EvidenceReport` (`scenario = "worker-crash-recovery"`) is written with `verdict = FAIL` before returning `1`.

Exact `--cleanup` scope (never touches `chaos_commands` or foreign rows):

1. All child processes are already stopped in `finally` before cleanup begins.
2. In one JDBC transaction: deletes `consumer_dead_letters`, `consumer_inbox`, `consumer_processed_events` rows where `consumer_name` matches this run; `event_history` rows where `correlation_id` matches this run; any `api_idempotency_keys` rows referencing this run's outbox IDs (FK safety); `outbox_events` rows where `correlation_id` matches this run; and `worker_heartbeats` rows where `worker_id IN (workerAId, workerBId)`.
3. Kafka via `AdminClient`: if `--topic` was **not** explicitly passed, deletes the per-run topic first (so broker-side offset cleanup for deleted topic partitions proceeds asynchronously and cannot block on `GroupSubscribedToTopicException`), then calls `deleteConsumerGroups` (ignoring `GroupIdNotFoundException` / `GroupNotEmptyException`) and polls `listConsumerGroupOffsets` until empty (up to 60 s for async purge). If `--topic` **was** explicitly passed, the topic is never deleted and the harness retries `deleteConsumerGroupOffsets` / `deleteConsumerGroups` (handling `GroupSubscribedToTopicException` and `GroupNotEmptyException` while group membership expires) until offsets are gone or the 60 s deadline elapses.
4. `metrics.cleanupPerformed` is `true` **only** when `--cleanup` was requested **and** every cleanup step succeeded (`false` when `--cleanup` is omitted, even though child processes are always stopped).

### Measured local run (2026-12-29 UTC, local Compose Kafka 3.7 + PostgreSQL 16)

Committed report and process logs:

- [`reports/evidence/worker-crash-recovery.json`](../reports/evidence/worker-crash-recovery.json) and [`.md`](../reports/evidence/worker-crash-recovery.md) — harness `verdict = PASS`, elapsed `41.08s` (`2026-12-29T18:27:39.332Z` → `18:28:20.412Z`), all 8 steps `PASS` (7 scenario steps + `cleanup`).
- [`worker-crash-recovery-worker-a.log`](../reports/evidence/worker-crash-recovery-worker-a.log), [`worker-crash-recovery-worker-b.log`](../reports/evidence/worker-crash-recovery-worker-b.log), [`worker-crash-recovery-consumer.log`](../reports/evidence/worker-crash-recovery-consumer.log) — captured stdout/stderr of the three real child JVMs (`ProcessBuilder.redirectErrorStream(true)` + file redirect).

Run parameters: defaults except `--cleanup` (`--events 200`, `--min-published-before-kill 5`, `--min-abandoned-claimed 50`, `--worker-batch-size 100`, `--lease-seconds 5`, `--partitions 3`, `--timeout-seconds 90`, `--poll-millis 50`, `--heartbeat-seconds 1`), auto-created topic `lyapunov-crash-5aa296f3bdcb` (3 partitions), `activeChaosCommandsAtStart = 0`, executed on Windows with `lyapunov-worker` Docker container paused during the run and unpaused afterwards.

#### Kill window and worker identity

| Metric | Measured value |
| --- | --- |
| `batchSize` / `partitions` / `workerBatchSize` / `leaseSeconds` | `200` / `3` / `100` / `5` |
| `workerAAliveAtKillTrigger` → `workerAAliveAfterKill` | `true` → `false` |
| `workerAExitCode` / `workerAKillSignalToExitMillis` | `1` (Windows `TerminateProcess`; non-zero as asserted) / `0` ms (`< 1` ms at millisecond resolution) |
| `workerAHeartbeatStatusAfterKill` / `workerAHeartbeatFrozenAfterKill` / `workerAHeartbeatStatusAtEnd` | `RUNNING` / `true` / `RUNNING` |
| `workerAInstanceId` vs `workerBInstanceId` | `d7d424df-f1ad-4bfe-885e-5dd5688d145f` vs `3035676c-80f7-417a-9848-2203c17fb917` (distinct JVMs) |
| `workerADistinctClaimedEvents` | `100` (A claimed one full batch of `worker-batch-size`) |
| `publishedBeforeKill` / `abandonedClaimedAtKill` / `unexpiredLeaseCountAtKill` | `5` / `95` / `95` |
| `minLeaseRemainingAtKillMillis` | `3514` (> 0 — every abandoned lease was still live when A died) |

#### Reclaim forensics and drain

| Metric | Measured value |
| --- | --- |
| `abandonedReclaimedByWorkerB` / `abandonedWithNewClaimToken` | `95` / `95` (100% of abandoned claims reclaimed by B with rotated `claim_token`) |
| `prematureReclaimCount` (100 ms tx-start tolerance) | `0` |
| `minReclaimTimestampMinusLeaseExpiryMillis` (0 tolerance) | `2240` (even with zero tolerance, the earliest B reclaim occurred `2.24s` after lease expiry) |
| `publishedBeforeKillReclaimedByB` | `0` |
| `killToFirstReclaimByBMillis` | `7070` |
| `killToAllOutboxPublishedMillis` | `12316` |
| `outboxPublishedCount` / `outboxPendingCount` / `outboxClaimedCount` / `outboxOtherStatusCount` | `200` / `0` / `0` / `0` |
| `eventHistoryPublishedRowsForBatch` | `200` |

Timeline cross-check from the committed logs (UTC = local IST `23:58` − 5h30m):

- **~`18:28:04.53Z` (`T+0`):** kill trigger fires (`published = 5`, `unexpired CLAIMED = 95`), harness calls `destroyForcibly()`. Post-kill snapshot and kill step complete at `18:28:04.559Z` with `minLeaseRemainingAtKillMillis = 3514` → earliest lease expiry ≈ `18:28:08.06Z` (`T+3.5s`).
- **`18:28:04.475Z`–`18:28:04.640Z` (consumer log):** consumer logged `1 + 1 + 3 + 1 = 6` Kafka records processed **before/around A's death**, while A's DB `PUBLISHED` count at snapshot was **5**. That proves event #6 crossed `producer.send` to Kafka but was killed before its `markPublished` committed — it stayed `CLAIMED` among the 95 abandoned rows. Zero chaos injection was needed: an ordinary OS kill hit the exact publish window.
- **`18:28:09.090Z`–`18:28:09.871Z` (worker B log):** worker B child JVM — launched right after the snapshot — runs its startup Flyway validation and reports `Schema up to date`. This JVM + pool + Flyway startup (~4.5 s before Flyway's first log line) plus initial heartbeat and Kafka producer initialization explains why B's first reclaim happened ~`2.24s` after the earliest lease expiry rather than immediately at `T+3.5s`.
- **`18:28:12.306Z` (consumer log):** consumer begins receiving B's published records (`Processed 1 Kafka record(s)` batches).
- **`18:28:16.842Z` (consumer log last batch) / `18:28:16.882Z` (drain step):** all `200` outbox rows reach `PUBLISHED` at `killToAllOutboxPublishedMillis = 12316`. Summing the consumer log's `Processed N Kafka record(s)` lines gives **201 records consumed and offset-committed across 197 batches** — exactly matching the `201` physical Kafka records counted by the independent topic scan.

Consumer, Kafka physical copies and Phase 1 verifier:

| Metric | Measured value |
| --- | --- |
| `physicalKafkaRecordsForBatch` / `kafkaDistinctEventIds` / `kafkaUnknownEventIdsForCorrelation` / `extraPhysicalKafkaCopies` | `201` / `200` / `0` / `1` |
| `consumerBusinessEffectRows` / `consumerDistinctBusinessEffectEventIds` / `consumerProcessedMatchingBatchIds` | `200` / `200` / `200` |
| `consumerInboxRows` / `consumerProcessedInboxRows` / `consumerDeadLetterRows` | `200` / `200` / `0` |
| `consumerGroupPartitionsCaughtUp` | `3` (of `3`) |
| `verifierExpected` / `verifierMissing` / `verifierDuplicates` | `200` / `0` / `1` |
| `verifierOrderingIssues` / `verifierUnexpected` / `verifierOutsideRetention` | `0` / `0` / `0` |
| `verifierReliable` / `verifierExitCode` / `verifierVerdict` / `verifierRawVerdict` | `false` / `1` / `FAIL` / `FAIL` |
| `cleanupPerformed` | `true` |

Why `publishedBeforeKill = 5` and `workerADistinctClaimedEvents = 100` still add up with `201` physical Kafka records:

- A published **6** events to Kafka (`5` marked `PUBLISHED` + `1` left `CLAIMED`).
- B published **195** events to Kafka (`95` reclaimed `CLAIMED` rows, one of which was that already-published #6, plus the `100` fresh `PENDING` rows that A had never claimed).
- Total `outbox_events` rows = `5` (published only by A) + `195` (published by B; one of those 195 also had A's earlier physical copy) = `200` rows → `200` `EVENT_PUBLISHED` rows, `200` `consumer_inbox` rows, `200` business effects.
- Total physical Kafka records = `6` (from A) + `195` (from B) = `201` (`extraPhysicalKafkaCopies = 1`). `ReliabilityVerifier` therefore reports `Duplicates: 1` / `FAIL` truthfully.

Cleanup and environment verification after this run: `--cleanup` deleted the run's outbox/history/inbox/projection rows and worker A/B heartbeat rows, removed consumer group offsets (`remainingGroupOffsets = 0`), and deleted topic `lyapunov-crash-5aa296f3bdcb`. Independent post-run SQL and `kafka-topics.sh --list` checks confirmed **0** remaining rows for the run's IDs in all five tables, **0** `lyapunov-crash-*` topics, all **300** pre-existing `PUBLISHED` outbox rows untouched, `chaos_commands` untouched, and `lyapunov-worker` running unpaused.

Test coverage:

- `WorkerCrashRecoveryEvidenceCliTest` — `--help` without infrastructure, invalid arguments/cross-field ranges (including invalid options combined with `--help`) returning `2` before infra access, coherent small-batch options with `--help` returning `0`, `countPrematureReclaims` boundary/tolerance/unknown-key/negative-tolerance behavior, and `resolveClasspath` override/fallback behavior.
- `WorkerCrashRecoveryEvidenceIntegrationTest` — two end-to-end tests against real Testcontainers `postgres:16-alpine` and `apache/kafka:3.7.0` (`SchemaBootstrap.apply`): (1) hard-kill recovery without `--cleanup` asserting exit `0`, every step `PASS`, `chaos_commands` count unchanged, all ~60 metrics and independent SQL cross-checks (all outbox rows `PUBLISHED`, `EVENT_PUBLISHED` count, B's distinct `EVENT_CLAIMED` IDs ≥ abandoned count, inbox/projection/DLQ counts, A's heartbeat still `RUNNING` with A's `instance_id`, and all 3 log files present); (2) `--cleanup` run asserting `cleanupPerformed = true`, scoped deletion of every run row/group offset/topic while pre-inserted sentinel `outbox_events` and `worker_heartbeats` rows survive untouched.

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
- `consumer-inbox-dedup.json` / `consumer-inbox-dedup.md` — real consumer inbox deduplication experiment (4 physical deliveries of one event ID across 4 consumer instances absorbed into 1 business-work execution, plus distinct-event control).
- `worker-crash-recovery.json` / `worker-crash-recovery.md` — worker hard-kill (`Process.destroyForcibly()`) and lease-based recovery experiment (95 unexpired abandoned claims reclaimed with rotated claim tokens after expiry into a fresh worker process, 201 physical Kafka copies for 200 distinct events absorbed into 200 inbox business effects).
- `worker-crash-recovery-worker-a.log`, `worker-crash-recovery-worker-b.log`, `worker-crash-recovery-consumer.log` — stdout/stderr of the hard-killed worker A JVM, restarted worker B JVM and continuous consumer JVM from the worker crash experiment.
- `inbox-load-benchmark.md` — database persistence benchmark results and caveats.
- `reliability-metrics.prom` — text exposition sample from the reliability metrics exporter.

See [LOAD_TESTING_AND_FAILURE_INJECTION.md](LOAD_TESTING_AND_FAILURE_INJECTION.md) for the benchmark method.

---

## Operator fault CLI

Faults can also be injected manually into running Compose services. The command channel is PostgreSQL, so it reaches processes other than the CLI itself:

```bash
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.chaos.ChaosCli status
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.chaos.ChaosCli arm BROKER_OUTAGE 5000 --by operator
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.chaos.ChaosCli clear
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
