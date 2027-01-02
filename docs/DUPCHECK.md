# `lyapunov dupcheck` — single-record idempotency check

`lyapunov dupcheck` is an operator diagnostic that replays **one** Kafka record and checks whether a caller-supplied read-only SQL query observes a duplicate side effect. It is intended for local/test stacks while investigating consumer idempotency — it deliberately injects a real duplicate into your topic.

> This is a diagnostic, not a proof of exactly-once processing. LYAPUNOV provides at-least-once delivery with transactional inbox deduplication; `dupcheck` checks one observable query only.

## Requirements

- Kafka bootstrap server on `localhost`, `127.0.0.1`, or `::1` (every host in a comma-separated list must be local). Remote brokers are refused with exit code `2` before any Kafka or database IO.
- PostgreSQL JDBC URL, database user, and one read-only `SELECT` statement.
- Database password supplied through an environment variable (`--password-env`, default `LYAPUNOV_DB_PASSWORD`). There is no password CLI flag.

## Usage

```powershell
$env:LYAPUNOV_DB_PASSWORD = 'local-demo-password'

lyapunov dupcheck `
  --topic lyapunov.events `
  --partition 0 `
  --offset 12 `
  --group lyapunov-consumer `
  --jdbc-url 'jdbc:postgresql://127.0.0.1:5432/lyapunov' `
  --db-user lyapunov `
  --query "SELECT event_id, count(*) AS effects FROM consumer_processed_events WHERE event_id = '...' GROUP BY event_id"
```

Options:

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| `--topic` | yes | — | Topic containing the record |
| `--partition` | yes | — | Partition number (>= 0) |
| `--offset` | yes | — | Record offset (>= 0) |
| `--group` | yes | — | Consumer group expected to process the duplicate |
| `--jdbc-url` | yes | — | PostgreSQL JDBC URL |
| `--db-user` | yes | — | Database user |
| `--query` | yes | — | One deterministic read-only `SELECT` (no semicolons) |
| `--bootstrap-servers` | no | `KAFKA_BOOTSTRAP_SERVERS` or `localhost:9092` | Comma-separated local Kafka brokers |
| `--password-env` | no | `LYAPUNOV_DB_PASSWORD` | Environment variable containing the password |
| `--commit-timeout-seconds` | no | `20` | Time to wait for the group to commit past the new copy |
| `--settle-millis` | no | `500` | Delay after commit before re-running the query |

### Finding the partition and offset

`dupcheck` needs the exact `--partition` and `--offset` of the record your consumer processed:

- **Your consumer's own tracking**, if it stores topic/partition/offset next to processed events.
- **Read the topic with offsets printed** (works for any consumer):

  ```bash
  kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic <topic> \
    --partition 0 --offset 0 --max-messages 5 \
    --property print.partition=true --property print.offset=true
  ```

  Single-partition topics (the common local case) start at partition `0`; for multi-partition topics, repeat per partition (`kafka-topics.sh --describe` lists them) or derive the partition from the record key under the default partitioner.
- **Confirm the group consumed it:** `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group <group>` — `CURRENT-OFFSET` for the partition must be greater than your `--offset` (dupcheck enforces this before republishing). Note Zookeeper-coordinated clients (for example pykafka's `BalancedConsumer`) may show no active Kafka members here even while processing.

## Flow

1. Validate that all bootstrap hosts are local and that `--query` is a single `SELECT`. Every query runs on a JDBC connection with `autoCommit=false` and `setReadOnly(true)`, and is **rolled back** before the connection is closed. Run the query → `before`.
2. If `before` has no rows, or **every value in `before` is `0` or `NULL`**, stop with `INCONCLUSIVE` (do not republish).
3. Check `--group`'s committed offset for `(topic, partition)`. If there is no committed offset or it is **not greater than the original `--offset`**, stop with `INCONCLUSIVE` (do not republish) — the group has not been shown to have processed the original record.
4. Read the exact `(topic, partition, offset)` record with a separate, non-committing reader group. If the record is missing, stop with `INCONCLUSIVE` (no republish).
5. Republish the record to the same topic and partition with the identical key, value, and all headers (`acks=all`, idempotent producer). **The copy is appended at a new offset (`newOffset`), not at `--offset`.**
6. Poll `listConsumerGroupOffsets(group)` until the committed offset for that partition is `> newOffset`, or until `--commit-timeout-seconds` elapses.
7. Wait `--settle-millis`, re-run the query (same read-only, rolled-back transaction handling) → `after`.
8. Decide the verdict. If the after result differs from before, the verdict is `FAIL` — including when the commit past the new offset could not be confirmed within the timeout (the reason states the commit was not observed). `PASS` requires both an unchanged result **and** a confirmed commit past the new offset; an unchanged result without a confirmed commit is `INCONCLUSIVE`.

## Verdicts and exit codes

| Verdict | Exit | Meaning |
| --- | --- | --- |
| `PASS` | `0` | `before` and `after` are identical and the group committed past the new offset |
| `FAIL` | `1` | `before` and `after` differ — the duplicate produced an observable change. `FAIL` is also returned when the change is observable but the group commit past the new offset could not be confirmed (the reason states the commit was not observed) |
| `INCONCLUSIVE` | `3` | `before` had no rows or only `0`/`NULL` values, the group had not committed past `--offset`, the source record was missing, or the group did not commit past the new copy in time **and** the result was unchanged (processed-idempotently and never-processed look identical) |
| error | `2` | Invalid invocation, non-local broker, missing password env, or IO failure |

The command writes one JSON object to stdout containing `verdict`, `reason`, `topic`, `partition`, `offset`, `group`, `newOffset`, `committedOffset`, `commitPassedNewOffset`, `before`, and `after`. `before` and `after` contain `columns` and `rows` (row values as strings, `null` preserved). `after` is the freshly queried result whenever a duplicate was published (including when commit timed out); on an `INCONCLUSIVE` returned before republishing, `after` repeats `before`. Errors are written to stderr.

`dupcheck` never returns `PASS` if the source record is missing, `before` has no rows or contains only `0`/`null` values, the group has not committed past the original `--offset` before the replay, or the group does not commit past the duplicated record within the timeout.

## Limits

- **The copy gets a new offset.** `dupcheck` appends a new record to the topic/partition (`newOffset`); it does **not** overwrite `--offset`. Consumers that deduplicate by `(partition, offset)` or by topic offset ranges — instead of an event ID — will treat the copy as a new record and can therefore **FAIL**.
- **Every consumer group on the topic receives the copy.** Kafka consumers are not isolated to `--group`: the duplicate is written to the topic, so **all consumer groups subscribed to that topic** will read and process the new offset (and could produce their own duplicate side effects), not just `--group`. Only run `dupcheck` against topics where that blast radius is acceptable.
- **The check only sees what the `SELECT` sees.** Side effects in other tables, external systems (email, payments, HTTP), or unqueried rows are not examined. Use a deterministic query with `ORDER BY` when row order matters. A query such as `count(*)` returning `0` is treated as `INCONCLUSIVE`, because `0 → 0` cannot distinguish idempotency from "no effect observed".
- **Consumers that rarely commit may yield `INCONCLUSIVE`.** Clients that commit only on close/rebalance or on long auto-commit intervals (for example Zookeeper-coordinated consumers such as pykafka's `BalancedConsumer`) may process the duplicate — visible in `after` — without the group commit advancing in time. An observable change still returns `FAIL` (with the reason noting the commit was not observed); an unchanged result stays `INCONCLUSIVE`.
- **A commit is a progress signal, not proof of completed work.** A consumer that commits its offset before finishing its database write or external side effect can produce a **false PASS**. The `--settle-millis` delay is a heuristic, not a barrier. Requiring the committed offset to exceed `--offset` before replay helps rule out groups that never saw the original record, but does not remove the false-PASS risk for consumers that commit too early.
- **One record, one partition.** Other records arriving on the same partition, concurrent writers, or other changes to the queried tables during the run can change `after` and cause a false `FAIL`.
- **The duplicate is real and persisted.** `dupcheck` appends a copy to Kafka; read-only SQL transactions rolled back on the check side do not stop the consumer groups themselves from writing side effects.
- **Localhost brokers only** in this first version.
