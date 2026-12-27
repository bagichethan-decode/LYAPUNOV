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

## Flow

1. Validate that all bootstrap hosts are local and that `--query` is a single `SELECT`, then open the JDBC connection with `setReadOnly(true)` and execute the query → `before`.
2. If `before` has no rows, stop with `INCONCLUSIVE` (no republish).
3. Read the exact `(topic, partition, offset)` record with a separate, non-committing reader group. If the record is missing, stop with `INCONCLUSIVE` (no republish).
4. Republish the record to the same topic and partition with the identical key, value, and all headers (`acks=all`, idempotent producer), and record the `newOffset` returned by Kafka.
5. Poll `listConsumerGroupOffsets(group)` until the committed offset for that partition is `> newOffset`, or until `--commit-timeout-seconds` elapses.
6. Wait `--settle-millis`, re-run the query → `after`.
7. Decide the verdict.

## Verdicts and exit codes

| Verdict | Exit | Meaning |
| --- | --- | --- |
| `PASS` | `0` | `before` and `after` are identical and the group committed past the new offset |
| `FAIL` | `1` | `before` and `after` differ — the duplicate produced an observable change |
| `INCONCLUSIVE` | `3` | `before` had no rows, the source record was missing, or the group did not commit past the new copy in time |
| error | `2` | Invalid invocation, non-local broker, missing password env, or IO failure |

The command writes one JSON object to stdout containing `verdict`, `reason`, `topic`, `partition`, `offset`, `group`, `newOffset`, `committedOffset`, `commitPassedNewOffset`, `before`, and `after`. `before` and `after` contain `columns` and `rows` (row values as strings, `null` preserved); `after` is always reported, including on `INCONCLUSIVE`. Errors are written to stderr.

`dupcheck` never returns `PASS` if the source record is missing, the query returns no rows, or the consumer group does not commit past the duplicated record within the timeout.

## Limits

- **The check only sees what the `SELECT` sees.** Side effects in other tables, external systems (email, payments, HTTP), or unqueried rows are not examined. Use a deterministic query with `ORDER BY` when row order matters.
- **A commit is a progress signal, not proof of completed work.** A consumer that commits its offset before finishing its database write or external side effect can produce a **false PASS**. The `--settle-millis` delay is a heuristic, not a barrier.
- **One record, one partition, one group.** Other records arriving on the same partition, concurrent writers, or other changes to the queried tables during the run can change `after` and cause a false `FAIL`.
- **The duplicate is real.** `dupcheck` appends a copy to Kafka; only run it against local/test topics where a duplicate delivery is acceptable.
- **Localhost brokers only** in this first version.
