# Dead-letter queue operations

LYAPUNOV has two dead-letter stores:

1. **Outbox dead events** (`outbox_events` with status `DEAD`): events the relay
   worker could not publish to Kafka after `LYAPUNOV_WORKER_MAX_RETRIES`.
2. **Consumer dead letters** (`consumer_dead_letters`): Kafka records whose
   metadata is permanently invalid or whose business processing failed
   `LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS` times. The table records
   `consumer_name`, `topic`, `partition_id`, `message_offset`, `record_key`,
   `record_value`, `record_headers`, `attempts`, `error_type`, `error_message`,
   `status` (`OPEN`, `REPLAYED`, `SKIPPED`), and resolution/timestamp fields.

Outbox dead-event operations remain local CLI tooling requiring direct database access. Consumer dead letters are available both through the authenticated Reliability REST API (and the unified `lyapunov consumer-dead-letters ...` CLI) and through the standalone `ConsumerDeadLetterCli` for local direct database/Kafka access.

## Configure database access

Set these environment variables in the same PowerShell session used to run Java:

```powershell
$env:LYAPUNOV_JDBC_URL = "jdbc:postgresql://localhost:5432/lyapunov"
$env:LYAPUNOV_DB_USER = "postgres"
$env:LYAPUNOV_DB_PASSWORD = "your-local-password"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
```

Use the credentials configured in your local Docker Compose environment. Do not commit credentials.

## Build and prepare the classpath

```powershell
.\mvnw.cmd -B -ntp clean verify
.\mvnw.cmd -q dependency:build-classpath "-Dmdep.outputFile=target\classpath.txt"
$classpath = "target\classes;" + (Get-Content target\classpath.txt -Raw)
```

You can also run either CLI from the shaded jar produced by the build: in PowerShell set `$jar = (Get-Item target\*-all.jar).FullName` and run `java -cp $jar <main-class> ...`; in bash set `JAR=$(ls target/*-all.jar)` and run `java -cp "$JAR" <main-class> ...`.

---

## Outbox dead events (`DeadLetterQueueCli`)

LYAPUNOV stores terminal delivery failures in `outbox_events` with status `DEAD`.
Legacy rows with status `FAILED` are also visible to the operator listing command.

List supports a page size from 1 to 500 and a zero-based offset:

```powershell
java -cp $classpath com.lyapunov.cli.DeadLetterQueueCli list
java -cp $classpath com.lyapunov.cli.DeadLetterQueueCli list 25 0
java -cp $classpath com.lyapunov.cli.DeadLetterQueueCli list 25 25
```

Copy an event UUID from the list output. Record a meaningful operator ID and reason:

```powershell
java -cp $classpath com.lyapunov.cli.DeadLetterQueueCli retry "<event-uuid>" "operator-1" "Fixed downstream mapping"
```

Or explicitly skip an event:

```powershell
java -cp $classpath com.lyapunov.cli.DeadLetterQueueCli skip "<event-uuid>" "operator-1" "Approved by incident review"
```

Retry resets the retry counter and requeues the event. Skip marks the event `SKIPPED`, allowing later sequence numbers for that aggregate to proceed. Both actions are transactional and recorded in `event_history`.

Operational cautions:

- Inspect the event and its downstream failure before retrying.
- Use `skip` only after an explicit business/operator decision; it changes aggregate progression.
- The CLI does not delete events or event history.
- Delivery remains at-least-once. A successful retry can still be observed more than once downstream; consumers should be idempotent.

---

## Consumer dead letters (unified CLI / REST API / standalone CLI)

The unified CLI routes through the authenticated Reliability API and uses the
API token subject as `resolution_operator`. It requires the `dlq:operator` scope:

```powershell
$env:LYAPUNOV_API_TOKEN = "local-demo-token"
lyapunov consumer-dead-letters list --status OPEN --limit 50
lyapunov consumer-dead-letters show <dead-letter-id>
lyapunov consumer-dead-letters replay <dead-letter-id> --reason "Fixed downstream bug"
lyapunov consumer-dead-letters skip <dead-letter-id> --reason "Approved by incident review"
```

Equivalent REST calls:

```text
GET  /api/v1/consumer-dead-letters?status=OPEN&limit=50&offset=0
GET  /api/v1/consumer-dead-letters/{id}
POST /api/v1/consumer-dead-letters/{id}/replay   {"reason":"Fixed downstream bug"}
POST /api/v1/consumer-dead-letters/{id}/skip     {"reason":"Approved by incident review"}
```

All four routes require `Authorization: Bearer <token>` or `X-API-Key: <token>`
with `dlq:operator`. Mutations are audited with the authenticated principal;
`requestedBy`/`operator` fields in request bodies cannot override it.

The standalone `ConsumerDeadLetterCli` below is for local direct database/Kafka
operation without the REST API. It prints JSON so operators can inspect, replay, or skip
consumer dead letters. Only `OPEN` rows can be replayed or skipped; every
resolution records `status`, `resolution_operator`, `resolution_reason`, and
`resolved_at`, so a row is never silently lost or resolved twice.

Inspect newest first, optionally filtered by status, or show a single row:

```powershell
java -cp $classpath com.lyapunov.cli.ConsumerDeadLetterCli list --status OPEN --limit 50
java -cp $classpath com.lyapunov.cli.ConsumerDeadLetterCli show <dead-letter-id>
```

Replay republishes the original `record_key`, `record_value`, and UTF-8
`record_headers` to the original `topic`/`partition`, then marks the row
`REPLAYED`. Valid `lyapunov-event-id` and `lyapunov-event-type` headers are
required, because the transactional inbox uses them to deduplicate the replay:

```powershell
java -cp $classpath com.lyapunov.cli.ConsumerDeadLetterCli replay <dead-letter-id> --operator "operator-1" --reason "Fixed downstream bug"
```

If publishing fails, the row stays `OPEN` for another attempt. Replay is
at-least-once: already-processed events are absorbed by the consumer inbox,
while genuinely new events are processed once.

Skip marks an `OPEN` row `SKIPPED` without publishing to Kafka. Use it for
permanently invalid records (for example, headers that cannot be replayed) or
after an explicit business decision to discard the event:

```powershell
java -cp $classpath com.lyapunov.cli.ConsumerDeadLetterCli skip <dead-letter-id> --operator "operator-1" --reason "Approved by incident review"
```

Operational cautions:

- A freshly dead-lettered Kafka record is `OPEN`. If the same record is later
  redelivered by Kafka and fails again, `JdbcInboxProcessor` increments
  `attempts` and resets `status` to `OPEN` with cleared resolution fields.
- Resolved rows still count in `consumer_dead_letters` history. Prometheus
  `lyapunov_consumer_dead_letters_total` and reliability snapshots count only
  `OPEN` rows, so resolving a dead letter clears the outstanding DLQ signal.
- Skip is a status decision only. The consumer normally committed the Kafka
  offset when it created the dead letter, so the original record remains in
  the topic only until Kafka retention expires.
