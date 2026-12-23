# Consumer Inbox, Deduplication and Dead Letters

## Transaction protocol

`JdbcInboxProcessor` executes these steps in one PostgreSQL transaction:

1. Insert `(consumer_name, event_id)` with `ON CONFLICT DO NOTHING`.
2. If no row was inserted, return `DUPLICATE` without invoking business work.
3. Execute business SQL using the exact same JDBC connection.
4. Set `processed_at` and commit.

If the callback fails, the inbox insert and business writes roll back together. A later broker redelivery can retry. If the database commits but the process crashes before acknowledging Kafka, the redelivery is identified as a duplicate. The primary key arbitrates concurrent deliveries of the same event for the same consumer.

## Running consumer

`KafkaInboxConsumerCli` is the long-running consumer process. Docker Compose runs
it as the `consumer` service:

```text
Kafka (lyapunov.events) -> KafkaInboxConsumer -> JdbcInboxProcessor (consumer_inbox)
                                              -> JdbcKafkaInboxWork (consumer_processed_events)
```

- Event metadata (`lyapunov-event-id`, `lyapunov-event-type`,
  `lyapunov-aggregate-type`, `lyapunov-aggregate-id`, `lyapunov-sequence`) is
  read from Kafka headers written by `KafkaEventPublisher`.
- `JdbcKafkaInboxWork` writes the `consumer_processed_events` projection on the
  inbox transaction connection, so the inbox row and projection commit or roll
  back together.
- Kafka offsets are committed only after the inbox transaction commits. If
  `commitSync` fails, the consumer rewinds the uncommitted records and retries
  redelivery without incrementing `consumer_dead_letters.attempts`; already
  committed inbox work is deduplicated rather than falsely dead-lettered.

Configuration (all optional except the database variables):

| Variable | Default | Meaning |
| --- | --- | --- |
| `LYAPUNOV_JDBC_URL` | required (fallback `LYAPUNOV_DB_URL`) | PostgreSQL URL |
| `LYAPUNOV_DB_USER`, `LYAPUNOV_DB_PASSWORD` | required | Database credentials |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka bootstrap servers |
| `LYAPUNOV_KAFKA_TOPIC` | `lyapunov.events` | Topic to consume |
| `LYAPUNOV_CONSUMER_GROUP_ID` | `lyapunov-consumer` | Kafka consumer group |
| `LYAPUNOV_CONSUMER_NAME` | `lyapunov-consumer` | Logical inbox identity |
| `LYAPUNOV_CONSUMER_POLL_TIMEOUT_MS` | `1000` | Poll timeout |
| `LYAPUNOV_CONSUMER_FAILURE_BACKOFF_MS` | `1000` | Sleep after a cycle error |
| `LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS` | `5` | Durable retry budget before dead-lettering |

## Poison-pill handling

Malformed records (missing/invalid `lyapunov-event-id` or `lyapunov-event-type`
headers) are dead-lettered immediately and their offset is committed.

Records with valid metadata whose business processing throws are retried. Each
failure is counted durably in `consumer_dead_letters.attempts` for the
`(consumer_name, topic, partition_id, message_offset)` key. While the attempt
count is below `LYAPUNOV_CONSUMER_MAX_BUSINESS_ATTEMPTS`, the transaction is
rolled back, the consumer seeks back, and the cycle raises the failure. Once the
budget is exhausted, the dead-letter row remains as the terminal record, the
offset is committed, and the partition continues with the next record.

`JdbcInboxProcessor` also captures UTF-8 Kafka headers in
`consumer_dead_letters.record_headers` and resets `status` to `OPEN` (clearing
resolution fields) if a dead letter is redelivered and fails again. Operators
can inspect, replay, or skip `OPEN` rows with `ConsumerDeadLetterCli`; see
[docs/DEAD_LETTER_OPERATIONS.md](DEAD_LETTER_OPERATIONS.md). Replay republishes
to Kafka with the original headers, so the transactional inbox absorbs duplicate
deliveries; skip records an audit decision without publishing.

## Schema

`docker/init.sql` is the single source of truth and includes `consumer_inbox`,
`consumer_dead_letters` and `consumer_processed_events`. `KafkaInboxConsumerCli`
applies it idempotently at startup via `SchemaBootstrap`. The matching migration
files are `V007__consumer_inbox.sql`, `V008__consumer_dead_letters.sql` and
`V009__consumer_dead_letter_operations.sql`.

`consumer_processed_events` is created by `docker/init.sql` /
`SchemaBootstrap` (there is no separate versioned migration for it yet).

Keep the consumer name stable across deployments. Retain inbox rows for at least
the maximum broker retention, replay, and redelivery horizon. Deleting them
sooner allows old events to execute again.

## Delivery semantics and scope

This provides effectively-once database business processing per
`(consumer_name, event_id)`, not end-to-end exactly-once delivery. Kafka remains
at-least-once. External side effects (HTTP calls, email, etc.) are not part of
the inbox transaction; use a separate idempotency key or outbox handoff for
those.
