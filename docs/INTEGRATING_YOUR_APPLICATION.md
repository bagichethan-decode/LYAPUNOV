# Integrating your application with LYAPUNOV

## The integration boundary (read this first)

LYAPUNOV is a **reliability engineering and demonstration platform**: a working transactional-outbox relay, an idempotent Kafka inbox consumer, fault-injection hooks, and repeatable real-process evidence harnesses. It is **not** a drop-in service that can atomically save your business data and enqueue an event for an arbitrary separate application database.

`POST /api/v1/events` writes an `outbox_events` row in **LYAPUNOV's own PostgreSQL transaction**. If your application saves an order in a different database and then calls that endpoint, the two writes are **not atomic**: the order can commit while the event fails, or the event can commit while the order fails. That is the classic dual-write problem.

There are three honest ways to integrate:

| Integration shape | Atomic save + enqueue? | How |
| --- | --- | --- |
| **Same PostgreSQL database** (recommended for adopting LYAPUNOV's engine) | **Yes** | Your application opens one JDBC connection, disables auto-commit, writes its business rows, calls `OutboxRepository.enqueue(connection, ...)`, and commits once. |
| **Separate business database** | **Not through LYAPUNOV's REST API** | Implement your own transactional outbox table in that database and relay it into Kafka/LYAPUNOV, or move the business write into the same PostgreSQL database as LYAPUNOV. |
| **REST API / CLI demo** | **No** | Use `POST /api/v1/events` or `lyapunov events create` to inject standalone test events for failure experiments and verification. |

The runnable example below implements the first shape.

## Single-transaction example (same PostgreSQL database)

`OutboxRepository.enqueue(Connection, ...)` takes a **caller-owned connection** with auto-commit disabled. It allocates the per-aggregate sequence number under a transaction-scoped PostgreSQL advisory lock, inserts `outbox_events`, and records `EVENT_ENQUEUED` in `event_history` on that same connection.

```java
DataSource dataSource = ...; // your application's PostgreSQL DataSource
OutboxRepository outbox = new OutboxRepository(dataSource);

try (Connection connection = dataSource.getConnection()) {
    connection.setAutoCommit(false);
    try {
        // 1. Your own business write.
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO sample_orders (order_id, amount_cents) VALUES (?, ?)")) {
            insert.setString(1, orderId);
            insert.setLong(2, amountCents);
            insert.executeUpdate();
        }

        // 2. Outbox write on the SAME connection and transaction.
        String payload = "{\"orderId\":\"" + orderId
            + "\",\"amountCents\":" + amountCents + "}";
        outbox.enqueue(
            connection,
            "SAMPLE_ORDER",
            orderId,
            "SAMPLE_ORDER_CREATED",
            payload
        );

        // 3. One commit makes both durable, or one rollback removes both.
        connection.commit();
    } catch (SQLException | RuntimeException failure) {
        connection.rollback();
        throw failure;
    }
}
```

The complete implementation is in [`src/main/java/com/lyapunov/sample/SampleOrderStore.java`](../src/main/java/com/lyapunov/sample/SampleOrderStore.java), with atomic commit and rollback coverage in [`SampleOrderStoreTest.java`](../src/test/java/com/lyapunov/sample/SampleOrderStoreTest.java).

### Consumer side

The bundled `lyapunov-consumer` inserts `(consumer_name, event_id)` into `consumer_inbox` and writes `consumer_processed_events` inside the same JDBC transaction, then commits the Kafka offset. Delivery from Kafka remains **at-least-once**; deduplication is per `(consumer_name, event_id)` in PostgreSQL. Any additional consumer you write must implement its own idempotency — LYAPUNOV does not make arbitrary external side effects exactly-once.

## External side effects at the SDK boundary (read before production use)

LYAPUNOV's SDK boundary is **database transactions plus Kafka headers**. `OutboxRepository.enqueue(connection, ...)` makes *your database row + outbox row* atomic; `JdbcInboxProcessor.process(...)` makes *your inbox row + database projection* atomic. Neither can include a write to an external system in the same transaction:

| Side effect | Inside LYAPUNOV's transaction? | What you must do |
| --- | --- | --- |
| PostgreSQL rows in the same database | **Yes** | Write on the `Connection` passed to `OutboxRepository.enqueue` or `InboxWork.execute`. |
| Publishing to LYAPUNOV's Kafka topic | **Eventually, at-least-once** | Relay worker retries with lease fencing; consumers must deduplicate. |
| HTTP webhook, REST call to another service | **No** | Use a provider idempotency key derived from `(consumerName, eventId)` plus a local side-effect ledger. |
| Email / SMS / push notification | **No** | Deduplicate on a deterministic message ID; accept or explicitly tolerate duplicate delivery. |
| Payment charge, refund, ledger transfer | **No** | Require provider idempotency key, persist `UNKNOWN` on timeout, reconcile by provider transaction ID before retrying. |
| File upload, object storage, third-party queue | **No** | Use deterministic object/key names and a local completion record; verify before re-uploading. |

### Required pattern for non-transactional side effects

Treat each consumed event as an **intent with a stable identity** (`consumer_name` + `lyapunov-event-id` header). Never call an external API directly inside `InboxWork.execute` without a durable ledger and an idempotency key:

1. **Record the intent locally first.** In the same transaction as `consumer_inbox`, insert a row into your own `side_effect_ledger` table with a unique key `(consumer_name, event_id)`, status `PENDING`, and the deterministic `idempotency_key` you will send to the provider. Commit the inbox + ledger rows together.
2. **Call the provider with that idempotency key outside the DB transaction.** For example, send `Idempotency-Key: <sha256(consumerName + ":" + eventId)>` on a webhook or `X-Idempotency-Key` on a payment API. Use a bounded timeout.
3. **Persist the outcome.** On success, update the ledger to `SUCCEEDED` with the provider's transaction/message ID. On a definitive rejection, update to `FAILED` with the error. On timeout or network uncertainty, record `UNKNOWN` — **do not blindly retry** a payment or non-idempotent call without first checking the provider by its idempotency key or transaction ID.
4. **Retry safely.** Because the ledger row is unique per `(consumer_name, event_id)`, Kafka redelivery cannot start a second independent attempt. A crashed worker leaves the row `PENDING` or `UNKNOWN`; a sweeper resumes or reconciles it.
5. **Dead-letter and compensate.** After the configured attempt budget, `KafkaInboxConsumer` records the record in `consumer_dead_letters` (preserving all original headers, including `lyapunov-correlation-id`). Operators inspect, replay or skip via the authenticated REST API (`docs/DEAD_LETTER_OPERATIONS.md`). If a non-idempotent side effect may have occurred, compensate (refund/recall) rather than replay blindly.

Illustrative ledger schema and provider call:

```sql
CREATE TABLE side_effect_ledger (
    consumer_name     TEXT NOT NULL,
    event_id          UUID NOT NULL,
    idempotency_key   TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('PENDING','UNKNOWN','SUCCEEDED','FAILED')),
    provider_ref      TEXT,
    last_error        TEXT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer_name, event_id)
);
```

```java
// Inside InboxWork.execute(connection, record): only the local ledger + projection.
String key = sha256Hex(consumerName + ":" + eventId);
try (PreparedStatement stmt = connection.prepareStatement("""
        INSERT INTO side_effect_ledger (consumer_name, event_id, idempotency_key, status)
        VALUES (?, ?, ?, 'PENDING')
        ON CONFLICT (consumer_name, event_id) DO NOTHING
        """)) {
    stmt.setString(1, consumerName);
    stmt.setObject(2, eventId);
    stmt.setString(3, key);
    stmt.executeUpdate();
}

// Outside the transaction (after inbox commit): call the provider with `key`.
// Then update side_effect_ledger with SUCCEEDED / FAILED / UNKNOWN + provider_ref.
```

**Boundary summary:** LYAPUNOV gives you *atomic DB writes* and *at-least-once event delivery with deduplicated DB projections*. It deliberately does **not** promise exactly-once external side effects. Provider-level idempotency plus a caller-owned side-effect ledger is the only honest way to achieve that property.

For HTTP request tracing across this boundary, see [DISTRIBUTED_TRACING.md](DISTRIBUTED_TRACING.md): `X-Correlation-Id` flows into `lyapunov-correlation-id` on Kafka records, so your side-effect ledger and provider logs can carry the same identifier.

## Run the end-to-end sample locally

Start the local demo stack first (see [INSTALLATION.md](INSTALLATION.md)):

```bash
docker compose up --build -d
```

Build the shaded jar and add the sample's business table:

```bash
./mvnw -q -DskipTests package

export LYAPUNOV_JDBC_URL='jdbc:postgresql://localhost:5432/lyapunov'
export LYAPUNOV_DB_USER='lyapunov'
export LYAPUNOV_DB_PASSWORD='password'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'

java -cp target/lyapunov-0.2.0-all.jar \
  com.lyapunov.sample.SampleOrderCli init
```

PowerShell equivalents for the environment variables:

```powershell
$env:LYAPUNOV_JDBC_URL = 'jdbc:postgresql://localhost:5432/lyapunov'
$env:LYAPUNOV_DB_USER = 'lyapunov'
$env:LYAPUNOV_DB_PASSWORD = 'password'
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
```

### Prove atomic commit and rollback

```bash
java -cp target/lyapunov-0.2.0-all.jar \
  com.lyapunov.sample.SampleOrderCli demo-atomicity
```

This creates one committed order + outbox event pair, then intentionally fails before commit on a second order. The JSON result verifies that the committed pair exists in both `sample_orders` and `outbox_events`, while the failed pair exists in neither.

### Create an order and watch it flow through Kafka

```bash
java -cp target/lyapunov-0.2.0-all.jar \
  com.lyapunov.sample.SampleOrderCli create order-sample-1 1250
```

The relay worker publishes the outbox row to `lyapunov.events` with `lyapunov-*` headers, and the inbox consumer creates one row in `consumer_processed_events`:

```bash
docker compose exec -T postgres psql -U lyapunov -d lyapunov \
  -c "SELECT order_id, amount_cents FROM sample_orders ORDER BY created_at;"

docker compose exec -T postgres psql -U lyapunov -d lyapunov \
  -c "SELECT aggregate_id, sequence_number, status FROM outbox_events \
      WHERE aggregate_type = 'SAMPLE_ORDER' ORDER BY created_at;"

docker compose exec -T postgres psql -U lyapunov -d lyapunov \
  -c "SELECT consumer_name, event_id, aggregate_id, sequence_number \
      FROM consumer_processed_events \
      WHERE aggregate_type = 'SAMPLE_ORDER' ORDER BY processed_at;"
```

Run the live verifier to compare `outbox_events` with Kafka headers over retained Kafka history:

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  -e LYAPUNOV_VERIFIER_CORRELATION_ID=<your-correlation-id> \
  consumer
```

`ReliabilityVerifier` verifies **retained Kafka history only**: historical outbox rows provably older than their partition's Kafka retention frontier are reported under `Outside Kafka retention` rather than `Missing`. Events never confirmed `PUBLISHED` (`PENDING`/`CLAIMED`/`DEAD`) and events whose latest `EVENT_PUBLISHED` timestamp falls inside the retained window are still reported `Missing` when absent. Exit code is `0` only on `Verdict : PASS` (`RELIABLE : true`), `1` on `FAIL` or `INCONCLUSIVE` (when a partition's retention boundary cannot be trusted), and `2` on invalid arguments/configuration. Pass `LYAPUNOV_VERIFIER_CORRELATION_ID` so other applications' outbox rows on other topics do not count against your topic; see [RELIABILITY_EVIDENCE.md](RELIABILITY_EVIDENCE.md#retention-aware-live-verification) for exact timestamp inequalities, `--since` overrides, and limits.

## Local/demo-only scope

The default Compose stack uses a development database password, a loopback-only demo API token, plaintext single-node Kafka, and loopback-only host port bindings. It is intended for local development and reliability experiments only. For hardened deployment patterns (TLS/SASL, secrets, replication, backups, network policies, resource limits), see [PRODUCTION_DEPLOYMENT.md](PRODUCTION_DEPLOYMENT.md); see also [KNOWN_LIMITATIONS](../README.md#known-limitations) and [INFRASTRUCTURE.md](INFRASTRUCTURE.md).
