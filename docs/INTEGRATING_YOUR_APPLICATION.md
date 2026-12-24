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

java -cp target/lyapunov-0.1.1-all.jar \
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
java -cp target/lyapunov-0.1.1-all.jar \
  com.lyapunov.sample.SampleOrderCli demo-atomicity
```

This creates one committed order + outbox event pair, then intentionally fails before commit on a second order. The JSON result verifies that the committed pair exists in both `sample_orders` and `outbox_events`, while the failed pair exists in neither.

### Create an order and watch it flow through Kafka

```bash
java -cp target/lyapunov-0.1.1-all.jar \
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

Run the live verifier to compare `outbox_events` with Kafka headers:

```bash
docker compose run --rm --no-deps \
  -e JAVA_MAIN_CLASS=com.lyapunov.verifier.ReliabilityVerifier \
  consumer
```

## Local/demo-only scope

The Compose stack uses a development database password, unauthenticated HTTP APIs, plaintext single-node Kafka, and loopback-only host port bindings. It is intended for local development and reliability experiments only. See [KNOWN_LIMITATIONS](../README.md#known-limitations) and [INFRASTRUCTURE.md](INFRASTRUCTURE.md) before considering any deployment beyond localhost.
