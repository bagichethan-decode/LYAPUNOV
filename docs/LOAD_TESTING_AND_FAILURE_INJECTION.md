# LYAPUNOV load testing and failure injection

## Scope

`InboxLoadBenchmark` measures concurrent PostgreSQL insert throughput and transaction latency against an isolated `lyapunov_benchmark_events` table. It does not claim to measure end-to-end Kafka delivery, relay throughput, or consumer acknowledgement latency. The real consumer path is wired (`KafkaInboxConsumerCli` / Compose `consumer` service), but end-to-end throughput is not measured by this database-only benchmark. For real process failure and recovery evidence, use [RELIABILITY_EVIDENCE.md](RELIABILITY_EVIDENCE.md).

The benchmark table is separate from the production outbox and consumer inbox tables. Each run receives a UUID `run_id`, allowing results to be inspected and removed independently.

## Prerequisites

- Docker Compose PostgreSQL service is running (`docker compose up -d postgres`, or your existing compose service name).
- The shaded jar has been built: `./mvnw -DskipTests package` or `.\mvnw.cmd -DskipTests package`.
- `./mvnw clean verify` succeeds.

Set the connection variables (adjust credentials/port to match your local compose file):

```powershell
$env:LYAPUNOV_JDBC_URL = "jdbc:postgresql://localhost:5432/lyapunov"
$env:LYAPUNOV_DB_USER = "lyapunov"
$env:LYAPUNOV_DB_PASSWORD = "password"
```

Run the benchmark with the single shaded jar:

```powershell
.\mvnw.cmd -q -DskipTests package
java -cp "target\lyapunov-0.2.0-all.jar" com.lyapunov.benchmark.InboxLoadBenchmark --events 10000 --concurrency 8 --duplicate-rate 0.10 --failure-rate 0
```

Linux/macOS/WSL:

```bash
./mvnw -q -DskipTests package
java -cp target/lyapunov-0.2.0-all.jar com.lyapunov.benchmark.InboxLoadBenchmark --events 10000 --concurrency 8 --duplicate-rate 0.10 --failure-rate 0
```

Use Java 21 for representative numbers so measurements match the CI JDK (`.github/workflows/ci.yml`). The committed report and raw runs were regenerated on Java 21.

Run a baseline first with `--failure-rate 0`. Then vary one parameter at a time:

```powershell
java -cp "target\lyapunov-0.2.0-all.jar" com.lyapunov.benchmark.InboxLoadBenchmark --events 50000 --concurrency 1 --duplicate-rate 0 --failure-rate 0
java -cp "target\lyapunov-0.2.0-all.jar" com.lyapunov.benchmark.InboxLoadBenchmark --events 50000 --concurrency 4 --duplicate-rate 0 --failure-rate 0
java -cp "target\lyapunov-0.2.0-all.jar" com.lyapunov.benchmark.InboxLoadBenchmark --events 50000 --concurrency 8 --duplicate-rate 0.10 --failure-rate 0
java -cp "target\lyapunov-0.2.0-all.jar" com.lyapunov.benchmark.InboxLoadBenchmark --events 50000 --concurrency 8 --duplicate-rate 0.10 --failure-rate 0.02
```

## Metrics

- `throughput_ops_per_sec`: requested operations divided by wall-clock duration.
- `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`: nearest-rank percentiles of measured per-attempt database transaction latency.
- `inserted`: newly persisted unique event keys.
- `duplicates`: operations ignored by the unique primary key.
- `injected_failures`: deliberate attempts skipped before SQL execution.
- `sql_or_worker_errors`: unexpected SQL or worker errors.

Injected failures are a deterministic category of skipped attempts, not simulated process crashes or database outages. Do not combine them with baseline throughput comparisons. The benchmark uses a per-run unique namespace, so repeated runs do not conflict with earlier runs.

## Cleanup

The program prints a run-specific cleanup statement. Review the UUID, then execute only that statement against the benchmark table:

```sql
DELETE FROM lyapunov_benchmark_events WHERE run_id = '<run-id-from-output>';
```

Do not truncate the table; that would remove other benchmark runs.

## Experimental discipline

1. Record machine, Java version, PostgreSQL version, Docker resource limits, event count, concurrency, duplicate rate, and failure rate.
2. Run each configuration at least three times; compare medians rather than selecting the best run.
3. Keep database/container settings constant when comparing commits.
4. Report p50/p95/p99 alongside throughput; throughput alone hides tail latency.
5. Do not claim exactly-once delivery or end-to-end performance from this database-only benchmark.
6. This benchmark does not simulate a worker crash, Kafka broker outage, or consumer offset replay. The real-process harness in [RELIABILITY_EVIDENCE.md](RELIABILITY_EVIDENCE.md) exercises injected application-level publisher failures, worker process crashes, and consumer offset replay; stopping or isolating the Kafka broker is a separate infrastructure experiment.
