# LYAPUNOV inbox persistence benchmark

- Generated: 2026-12-21T16:27:08.3728640Z
- Java: java version "26.0.1" 2026-04-21
- PostgreSQL: 16.15
- Logical processors: 16
- Artifact: target\lyapunov-0.1.0-SNAPSHOT-all.jar
- Method: 3 runs per configuration, medians reported; isolated lyapunov_benchmark_events table; each run cleaned up.

## Results (median of 3 runs)

| Configuration | Events | Writers | Duplicate rate | Failure rate | Throughput ops/s | p50 ms | p95 ms | p99 ms | SQL/worker errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| single-writer baseline | 5000 | 1 | 0 | 0 | 341.58 | 2.765 | 4.289 | 5.485 | 0 |
| 8-writer baseline | 5000 | 8 | 0 | 0 | 2278.71 | 3.188 | 4.408 | 5.176 | 0 |
| 8-writer with duplicates | 5000 | 8 | 0.1 | 0 | 2393.44 | 3.156 | 4.488 | 5.718 | 0 |

## Interpretation

- This measures PostgreSQL inbox persistence only: unique inserts, duplicate suppression and transaction latency. It is not end-to-end Kafka throughput.
- Injected failures are skipped attempts, deliberately excluded from SQL latency. They are not process crashes or network partitions.
- Real process failure, retry and restart recovery evidence is in real-process-failure-recovery.json and .md.
- Raw output for all nine runs is in inbox-load-benchmark-runs.txt.

