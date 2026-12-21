# LYAPUNOV inbox persistence benchmark

- Generated: 2026-12-21T17:13:02.2810251Z
- Java: openjdk version "21.0.10" 2026-01-20 | OpenJDK Runtime Environment JBR-21.0.10+1-1163.110-jcef (build 21.0.10+1-b1163.110)
- PostgreSQL: 16.15
- Logical processors: 16
- Artifact: target\lyapunov-0.1.0-SNAPSHOT-all.jar
- Method: 3 runs per configuration, medians reported; isolated lyapunov_benchmark_events table; each run cleaned up.

## Results (median of 3 runs)

| Configuration | Events | Writers | Duplicate rate | Failure rate | Throughput ops/s | p50 ms | p95 ms | p99 ms | SQL/worker errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| single-writer baseline | 5000 | 1 | 0 | 0 | 287.36 | 2.926 | 5.983 | 14.066 | 0 |
| 8-writer baseline | 5000 | 8 | 0 | 0 | 1708.3 | 3.943 | 7.776 | 11.717 | 0 |
| 8-writer with duplicates | 5000 | 8 | 0.1 | 0 | 1715.32 | 3.731 | 8.286 | 15.942 | 0 |

## Interpretation

- This measures PostgreSQL inbox persistence only: unique inserts, duplicate suppression and transaction latency. It is not end-to-end Kafka throughput.
- Injected failures are skipped attempts, deliberately excluded from SQL latency. They are not process crashes or network partitions.
- Real process failure, retry and restart recovery evidence is in real-process-failure-recovery.json and .md.
- Publish-window crash and duplicate-delivery evidence is in publish-window-dedup.json and .md.
- Raw output for all nine runs is in inbox-load-benchmark-runs.txt.
