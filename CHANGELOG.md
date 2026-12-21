# Changelog

All notable changes to LYAPUNOV are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Cross-process fault injection through the PostgreSQL `chaos_commands` table, with `lyapunov chaos arm|status|clear` and bounded automatic expiry.
- Fault hooks for broker outage, database outage, slow publish, worker crash, consumer stall and duplicate delivery.
- `WORKER_CRASH` exits the real worker OS process with code `70` after marking its heartbeat `STOPPED`.
- `ReliabilityEvidenceCli`, which launches a real worker process, injects faults, observes retry/recovery in PostgreSQL and Kafka, restarts the process, and writes JSON/Markdown evidence.
- Reliability metrics for retries, DLQ counts, latency and recovery candidates, exported as `lyapunov-reliability.prom` and visualised in a new Grafana dashboard with Prometheus alerts.
- Cross-platform distribution: shaded `*-all.jar` with all runtime dependencies, POSIX/Windows launchers, `-bin.zip` and `-bin.tar.gz` assemblies, source-install scripts and a `LICENSE` file.
- CI packaging verification, artifact upload and evidence workflow; tagged releases attach distributable artifacts.
- Installation, reliability evidence, release/packaging and documentation-index guides.

### Changed

- The unified CLI now exposes the chaos operator commands.
- Load-testing documentation distinguishes the database-only benchmark from real-process failure evidence.

### Verification

- Full Maven test suite passes with Testcontainers PostgreSQL and Kafka.
- Real-process evidence harness reports `PASS` with zero missing, duplicate, unexpected or out-of-order events.
