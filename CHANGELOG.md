# Changelog

All notable changes to LYAPUNOV are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.1.1] - 2026-12-24

Consumer offset-commit correctness and operator dead-letter tooling for the local/demo platform.

### Added

- Operator CLI `com.lyapunov.cli.ConsumerDeadLetterCli` (`list`, `show`, `replay`, `skip`) for consumer dead letters, with audit fields (`status`, `resolution_operator`, `resolution_reason`, `resolved_at`) and preserved UTF-8 Kafka headers (`record_headers`) in `consumer_dead_letters`. Resolved rows remain in history while reliability metrics count only `OPEN` dead letters. See `docs/DEAD_LETTER_OPERATIONS.md`.

### Fixed

- Separated Kafka offset-commit failures from business-processing failures in `KafkaInboxConsumer.processAvailable()`. Commit errors now rewind for redelivery without recording a failed business attempt or dead-lettering inbox work that already committed. Added regression tests asserting no false `consumer_dead_letters` row after single and repeated commit failures, and that commit failures do not consume the business retry budget.

### Changed

- Unified CLI version, Maven build, Dockerfile and distribution artifacts are all `0.1.1`.

### Verification

- Java 21 `clean verify` passes (266 tests, 0 failures, 0 errors) on the release commit.
- Both real-process evidence harnesses pass with verdict `PASS`; the publish-window report records two Kafka copies, committed offset 2 past both copies, one business effect and one processed inbox row.
- Shaded jar, ZIP and TAR distributions pass integrity, `--version` (`LYAPUNOV 0.1.1`) and CLI smoke checks against local PostgreSQL with idempotent schema bootstrap.

## [0.1.0] - 2026-12-22

First tagged release of the local/demo reliability engineering platform.

### Added

- Transactional outbox in PostgreSQL with per-aggregate sequence allocation, lease-based relay with claim-token fencing, retry backoff and DEAD-letter escalation.
- Kafka publishing with `lyapunov-*` delivery headers and an idempotent PostgreSQL inbox consumer with bounded poison-pill handling.
- Cross-process fault injection through the PostgreSQL `chaos_commands` table, with `lyapunov chaos arm|status|clear` and bounded automatic expiry.
- `ReliabilityEvidenceCli` and `PublishWindowEvidenceCli`, which launch real worker/consumer OS processes and write JSON/Markdown evidence. The publish-window harness waits for the consumer group to commit past both Kafka copies before asserting a single business effect.
- `com.lyapunov.sample.SampleOrderCli` and `SampleOrderStore`, a runnable end-to-end example that writes a business row and an outbox row in the same PostgreSQL transaction, including an atomicity rollback demo.
- `docs/INTEGRATING_YOUR_APPLICATION.md`, defining the exact integration boundary for same-database vs separate-database applications.
- `BrokerOutageFaultIsApplicationLevelTest`, proving that `BROKER_OUTAGE` is an in-process publisher hook while the Kafka broker remains reachable.
- Reliability metrics for retries, DLQ counts, latency and recovery candidates, exported as `lyapunov-reliability.prom` and visualised in a Grafana dashboard with Prometheus alerts.
- Cross-platform distribution: shaded `*-all.jar` with all runtime dependencies, POSIX/Windows launchers, `-bin.zip` and `-bin.tar.gz` assemblies, source-install scripts and a `LICENSE` file.
- CI packaging verification, artifact upload and evidence workflow; tagged releases attach distributable artifacts.

### Changed

- Documented LYAPUNOV as a local/demo reliability testing and learning platform, not production-ready infrastructure or a drop-in atomic enqueue service for a separate business database.
- Clarified that injected chaos faults, including `BROKER_OUTAGE`, are application-level simulations rather than stopped brokers, network partitions or database outages.
- Clarified that `InboxLoadBenchmark` measures database inbox persistence only, not end-to-end Kafka throughput.
- Unified CLI exposes chaos operator commands; version is `0.1.0`, matching the Maven build and distribution artifacts.

### Verification

- Java 21 `clean verify` passes with Testcontainers PostgreSQL and Kafka.
- GitHub CI is green on Java 21, including both real-process evidence harnesses.
- Committed evidence reports have verdict `PASS`, with two publish-window Kafka copies, a committed offset past both copies, and one business effect/inbox row.
- Shaded jar, ZIP and TAR distributions pass integrity and launcher smoke checks.
