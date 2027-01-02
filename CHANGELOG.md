# Changelog

All notable changes to LYAPUNOV are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- **Poison-pill → DLQ preset**: `JdbcKafkaInboxWork` now permanently rejects payloads flagged `"poison": true`, so the fifth one-click Scenario Runner preset ends with the poison event dead-lettered after bounded retries (expected FAIL on `no_dead_letters`/`no_missing_events`) while later events on the partition still process. Covered by `JdbcKafkaInboxWorkTest` and a `KafkaInboxConsumerTest` integration test using the real JDBC work.

### Changed

- **Poison rejection gated**: `JdbcKafkaInboxWork` only rejects `poison=true` payloads when `LYAPUNOV_CONSUMER_DEMO_POISON` is enabled (off by default; both demo Compose files enable it for the consumer). With the gate off, such payloads process normally — covered by a dedicated flag-off integration test.

### Fixed

- **`lyapunov demo` from the released package in an empty folder**: the shaded jar now bundles the playground compose file (published `ghcr.io/bagichethan-decode/lyapunov:<version>` image, no local build, loopback-bound ports), extracted to `~/.lyapunov/demo/` when no `--compose-file` is given and no checkout compose file is found. Previously the released tarball failed outside a source checkout. Covered by an empty-folder CI smoke job (start → create event → confirm `consumer_processed_events` → tear down).

## [0.5.0] - 2026-12-31

### Added

- **`lyapunov demo` (alias `up`) one-command playground**: starts the local Compose playground services (PostgreSQL, Kafka, reliability API, relay worker, inbox consumer), waits for the API `/health` endpoint, and opens the workbench in a browser. `--no-open`, `--skip-up`, `--compose-file` and `--timeout-seconds` support headless/CI use and already-running stacks.
- **One-click chaos presets in the workbench Scenario Runner** (Broker Timeout, Duplicate Delivery, Worker Kill in Publish Window, Consumer Stall): each loads or immediately runs a three-event order scenario with the standard assertions against the existing bounded chaos faults. The fault dropdown now lists only backend-supported faults (the previous `KAFKA_LAG` option was rejected by the API and has been removed).
- **Frictionless distribution**: every `v*` tag now also publishes a GHCR container image (`ghcr.io/bagichethan-decode/lyapunov:<version>`, plus `:latest` for non-prerelease tags) via `.github/workflows/docker.yml`, which defaults to the Reliability API/workbench when `JAVA_MAIN_CLASS` is unset and can be re-run manually with `workflow_dispatch`. A Homebrew formula (`packaging/homebrew/lyapunov.rb`) mirrors the release tarball for publishing to a tap.
- **Shareable test suites**: scenarios export/import as version-controllable `lyapunov-suite.yaml` files (workbench Scenario Runner buttons, runnable example in `examples/`), and the new `lyapunov verify -f <suite>.yaml` command validates a suite locally (Jackson YAML parsing with ScenarioRunner-mirrored bounds) and runs it against the API, exiting `0` only on a `PASS` verdict for use in CI pipelines.

### Verification

- Java 21 `clean verify` passes (412 tests, 0 failures, 0 errors); frontend `npm test` (14 tests) and `npm run build` pass; live Compose checks for `demo`, all four chaos presets, `verify -f examples/lyapunov-suite.yaml`, and the GHCR image default entrypoint pass; CI is green on the release commit.

## [0.4.0] - 2026-12-31

### Added

- **Retention-aware `ReliabilityVerifier`**: scopes PostgreSQL `PUBLISHED` rows against retained Kafka history per partition using `last_published_at` and minimum retained record timestamps (`LYAPUNOV_VERIFIER_CLOCK_SKEW_SECONDS`, `--since` / `LYAPUNOV_VERIFIER_SINCE`), separates provably retention-deleted rows from `Missing`, returns `INCONCLUSIVE` instead of a false `PASS` or false `Missing` on compaction policies or untrustworthy boundaries, and maps keys to partitions with Kafka's murmur2 default partitioner. Details and measured local runs in `docs/RELIABILITY_EVIDENCE.md`.
- **`ConsumerDeduplicationEvidenceCli`** (`consumer-inbox-dedup` report): proves transactional consumer inbox deduplication under real Kafka redelivery, consumer-group offset rewind and fresh `KafkaInboxConsumer` instances, with a distinct-event negative control and per-run `--cleanup` (committed example in `reports/evidence/consumer-inbox-dedup.json` and `.md`).
- **`WorkerCrashRecoveryEvidenceCli`** (`worker-crash-recovery` report): hard-kills a real `OutboxRelayWorkerCli` JVM mid-batch with `Process.destroyForcibly()` (no JVM shutdown hook, nothing written to `chaos_commands`), proves abandoned unexpired leases are reclaimed by a fresh worker JVM only after lease expiry with rotated `claim_token`s and zero premature reclaims, and reconciles physical Kafka copies against inbox business effects and correlation-scoped `ReliabilityVerifier` output (committed example in `reports/evidence/worker-crash-recovery.json` and `.md`).
- CI `real-process-evidence` job now also runs `ConsumerDeduplicationEvidenceCli` and `WorkerCrashRecoveryEvidenceCli` against Compose PostgreSQL and Kafka and asserts their `PASS` verdicts and deduplication/lease-recovery invariants.

### Changed

- Operator, integration, benchmark, migration and evidence documentation now resolves the shaded jar and distribution archives with version-agnostic shell patterns (`JAR=$(ls target/*-all.jar)` in bash, `$jar = (Get-Item target\*-all.jar).FullName` in PowerShell) instead of pinning a concrete release version in command snippets; worker-heartbeat and Prometheus metric examples likewise use the runnable `all` jar, and the release tag example uses `vX.Y.Z`.
- The project version is single-sourced from `pom.xml`: the unified CLI, workbench OpenAPI `info.version` and footer, frontend package, Kubernetes workload image tags and the release workflow now derive from or are checked against that one version, so a release cannot silently ship mismatched artifacts. `VersionConsistencyTest` guards this drift in `clean verify`.

### Fixed

- `EvidenceReport` Markdown cards now render step notes in a fifth `Note` table column instead of appending them after the closing pipe of a four-column row (where GitHub-flavored Markdown silently dropped them), and strip `\r` in cells so CRLF notes cannot split table rows.

### Verification

- Java 21 `clean verify` passes (394 tests, 0 failures, 0 errors, including `VersionConsistencyTest` and the OpenAPI version assertion); frontend `npm test` (4 tests) and `npm run build` pass; CI `real-process-evidence` is green on the release commit.

## [0.3.1] - 2026-12-26

Patch release fixing a false-positive scenario verdict in the v0.3.0 workbench runner.

### Fixed

- **`ScenarioRunner` now requires consumer processing**: `awaitObservation` waits for `consumer_processed_events` rows (for `LYAPUNOV_CONSUMER_NAME`, default `lyapunov-consumer`) before treating `PUBLISHED` events as settled; `no_missing_events` and `no_duplicate_database_effects` fail when the consumer does not process every enqueued event. Previously, a stopped consumer could still yield a `PASS` report, which contradicted honest reliability assessment.
- Added `WorkbenchApiTest.scenarioFailsWhenNoConsumerProcessesTheEvent` and updated the existing scenario test's fake pipeline to simulate consumer processing.
- `docker-compose.yml` passes `LYAPUNOV_CONSUMER_NAME` to `reliability-api` as well as `consumer` so custom consumer names stay aligned.

### Documentation

- `docs/WORKBENCH.md` and `docs/REST_API.md` document exact assertion semantics and the `LYAPUNOV_CONSUMER_NAME` requirement.

### Verification

- Java 21 `clean verify` passes (318 tests, 0 failures, 0 errors); frontend `npm ci`, `npm test` (4 tests) and `npm run build` pass; evidence harnesses `PASS`.
- Live Compose check: with `consumer` stopped, a scenario with `no_missing_events` and `no_duplicate_database_effects` returns `FAIL`; with `consumer` running it returns `PASS`.

## [0.3.0] - 2026-12-26

Developer Workbench Foundation: a "Postman for events" UI on top of the existing reliability engine, plus principal-scoped idempotency isolation. LYAPUNOV remains a local/demo reliability engineering platform; delivery is at-least-once with transactional inbox deduplication, chaos faults are application-level hooks, and measured recovery time is not a formal stability proof.

### Added

- **React + TypeScript workbench** (`frontend/`, built assets bundled under `src/main/resources/workbench/` and served by `ReliabilityApiServer` with CSP, `nosniff`, SPA fallback, path-traversal rejection and CORS allowlist): dashboard, event composer with JSON payload editing and idempotency/correlation controls, principal-scoped event collections, event lifecycle inspector, declarative scenario runner, dead-letter operations and observability view.
- **Workbench REST API** (`WorkbenchApi`, `/api/v1/workbench/openapi.json`) exposing dashboard, events, event inspection, collections, scenarios, scenario execution and persisted run reports. Reuses existing auth roles (`events:read`, `events:write`, `chaos:control`, `dlq:operator`, `metrics:read`); no new roles or backend runtime introduced.
- **`EventInspector`**: lifecycle timeline, payload, outbox/inbox/projection/dead-letter evidence, correlated events, delivery-guarantee assessment (`AT_LEAST_ONCE`, observed duplicate business effects) and failure diagnosis.
- **`ScenarioRunner`**: bounded declarative experiments (1–50 events, optional single chaos fault with `finally` cleanup, assertions on observed database state), duration/drain-rate metrics and persisted JSON reports.
- **Flyway `V013__workbench.sql` + reviewed `U013__workbench.sql`** adding `workbench_collections`, `workbench_scenarios` and `workbench_scenario_runs`, all principal-scoped; schema drift checker and migration/rollback tests updated for 13 migrations.
- **Phase 0 security isolation (`V012`)**: `api_idempotency_keys` primary key and advisory locks are now scoped by `(principal, scope, idempotency_key)`, with cross-principal isolation tests and documentation.

### Changed

- Unified CLI version, Maven build, frontend package, install docs, CI/release workflows and distribution artifacts are all `0.3.0`.
- CORS origins configurable via `LYAPUNOV_WORKBENCH_CORS_ORIGINS` (loopback dev defaults).
- CI and release workflows build/test the frontend with Node 24 before packaging the Java distribution.

### Verification

- Java 21 `clean verify` passes (317 tests, 0 failures, 0 errors), including `WorkbenchApiTest` (API, principal isolation, static UI serving and security headers) and the 13-migration/rollback suite.
- Frontend `npm ci`, `npm test` (Vitest) and `npm run build` (TypeScript + Vite) pass with 0 npm audit vulnerabilities.

## [0.2.0] - 2026-12-25

Production-readiness milestone: closes all eight documented gaps between the local/demo `0.1.1` platform and a deployable, observable, traceable reliability engine. LYAPUNOV remains a local/demo reliability engineering and demonstration platform; the hardened deployment artifacts are a documented reference rather than a managed production service, and `POST /api/v1/events` still writes only to LYAPUNOV's own PostgreSQL transaction.

### Added

- **Gap 1 — REST API authentication and authorization:** fail-closed `ApiAuthPolicy` (`LYAPUNOV_API_TOKENS` / `LYAPUNOV_API_TOKEN_FILE`, Bearer or `X-API-Key`, constant-time compare, scoped roles `events:write`, `events:read`, `workers:read`, `chaos:control`, `dlq:operator`, `metrics:read`; `LYAPUNOV_API_AUTH_DISABLED=true` is a demo-only opt-out). Audit trails use the authenticated principal. `GET /health` stays unauthenticated.
- **Gap 2 — Retry-safe event creation:** `Idempotency-Key` required on `POST /api/v1/events`, transactional `api_idempotency_keys` with canonical request hash and advisory lock, byte-identical replay with `Idempotency-Replayed: true`, `409 IDEMPOTENCY_CONFLICT` on key reuse with a different payload, optional caller-supplied `eventId`.
- **Gap 3 — Unified CLI for dead letters and chaos:** authenticated REST routes `ConsumerDeadLetterApi` and `ChaosApi` plus `lyapunov consumer-dead-letters` and `lyapunov chaos` in `LyapunovCli` (`--api-url`, `--api-token`); standalone direct CLIs remain available.
- **Gap 4 — Hardened deployment reference:** Compose resource limits/healthchecks, Kubernetes manifests, Strimzi TLS/SASL example, secret management example, NetworkPolicies, backup CronJob, backup/restore scripts, `docs/PRODUCTION_DEPLOYMENT.md`; `KafkaClientConfig` applies TLS/SASL env settings to all Kafka clients.
- **Gap 5 — Versioned migration history:** Flyway 10.20.1 migrations `V001`–`V011` as the schema source of truth, `SchemaBootstrap` delegating to `SchemaMigrationRunner`, `SchemaDriftChecker`, pre-Flyway `baseline` upgrade path, reviewed destructive down scripts `U001`–`U011` with `--confirm-data-loss` (restore-from-backup preferred). See `docs/MIGRATIONS.md`.
- **Gap 6 — Operational metrics and alert ownership:** authenticated `GET /metrics` (`metrics:read`) and Prometheus textfile exports exposing API latency/errors/auth failures, Kafka broker health and consumer-group committed-offset lag, Hikari pool saturation, and PostgreSQL recovery/replication lag; aligned alert names and `docs/ALERT_RUNBOOKS.md`.
- **Gap 7 — Distributed tracing/correlation IDs:** `X-Correlation-Id` accepted, validated and echoed on `/api/` responses, stored on `outbox_events`, `event_history`, `consumer_inbox` and `consumer_processed_events` (`V011`), propagated as the `lyapunov-correlation-id` Kafka header and included in consumer logs and preserved dead-letter headers. See `docs/DISTRIBUTED_TRACING.md`.
- **Gap 8 — External side-effect guidance at the SDK boundary:** explicit documentation and JavaDoc covering HTTP/webhook, email/SMS, payment, object-storage and third-party queue side effects; deterministic idempotency keys and durable side-effect ledger pattern with `UNKNOWN`/reconciliation handling. See `docs/INTEGRATING_YOUR_APPLICATION.md`.

### Changed

- Unified CLI version, Maven build, Dockerfile and distribution artifacts are all `0.2.0`.
- README and documentation index updated to reflect authenticated APIs, unified dead-letter tooling, hardened deployment reference, tracing and SDK side-effect boundaries.

### Verification

- Java 21 `clean verify` passes (309 tests, 0 failures, 0 errors), including `CorrelationTracingTest` and the V001–V011 migration/rollback/drift suite.
- Both real-process evidence harnesses pass with verdict `PASS` against the `0.2.0` shaded JAR.
- Shaded `lyapunov-0.2.0-all.jar`, `lyapunov-0.2.0-bin.zip` and `lyapunov-0.2.0-bin.tar.gz` pass integrity, `--version` (`LYAPUNOV 0.2.0`) and CLI smoke checks.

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
