# LYAPUNOV Developer Workbench

The workbench is a "Postman for events" developer UI served directly by the authenticated Reliability API on `http://127.0.0.1:8081/` in the local Compose stack. It is a **thin UI over the existing reliability engine** — it does not introduce a new backend runtime, broker, or database.

## What it provides

| Section | Capability | Underlying engine |
| --- | --- | --- |
| Dashboard | Pending/claimed/published/dead queue counters, active & stale workers, DLQ totals, active chaos fault, recent events, 5-second polling | `OutboxQueueStatsRepository`, `WorkerHeartbeatRepository`, `ReliabilityMetricsRepository`, `ChaosCommandRepository` |
| Event Composer | Build JSON events, send `POST /api/v1/events` with explicit `Idempotency-Key` and `X-Correlation-Id`, inspect the response and jump to the event inspector | `ReliabilityApiServer` + `ApiIdempotencyStore` + transactional outbox |
| Event Collections | Save named, principal-scoped event templates (1–50 events each) as JSON documents backed by `workbench_collections` (Flyway `V013`) | `WorkbenchRepository` |
| Event Inspector | Lifecycle timeline, payload, outbox/inbox/processed/DLQ evidence, correlated events, delivery-guarantee assessment and failure diagnosis | `EventInspector` reading `outbox_events`, `event_history`, `consumer_inbox`, `consumer_processed_events`, `consumer_dead_letters` |
| Scenario Runner | Declarative experiments: events + optional bounded chaos fault + assertions on real DB state; saved scenarios and persisted JSON execution reports | `ScenarioRunner` + `ChaosCommandRepository` + `WorkbenchRepository` |
| Dead Letter Queue | Inspect consumer dead letters, audited replay/skip with operator reason | `ConsumerDeadLetterApi` (`dlq:operator`) |
| Observability | Live `/metrics`, OpenAPI document, operations links | `ReliabilityApiServer` |

## Authentication and authorization

The UI uses the same fail-closed token policy as the REST API (`Authorization: Bearer <token>`). Enter a token in the top bar (or click **Local demo** to use the loopback `local-demo-token`), then click **Connect**. The token is kept in `sessionStorage` only and never sent to third-party hosts.

No new roles were added; the workbench reuses:

- `events:read` — dashboard, event lists/inspection, collections/scenarios/runs read
- `events:write` — publish events, save/update/delete collections and scenarios, run scenarios
- `chaos:control` — create/update/run scenarios that inject a chaos fault
- `dlq:operator` — consumer dead-letter replay/skip
- `metrics:read` — `GET /metrics`

Collections, scenarios and scenario runs are **principal-scoped**: a token belonging to another subject receives `404` when attempting to read or mutate them. Idempotency keys are also principal-scoped since `V012`.

## Honest reliability framing

- Delivery is **at-least-once** with transactional inbox deduplication (`consumer_inbox`), not exactly-once Kafka delivery. The inspector reports observed `businessEffectCount` and `duplicateBusinessEffects` from the database, not a formal proof of uniqueness for arbitrary external side effects.
- Chaos faults are **application-level hooks** in the worker/publisher, not stopped Kafka brokers, network partitions, or database outages.
- Scenario `max_recovery_ms` measures observed time to drain under a bounded fault; it is an operational recovery measurement, **not** a formal Lyapunov stability proof.
- `POST /api/v1/events` writes to LYAPUNOV's own PostgreSQL transaction. It cannot atomically include a write to a separate business database; see [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md).

## Scenario definition format

```json
{
  "events": [
    {
      "aggregateType": "ORDER",
      "aggregateId": "order-1001",
      "eventType": "ORDER_CREATED",
      "payload": {"amount": 1250, "currency": "INR"}
    }
  ],
  "faults": [{"fault": "WORKER_CRASH", "durationMillis": 300}],
  "assertions": [
    "all_events_published",
    "no_missing_events",
    "no_duplicate_database_effects",
    "no_dead_letters",
    "aggregate_sequence_preserved",
    "max_recovery_ms:10000"
  ],
  "waitTimeoutMillis": 10000
}
```

Supported assertions evaluate observed outbox, inbox, processing and dead-letter state:

| Assertion | What it actually checks |
| --- | --- |
| `all_events_published` | Every enqueued event reached `PUBLISHED` in `outbox_events` within the observation window. Does **not** require consumer processing. |
| `no_missing_events` | Every enqueued event reached `PUBLISHED` **and** has a `consumer_processed_events` row for `LYAPUNOV_CONSUMER_NAME`, with no `DEAD`/`FAILED`/`SKIPPED` outbox statuses. Fails when the consumer is stopped or lagging. |
| `no_duplicate_database_effects` | Every enqueued event was processed by the consumer **and** the consumer inbox/projection shows at most one business effect per event. Fails with "Not verified" when the consumer did not process every event, so a stopped consumer cannot produce a false `PASS`. |
| `no_dead_letters` | No `consumer_dead_letters` rows associated with the scenario's correlation ID (can be vacuously true if no consumer ran; pair it with `no_missing_events`). |
| `aggregate_sequence_preserved` | Per-aggregate `outbox_events.sequence_number` values are contiguous (an outbox-level ordering check, not a consumer-side ordering proof). |
| `max_recovery_ms:<budget>` | Observed elapsed time from scenario start until all events are observed settled (including consumer processing for `PUBLISHED` events) is within the budget. |

`LYAPUNOV_CONSUMER_NAME` defaults to `lyapunov-consumer` on the API side; if you override the consumer's name in Compose, set the same value on `reliability-api` so `no_missing_events` and `no_duplicate_database_effects` query the right `consumer_processed_events` rows.

Supported faults are the existing chaos commands (`BROKER_OUTAGE`, `DATABASE_OUTAGE`, `WORKER_CRASH`, `CONSUMER_STALL`, `SLOW_PUBLISH`, `POST_PUBLISH_CRASH`, `DUPLICATE_DELIVERY`); a scenario injects at most one bounded fault and clears it in a `finally` block so it cannot leak into subsequent work. Only declarative JSON is accepted — no arbitrary JavaScript or Python sandboxing is introduced.

The Scenario Runner also offers five one-click **chaos presets** (`frontend/src/chaosPresets.ts`) that load (or immediately run) a complete three-event order scenario with the standard assertions: **Broker Timeout** (`BROKER_OUTAGE`), **Duplicate Delivery** (`DUPLICATE_DELIVERY`), **Worker Kill in Publish Window** (`POST_PUBLISH_CRASH`, lease-gated recovery within the 60s observation cap), **Consumer Stall** (`CONSUMER_STALL`), and **Poison Pill → DLQ** (no fault: the first event's payload is flagged `"poison": true`, which the sample business work in `JdbcKafkaInboxWork` rejects only when `LYAPUNOV_CONSUMER_DEMO_POISON=true` — the demo Compose files set it for the consumer; off by default, such payloads process normally — retries then exhaust into `consumer_dead_letters`, the offset commits, and later events still process). All faults remain application-level hooks — the broker and database stay running while the worker/consumer code path genuinely fails. The poison preset is *expected* to FAIL `no_dead_letters`/`no_missing_events`; open the Dead Letter Queue afterwards to inspect, replay or skip the dead-lettered event.

## Shareable suites (YAML)

A scenario can be committed to git as a `lyapunov-suite.yaml` file and run anywhere — from CI or locally — with the unified CLI:

```bash
java -jar "$(ls target/*-all.jar)" --api-token "$LYAPUNOV_API_TOKEN" verify -f examples/lyapunov-suite.yaml
```

Exit codes: `0` verdict `PASS`, `1` verdict `FAIL` or an API/transport failure, `2` missing/invalid suite file (validated locally before any API call). The suite format is the scenario definition above in YAML (`name`, `description`, `events`, optional `faults` with at most one fault, `assertions`, `waitTimeoutMillis`); see [examples/lyapunov-suite.yaml](../examples/lyapunov-suite.yaml) for a runnable broker-timeout suite. A minimal GitHub Actions shape:

```yaml
- run: docker compose up -d postgres kafka reliability-api worker consumer
- run: ./mvnw -q -DskipTests package
- run: java -jar "$(ls target/*-all.jar)" verify -f examples/lyapunov-suite.yaml
  env:
    LYAPUNOV_API_TOKEN: ${{ secrets.LYAPUNOV_API_TOKEN }}
```

The Scenario Runner's **Export YAML** button downloads the current form in this format, and **Import YAML** loads a suite file back into the form (the browser parser handles the documented subset plus JSON; richer YAML such as anchors or block-scalar payloads is parsed by the Java CLI, which uses a full YAML parser).

## Frontend development

Built static assets are committed under `src/main/resources/workbench/` so Java-only Maven and Docker builds include the UI. To change the UI:

```bash
cd frontend
npm ci
npm test
npm run build          # writes ../src/main/resources/workbench/
```

`npm run dev` runs Vite on `http://127.0.0.1:5173` and proxies `/api`, `/health` and `/metrics` to `127.0.0.1:8081`. For local dev servers, set `LYAPUNOV_WORKBENCH_CORS_ORIGINS` on the API (defaults to the loopback dev origins and `:8081`).

The Java API serves static resources with `X-Content-Type-Options: nosniff`, a strict `Content-Security-Policy`, SPA fallback for client routes, path-traversal rejection, and an allowlist-based CORS policy. See `/api/v1/workbench/openapi.json` for the machine-readable contract.

## Database schema (V013)

`V013__workbench.sql` adds three principal-scoped tables:

- `workbench_collections (id, principal, name, description, events jsonb, created_at, updated_at)`
- `workbench_scenarios (id, principal, name, description, definition jsonb, created_at, updated_at)`
- `workbench_scenario_runs (id, principal, scenario_id, scenario_name, correlation_id, verdict, duration_ms, report jsonb, started_at, finished_at)`

`U013__workbench.sql` is the reviewed down script (see `db/rollback/index.txt` and [MIGRATIONS.md](MIGRATIONS.md)).
