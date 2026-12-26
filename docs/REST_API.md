# LYAPUNOV REST API

The Reliability REST API (`com.lyapunov.api.ReliabilityApiServer`) provides a local HTTP interface to the existing LYAPUNOV reliability engine. In Docker Compose it runs as the `reliability-api` service on `127.0.0.1:8081`.

This is separate from the Health API (`api` service, `com.lyapunov.cli.HealthApiCli`, port 8080), which only serves `/api/v1/health` and `/api/v1/health/ready`.

## Configuration

Required environment variables:
- LYAPUNOV_JDBC_URL (canonical; legacy LYAPUNOV_DB_URL is accepted as a fallback)
- LYAPUNOV_DB_USER
- LYAPUNOV_DB_PASSWORD

Optional environment variables:
- LYAPUNOV_API_HOST (default: 127.0.0.1)
- LYAPUNOV_API_PORT (default: 8081)
- LYAPUNOV_API_TOKENS or LYAPUNOV_API_TOKEN_FILE (required unless authentication is explicitly disabled)
- LYAPUNOV_API_AUTH_DISABLED=true (local demo opt-out only; never use for shared deployments)

At startup the server applies the schema via `SchemaBootstrap` (delegating to the Flyway migration runner). Keep local Compose bound to loopback.

## Authentication and authorization

The Reliability API fails closed. Every route under `/api/` requires a configured token sent as either `Authorization: Bearer <token>` or `X-API-Key: <token>`. Only `GET /health` remains unauthenticated for liveness/readiness probes.

Tokens are configured as semicolon-separated (or newline-separated in a token file) entries of the form:

```text
<token>:<subject>:<role>[,<role>...]
```

Supported roles:

| Role | Grants |
| --- | --- |
| `events:write` | `POST /api/v1/events` |
| `events:read` | `GET /api/v1/events/dead` |
| `workers:read` | `GET /api/v1/workers` |
| `chaos:control` | Chaos arming, status and clear |
| `dlq:operator` | Consumer dead-letter inspection, replay and skip |
| `metrics:read` | API metrics exposition |

Missing or unknown tokens return `401 UNAUTHORIZED` with `WWW-Authenticate: Bearer realm="LYAPUNOV"`; a valid token without the required role returns `403 FORBIDDEN`. Tokens are compared in constant time and recorded by subject in audit trails. Use a secrets manager (never committed `.env` files) to distribute real tokens, and rotate them regularly.

Compose ships a loopback-only demo token (`local-demo-token`) for convenience:

```powershell
curl -X POST http://127.0.0.1:8081/api/v1/events `
  -H "Authorization: Bearer local-demo-token" `
  -H "Idempotency-Key: 0a1b2c3d-order-1001-created" `
  -H "X-Correlation-Id: order-1001-trace-001" `
  -H "Content-Type: application/json" `
  -d '{"aggregateType":"ORDER","aggregateId":"order-1001","eventType":"ORDER_CREATED","payload":{"orderId":"order-1001"}}'
```

Override `LYAPUNOV_API_TOKENS` with your own tokens before any shared use. The Health API (`/api/v1/health`, port 8080) is for probes only and stays unauthenticated behind loopback or a network policy.

## Endpoints

### Health
GET /health

Returns API and database availability (unauthenticated probe).

### Enqueue event
POST /api/v1/events

Headers:
- `Authorization: Bearer <token>` or `X-API-Key: <token>` (required, `events:write`)
- `Idempotency-Key: <key>` (required, 1–255 printable ASCII characters)
- `Content-Type: application/json` (required)
- `X-Correlation-Id: <id>` (optional; ASCII letters, digits, `-`, `_`, `.`, `:`, max 128 characters. Generated as a UUID when absent or invalid.)

Every `/api/` response echoes the effective ID in `X-Correlation-Id`. It is stored in `correlation_id` on `outbox_events` and `event_history` and published as the `lyapunov-correlation-id` Kafka header so an event can be traced to `consumer_inbox` and `consumer_processed_events`. See [DISTRIBUTED_TRACING.md](DISTRIBUTED_TRACING.md).

Optional JSON field `eventId` accepts a caller-supplied UUID.

The `Idempotency-Key` is scoped by `(principal, scope, idempotency_key)` (Flyway `V012`) and written in the same PostgreSQL transaction as the outbox row under a transaction-scoped advisory lock. Two different authenticated principals can therefore reuse the same key without colliding or receiving each other's replay response. Retrying the same key as the same principal with an equivalent request (ignoring JSON key order and whitespace) returns the original `201` response with `Idempotency-Replayed: true` and creates no duplicate event. Reusing the key with a different body, or reusing an `eventId`, returns `409 IDEMPOTENCY_CONFLICT`.

The unified CLI sends a fresh key automatically, or accepts `--idempotency-key` and `--event-id`:

```bash
lyapunov events create --aggregate-type ORDER --aggregate-id order-1001 \
  --event-type ORDER_CREATED --payload '{"orderId":"order-1001"}' \
  --idempotency-key 0a1b2c3d-order-1001-created
```

Example request body:
{"aggregateType":"ORDER","aggregateId":"order-1001","eventType":"ORDER_CREATED","payload":{"orderId":"order-1001","amount":1250}}

**Integration boundary:** this endpoint inserts only into LYAPUNOV's `outbox_events` table in its own transaction. It is for local demos and fault experiments, not for atomically saving business data in a separate application database. To write your business row and an outbox row in the same transaction, see [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md).

### Dead-letter events
GET /api/v1/events/dead

Optional query parameters: limit and offset.

### Workers
GET /api/v1/workers

Returns worker heartbeat information (`workers:read`).

### Consumer dead letters
Requires `dlq:operator`:

```text
GET  /api/v1/consumer-dead-letters?status=OPEN&limit=50&offset=0
GET  /api/v1/consumer-dead-letters/{id}
POST /api/v1/consumer-dead-letters/{id}/replay   {"reason":"Fixed downstream bug"}
POST /api/v1/consumer-dead-letters/{id}/skip     {"reason":"Approved by incident review"}
```

Replay republishes the original Kafka record with its original headers; only `OPEN` rows can be replayed or skipped. Audit fields (`resolution_operator`, `resolution_reason`, `resolved_at`) use the authenticated principal. See [DEAD_LETTER_OPERATIONS.md](DEAD_LETTER_OPERATIONS.md).

### Chaos control
Requires `chaos:control`:

```text
GET    /api/v1/chaos?limit=10
POST   /api/v1/chaos    {"fault":"BROKER_OUTAGE","durationMillis":5000}
DELETE /api/v1/chaos
```

Commands are persisted in `chaos_commands` for cross-process synchronization. Fault duration is capped at 3,600,000 ms (1 hour). `requestedBy`, when supplied, must equal the authenticated principal. Faults are application-level hooks, not real infrastructure outages.


### Workbench (v0.3.1)
Requires the existing scopes (no new roles). The workbench UI is served by the same server at / when bundled; CORS is restricted to LYAPUNOV_WORKBENCH_CORS_ORIGINS (default loopback dev ports + :8081).

`	ext
GET  /api/v1/workbench/dashboard
GET  /api/v1/workbench/events?status=&aggregateType=&correlationId=&limit=&offset=
GET  /api/v1/workbench/events/{eventId}
GET|POST /api/v1/workbench/collections
GET|PUT|DELETE /api/v1/workbench/collections/{id}
GET|POST /api/v1/workbench/scenarios                (POST with faults requires chaos:control)
GET|PUT|DELETE /api/v1/workbench/scenarios/{id}
POST /api/v1/workbench/scenarios/run                (events:write; +chaos:control when faults present)
GET  /api/v1/workbench/scenarios/runs?limit=
GET  /api/v1/workbench/scenarios/runs/{id}
GET  /api/v1/workbench/openapi.json
`

Collections/scenarios/runs are principal-scoped (a different authenticated principal cannot read or mutate them). Scenario runs execute bounded declarative experiments (events, optional single chaos fault, assertions) and persist an evidence report; assertions measure observed outbox/inbox/processed/DLQ state (`no_missing_events` and `no_duplicate_database_effects` require consumer processing) and never claim exactly-once delivery. See [WORKBENCH.md](WORKBENCH.md) for exact assertion semantics.

## Reliability guarantees

- Persistence uses existing LYAPUNOV repositories.
- Delivery semantics remain at-least-once.
- The bundled `consumer` service deduplicates through `consumer_inbox`; any additional consumer must implement its own idempotency.
- Privileged outbox retry/skip operations are local CLI tooling (`DeadLetterQueueCli`); consumer dead-letter operations are exposed over the authenticated REST API and the unified CLI.
- Authentication and authorization are enforced on all `/api/` routes; TLS and network policies are required before any shared deployment.