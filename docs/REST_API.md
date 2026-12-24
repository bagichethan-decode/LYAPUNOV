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

Content-Type: application/json

Example request:
{"aggregateType":"ORDER","aggregateId":"order-1001","eventType":"ORDER_CREATED","payload":{"orderId":"order-1001","amount":1250}}

**Integration boundary:** this endpoint inserts only into LYAPUNOV's `outbox_events` table in its own transaction. It is for local demos and fault experiments, not for atomically saving business data in a separate application database. To write your business row and an outbox row in the same transaction, see [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md).

### Dead-letter events
GET /api/v1/events/dead

Optional query parameters: limit and offset.

### Workers
GET /api/v1/workers

Returns worker heartbeat information.

## Reliability guarantees

- Persistence uses existing LYAPUNOV repositories.
- Delivery semantics remain at-least-once.
- The bundled `consumer` service deduplicates through `consumer_inbox`; any additional consumer must implement its own idempotency.
- Privileged outbox retry/skip operations are local CLI tooling (`DeadLetterQueueCli`); consumer dead-letter operations are exposed over the authenticated REST API and the unified CLI.
- Authentication and authorization are enforced on all `/api/` routes; TLS and network policies are required before any shared deployment.