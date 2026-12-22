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

At startup the server applies the idempotent schema from `docker/init.sql` via `SchemaBootstrap`. The API is unauthenticated in this development milestone. Keep it bound to localhost. Never expose it to public networks.

## Endpoints

### Health
GET /health

Returns API and database availability.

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
- Privileged retry and skip operations are not exposed over HTTP; use `DeadLetterQueueCli`.
- Authentication and authorization are required before public deployment.