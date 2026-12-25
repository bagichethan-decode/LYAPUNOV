# Distributed tracing and correlation IDs

LYAPUNOV propagates a single correlation identifier from the HTTP request boundary through the transactional outbox, Kafka headers, consumer logs, dead-letter records and PostgreSQL projections. This provides deterministic request-to-projection tracing without requiring an external tracing backend.

## Identifier rules

- HTTP requests may supply `X-Correlation-Id`. Accepted characters are ASCII letters, digits, `-`, `_`, `.` and `:`; maximum length is 128 characters. Missing, blank, over-long or invalid headers get a generated UUID.
- The effective correlation ID is always echoed in the `X-Correlation-Id` response header on every `/api/` response, including `401`, `403`, `400`, `409` and `500`.
- The same value is stored in `correlation_id VARCHAR(128)` on `outbox_events`, `event_history`, `consumer_inbox` and `consumer_processed_events` (Flyway migration `V011__correlation_ids.sql`), and published as the `lyapunov-correlation-id` Kafka record header.
- Legacy callers that enqueue without a correlation ID still work: the column and header are optional, and older events remain readable.

## End-to-end flow

1. **HTTP API** (`ReliabilityApiServer`): resolves `X-Correlation-Id`, echoes it on the response, passes it to `OutboxRepository.enqueue(..., correlationId)` inside the same idempotency transaction. Replayed idempotent responses therefore replay the original stored event correlation as well.
2. **Outbox and history**: `outbox_events.correlation_id` and `event_history.correlation_id` record the value alongside the event and its lifecycle transitions.
3. **Relay / Kafka publisher** (`OutboxRelayWorker` → `KafkaEventPublisher`): reads the `OutboxEvent` returned from `OutboxStore.claim` and adds the `lyapunov-correlation-id` Kafka header alongside `lyapunov-event-id`, `lyapunov-event-type`, `lyapunov-aggregate-type`, `lyapunov-aggregate-id` and `lyapunov-sequence`.
4. **Inbox consumer** (`KafkaInboxConsumer`): reads the optional header, includes it in duplicate-delivery, retry and dead-letter log messages, and passes it to `JdbcInboxProcessor.process(..., correlationId, work)`.
5. **Database projections**: `consumer_inbox.correlation_id` and `consumer_processed_events.correlation_id` persist the same value (via `JdbcKafkaInboxWork` reading the Kafka header). `consumer_dead_letters.record_headers` preserves the header verbatim for replay; replay republishes the original headers.

## Example

```powershell
$correlation = "order-1001-trace-001"
curl -X POST http://127.0.0.1:8081/api/v1/events `
  -H "Authorization: Bearer local-demo-token" `
  -H "Idempotency-Key: order-1001-created-v1" `
  -H "X-Correlation-Id: $correlation" `
  -H "Content-Type: application/json" `
  -d '{"aggregateType":"ORDER","aggregateId":"order-1001","eventType":"ORDER_CREATED","payload":{"orderId":"order-1001"}}'
```

Trace the value through PostgreSQL and consumer logs:

```sql
SELECT id, event_type, status, correlation_id
  FROM outbox_events
 WHERE correlation_id = 'order-1001-trace-001';

SELECT action, event_id, correlation_id, occurred_at
  FROM event_history
 WHERE correlation_id = 'order-1001-trace-001'
 ORDER BY occurred_at;

SELECT consumer_name, event_id, correlation_id, received_at, processed_at
  FROM consumer_inbox
 WHERE correlation_id = 'order-1001-trace-001';

SELECT consumer_name, event_id, aggregate_type, aggregate_id, correlation_id
  FROM consumer_processed_events
 WHERE correlation_id = 'order-1001-trace-001';
```

```powershell
docker compose logs consumer | Select-String 'order-1001-trace-001'
```

If a message was dead-lettered, inspect its retained headers:

```sql
SELECT consumer_name, topic, partition_id, message_offset,
       record_headers->>'lyapunov-correlation-id' AS correlation_id,
       error_type, error_message, status
  FROM consumer_dead_letters
 WHERE record_headers->>'lyapunov-correlation-id' = 'order-1001-trace-001';
```

## Scope and limits

- This is correlation-ID propagation, not OpenTelemetry span context or W3C `traceparent` propagation. Business services that already use a tracing framework should map their trace ID into `X-Correlation-Id` at the API boundary or carry their own headers alongside LYAPUNOV's headers.
- A caller-supplied business `eventId` does not replace the correlation ID; multiple events in one request flow may share one correlation ID.
- Headers are propagated verbatim only within the allowed character set; invalid values are replaced with a fresh UUID to keep log queries and SQL indexes safe.
