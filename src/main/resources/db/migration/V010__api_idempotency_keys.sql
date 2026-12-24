-- REST API idempotency records, committed in the same transaction as the event.
CREATE TABLE IF NOT EXISTS api_idempotency_keys (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    scope VARCHAR(64) NOT NULL,
    request_hash CHAR(64) NOT NULL,
    event_id UUID NOT NULL REFERENCES outbox_events(id),
    principal VARCHAR(255) NOT NULL,
    response_status INT NOT NULL,
    response_body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_api_idempotency_created_at
    ON api_idempotency_keys (created_at DESC);
