CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    sequence_number BIGINT NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    claimed_by VARCHAR(255),
    claim_token UUID,
    lease_expires_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_aggregate_sequence UNIQUE (aggregate_type, aggregate_id, sequence_number)
);

-- Safe for databases created before claim-token fencing was introduced.
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMP WITH TIME ZONE DEFAULT NOW();
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS claim_token UUID;

CREATE INDEX IF NOT EXISTS idx_outbox_polling
ON outbox_events (created_at)
WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_aggregate
ON outbox_events (aggregate_type, aggregate_id);

CREATE TABLE IF NOT EXISTS event_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    sequence_number BIGINT NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    action VARCHAR(50) NOT NULL,
    worker_id VARCHAR(255),
    details JSONB,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_event_history_event
ON event_history (event_id, occurred_at);

CREATE INDEX IF NOT EXISTS idx_event_history_aggregate
ON event_history (
    aggregate_type,
    aggregate_id,
    sequence_number,
    occurred_at
);

-- Supports ordered polling of pending and potentially reclaimable events.
CREATE INDEX IF NOT EXISTS idx_outbox_claim_order
ON outbox_events (created_at, aggregate_type, aggregate_id, sequence_number)
WHERE status IN ('PENDING', 'CLAIMED');

CREATE INDEX IF NOT EXISTS idx_outbox_retry_due
ON outbox_events (next_attempt_at, created_at)
WHERE status = 'PENDING';

-- Durable process registry. One row represents the latest incarnation of a logical worker ID.
CREATE TABLE IF NOT EXISTS worker_heartbeats (
    worker_id VARCHAR(255) PRIMARY KEY,
    instance_id VARCHAR(255) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'RUNNING',
    started_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT clock_timestamp(),
    last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT clock_timestamp(),
    last_successful_publish_at TIMESTAMP WITH TIME ZONE,
    published_count BIGINT NOT NULL DEFAULT 0 CHECK (published_count >= 0),
    failed_count BIGINT NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
    stale_claim_count BIGINT NOT NULL DEFAULT 0 CHECK (stale_claim_count >= 0),
    last_error TEXT,
    CONSTRAINT chk_worker_heartbeat_status CHECK (status IN ('RUNNING', 'STOPPED'))
);

CREATE INDEX IF NOT EXISTS idx_worker_heartbeats_last_seen
    ON worker_heartbeats (last_seen_at DESC);
-- Retry timestamps are cleared when an event is published or moved to DEAD.
ALTER TABLE outbox_events ALTER COLUMN next_attempt_at DROP NOT NULL;

-- Consumer inbox: durable deduplication identity per logical consumer and event.
-- Mirrors src/main/resources/db/migration/V007__consumer_inbox.sql.
CREATE TABLE IF NOT EXISTS consumer_inbox (
    consumer_name VARCHAR(200) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(200) NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMPTZ,
    CONSTRAINT pk_consumer_inbox PRIMARY KEY (consumer_name, event_id)
);

CREATE INDEX IF NOT EXISTS idx_consumer_inbox_received_at
    ON consumer_inbox (received_at);

CREATE INDEX IF NOT EXISTS idx_consumer_inbox_unprocessed
    ON consumer_inbox (received_at) WHERE processed_at IS NULL;

-- Consumer dead letters: terminal failures and bounded business-attempt counters.
-- Mirrors src/main/resources/db/migration/V008__consumer_dead_letters.sql.
CREATE TABLE IF NOT EXISTS consumer_dead_letters (
    id BIGSERIAL PRIMARY KEY,
    consumer_name VARCHAR(200) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    partition_id INTEGER NOT NULL,
    message_offset BIGINT NOT NULL,
    record_key TEXT,
    record_value TEXT,
    error_type VARCHAR(500) NOT NULL,
    error_message TEXT,
    attempts INTEGER NOT NULL DEFAULT 1 CHECK (attempts > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_consumer_dead_letter_offset
        UNIQUE (consumer_name, topic, partition_id, message_offset)
);

ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 1;
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;

-- Operator resolution fields (mirrors V009__consumer_dead_letter_operations.sql).
-- record_headers preserves Kafka headers for replay; status/resolution_* record
-- the operator decision so a dead letter is never silently lost or replayed twice.
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS record_headers JSONB;
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS status VARCHAR(20) NOT NULL DEFAULT 'OPEN';
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS resolution_operator VARCHAR(200);
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS resolution_reason TEXT;
ALTER TABLE consumer_dead_letters
    ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;

DO $$
BEGIN
    ALTER TABLE consumer_dead_letters
        ADD CONSTRAINT ck_consumer_dead_letters_status
        CHECK (status IN ('OPEN', 'REPLAYED', 'SKIPPED'));
EXCEPTION WHEN duplicate_object THEN
    NULL;
END $$;

CREATE INDEX IF NOT EXISTS idx_consumer_dead_letters_created_at
    ON consumer_dead_letters (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_consumer_dead_letters_consumer
    ON consumer_dead_letters (consumer_name, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_consumer_dead_letters_status
    ON consumer_dead_letters (status, created_at DESC);

-- Projection written inside the same transaction as the consumer inbox row.
CREATE TABLE IF NOT EXISTS consumer_processed_events (
    consumer_name VARCHAR(200) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(200) NOT NULL,
    aggregate_type VARCHAR(255),
    aggregate_id VARCHAR(255),
    sequence_number BIGINT,
    payload TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_consumer_processed_events PRIMARY KEY (consumer_name, event_id)
);

CREATE INDEX IF NOT EXISTS idx_consumer_processed_events_processed_at
    ON consumer_processed_events (processed_at DESC);

-- Cross-process chaos control channel.
-- A command written here is observed by every running worker/consumer process
-- within one sync interval. Expiry is stored absolutely so a restarted process
-- cannot accidentally re-arm an old fault.
CREATE TABLE IF NOT EXISTS chaos_commands (
    id BIGSERIAL PRIMARY KEY,
    fault VARCHAR(64) NOT NULL,
    duration_ms BIGINT NOT NULL,
    requested_by VARCHAR(255) NOT NULL DEFAULT 'operator',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL,
    cleared_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_chaos_commands_active
    ON chaos_commands (expires_at DESC)
    WHERE cleared_at IS NULL;

-- REST API idempotency records. Written in the same transaction as the outbox
-- event so a retried POST cannot create a second logical event.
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
