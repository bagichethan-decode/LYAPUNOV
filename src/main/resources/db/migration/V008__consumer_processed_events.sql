-- Consumer projection written inside the same transaction as the inbox row.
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
