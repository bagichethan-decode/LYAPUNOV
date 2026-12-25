-- Adds correlation_id for distributed tracing across API, outbox, history and consumer inbox.
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128);
ALTER TABLE event_history ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128);
ALTER TABLE consumer_inbox ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128);
ALTER TABLE consumer_processed_events ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128);
CREATE INDEX IF NOT EXISTS idx_event_history_correlation ON event_history(correlation_id) WHERE correlation_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_outbox_correlation ON outbox_events(correlation_id) WHERE correlation_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_consumer_inbox_correlation ON consumer_inbox(correlation_id) WHERE correlation_id IS NOT NULL;