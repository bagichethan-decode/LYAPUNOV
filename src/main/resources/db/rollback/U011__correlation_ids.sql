-- DESTRUCTIVE: drops correlation tracing columns/indexes.
DROP INDEX IF EXISTS idx_consumer_inbox_correlation;
DROP INDEX IF EXISTS idx_outbox_correlation;
DROP INDEX IF EXISTS idx_event_history_correlation;
ALTER TABLE consumer_processed_events DROP COLUMN IF EXISTS correlation_id;
ALTER TABLE consumer_inbox DROP COLUMN IF EXISTS correlation_id;
ALTER TABLE event_history DROP COLUMN IF EXISTS correlation_id;
ALTER TABLE outbox_events DROP COLUMN IF EXISTS correlation_id;