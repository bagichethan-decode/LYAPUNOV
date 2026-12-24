-- DESTRUCTIVE: drops the consumer projection table.
DROP INDEX IF EXISTS idx_consumer_processed_events_processed_at;
DROP TABLE IF EXISTS consumer_processed_events;
