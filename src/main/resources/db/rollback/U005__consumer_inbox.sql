-- DESTRUCTIVE: drops consumer deduplication state (replays will be reprocessed).
DROP INDEX IF EXISTS idx_consumer_inbox_unprocessed;
DROP INDEX IF EXISTS idx_consumer_inbox_received_at;
DROP TABLE IF EXISTS consumer_inbox;
