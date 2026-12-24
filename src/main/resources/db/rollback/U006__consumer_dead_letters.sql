-- DESTRUCTIVE: drops all consumer dead-letter records.
DROP INDEX IF EXISTS idx_consumer_dead_letters_consumer;
DROP INDEX IF EXISTS idx_consumer_dead_letters_created_at;
DROP TABLE IF EXISTS consumer_dead_letters;
