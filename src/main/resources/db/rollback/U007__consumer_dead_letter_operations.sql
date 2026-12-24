-- DESTRUCTIVE: drops operator resolution fields and Kafka headers on dead letters.
DROP INDEX IF EXISTS idx_consumer_dead_letters_status;
ALTER TABLE consumer_dead_letters
    DROP CONSTRAINT IF EXISTS ck_consumer_dead_letters_status;
ALTER TABLE consumer_dead_letters
    DROP COLUMN IF EXISTS resolution_reason,
    DROP COLUMN IF EXISTS resolution_operator,
    DROP COLUMN IF EXISTS resolved_at,
    DROP COLUMN IF EXISTS status,
    DROP COLUMN IF EXISTS record_headers;
