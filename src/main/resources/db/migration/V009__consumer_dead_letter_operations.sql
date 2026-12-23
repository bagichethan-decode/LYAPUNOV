-- Mirrors the consumer_dead_letters operator fields in docker/init.sql.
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

CREATE INDEX IF NOT EXISTS idx_consumer_dead_letters_status
    ON consumer_dead_letters (status, created_at DESC);
