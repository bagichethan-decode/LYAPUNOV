-- Lease-based claim fencing, retry scheduling and ordered polling indexes.
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS claimed_by VARCHAR(255);
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS claim_token UUID;
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMP WITH TIME ZONE;
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMP WITH TIME ZONE DEFAULT NOW();

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'outbox_events'
          AND column_name = 'next_attempt_at'
          AND is_nullable = 'NO'
    ) THEN
        ALTER TABLE outbox_events ALTER COLUMN next_attempt_at DROP NOT NULL;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_outbox_claim_order
    ON outbox_events (created_at, aggregate_type, aggregate_id, sequence_number)
    WHERE status IN ('PENDING', 'CLAIMED');

CREATE INDEX IF NOT EXISTS idx_outbox_retry_due
    ON outbox_events (next_attempt_at, created_at)
    WHERE status = 'PENDING';
