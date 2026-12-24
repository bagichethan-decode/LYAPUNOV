-- DESTRUCTIVE: drops claim fencing and retry scheduling columns.
DROP INDEX IF EXISTS idx_outbox_retry_due;
DROP INDEX IF EXISTS idx_outbox_claim_order;
ALTER TABLE outbox_events
    DROP COLUMN IF EXISTS next_attempt_at,
    DROP COLUMN IF EXISTS lease_expires_at,
    DROP COLUMN IF EXISTS claim_token,
    DROP COLUMN IF EXISTS claimed_by;
