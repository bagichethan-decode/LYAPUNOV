-- DESTRUCTIVE: drops REST API idempotency records. Take a verified backup first.
DROP INDEX IF EXISTS idx_api_idempotency_created_at;
DROP TABLE IF EXISTS api_idempotency_keys;
