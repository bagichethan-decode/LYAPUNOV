-- DESTRUCTIVE: drops the entire outbox and deployment audit log.
-- Only use after a verified restore point or for clean-room teardown.
DROP TABLE IF EXISTS lyapunov_schema_audit;
DROP INDEX IF EXISTS idx_outbox_aggregate;
DROP INDEX IF EXISTS idx_outbox_polling;
DROP TABLE IF EXISTS outbox_events;
