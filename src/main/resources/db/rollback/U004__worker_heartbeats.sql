-- DESTRUCTIVE: drops worker registry and heartbeat history.
DROP INDEX IF EXISTS idx_worker_heartbeats_last_seen;
DROP TABLE IF EXISTS worker_heartbeats;
