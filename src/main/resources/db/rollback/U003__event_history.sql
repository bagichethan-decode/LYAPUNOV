-- DESTRUCTIVE: drops the append-only event lifecycle audit trail.
DROP INDEX IF EXISTS idx_event_history_aggregate;
DROP INDEX IF EXISTS idx_event_history_event;
DROP TABLE IF EXISTS event_history;
