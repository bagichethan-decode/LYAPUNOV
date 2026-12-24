-- DESTRUCTIVE: drops queued/active chaos commands.
DROP INDEX IF EXISTS idx_chaos_commands_active;
DROP TABLE IF EXISTS chaos_commands;
