-- Mirrors the chaos_commands section of docker/init.sql for deployments that
-- manage schema through migrations. SchemaBootstrap also applies it directly.

CREATE TABLE IF NOT EXISTS chaos_commands (
    id BIGSERIAL PRIMARY KEY,
    fault VARCHAR(64) NOT NULL,
    duration_ms BIGINT NOT NULL,
    requested_by VARCHAR(255) NOT NULL DEFAULT 'operator',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL,
    cleared_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_chaos_commands_active
    ON chaos_commands (expires_at DESC)
    WHERE cleared_at IS NULL;
