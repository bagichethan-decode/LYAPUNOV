-- Developer workbench state: saved event collections, declarative reliability
-- scenarios and immutable execution reports. All rows are scoped to the
-- authenticated principal so distinct operators cannot read or mutate each
-- other's workspace data.
CREATE TABLE IF NOT EXISTS workbench_collections (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    principal VARCHAR(255) NOT NULL,
    name VARCHAR(200) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    events JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_workbench_collection_name UNIQUE (principal, name)
);

CREATE INDEX IF NOT EXISTS idx_workbench_collections_principal
    ON workbench_collections (principal, updated_at DESC);

CREATE TABLE IF NOT EXISTS workbench_scenarios (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    principal VARCHAR(255) NOT NULL,
    name VARCHAR(200) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    definition JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_workbench_scenario_name UNIQUE (principal, name)
);

CREATE INDEX IF NOT EXISTS idx_workbench_scenarios_principal
    ON workbench_scenarios (principal, updated_at DESC);

CREATE TABLE IF NOT EXISTS workbench_scenario_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    principal VARCHAR(255) NOT NULL,
    scenario_id UUID,
    scenario_name VARCHAR(200) NOT NULL,
    correlation_id VARCHAR(128) NOT NULL,
    verdict VARCHAR(16) NOT NULL,
    duration_ms BIGINT NOT NULL,
    report JSONB NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_workbench_scenario_runs_principal
    ON workbench_scenario_runs (principal, finished_at DESC);
