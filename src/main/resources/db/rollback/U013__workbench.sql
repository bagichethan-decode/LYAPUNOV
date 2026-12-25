-- DESTRUCTIVE: drops saved workbench collections, scenarios and run reports.
-- Take a verified backup before rolling back.
DROP INDEX IF EXISTS idx_workbench_scenario_runs_principal;
DROP INDEX IF EXISTS idx_workbench_scenarios_principal;
DROP INDEX IF EXISTS idx_workbench_collections_principal;
DROP TABLE IF EXISTS workbench_scenario_runs;
DROP TABLE IF EXISTS workbench_scenarios;
DROP TABLE IF EXISTS workbench_collections;
