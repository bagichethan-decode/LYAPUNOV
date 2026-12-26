# Database migrations (Flyway)

`src/main/resources/db/migration/` is the **single source of truth** for the
LYAPUNOV PostgreSQL schema. Bootstrap-only `docker/init.sql` and the incomplete
duplicate `V009__*` migration files were removed in v0.2.0.

## Version history

| Version | Description |
| --- | --- |
| `V001` | `outbox_events` base table, aggregate sequence constraint, `lyapunov_schema_audit` |
| `V002` | Claim fencing (`claim_token`, `claimed_by`, `lease_expires_at`), retry scheduling and polling indexes |
| `V003` | `event_history` append-only lifecycle trail |
| `V004` | `worker_heartbeats` durable process registry |
| `V005` | `consumer_inbox` deduplication table |
| `V006` | `consumer_dead_letters` base table, attempt counters, indexes |
| `V007` | Operator resolution columns, Kafka header preservation, status check/index |
| `V008` | `consumer_processed_events` projection |
| `V009` | `chaos_commands` cross-process chaos control channel |
| `V010` | `api_idempotency_keys` transactional REST idempotency records |
| `V011` | `correlation_id` on outbox, history and consumer tables |
| `V012` | Principal-scoped `api_idempotency_keys` primary key `(principal, scope, idempotency_key)` |
| `V013` | Principal-scoped workbench collections, scenarios and scenario runs (`V013__workbench.sql`) |

Every migration is idempotent (`CREATE TABLE IF NOT EXISTS`,
`ADD COLUMN IF NOT EXISTS`, guarded `DO $$`), so fresh databases and pre-Flyway
0.1.x volumes converge on the same schema.

## Automatic upgrade at process startup

Every LYAPUNOV entry point calls `SchemaBootstrap.apply(dataSource)`, which
delegates to `SchemaMigrationRunner.migrate(dataSource)`:

- a PostgreSQL session advisory lock serializes concurrent startups;
- Flyway applies pending versions in order with `validateOnMigrate=true` and
  `cleanDisabled=true`;
- `flyway_schema_history` records `version`, `description`, `script`,
  `checksum`, `installed_by`, `installed_on` and `success`;
- `lyapunov_schema_audit` records operator actions (`baseline`, `migrate`,
  `repair`, `rollback`);
- `SchemaDriftChecker` verifies all expected tables, columns and absence of
  failed history rows, throwing on drift.

Deploy new application versions only after migrations succeed. For Kubernetes,
run `migrate` as a pre-deploy Job before starting updated pods.

## Upgrading a pre-Flyway (0.1.x) database

The old `docker/init.sql` created tables without `flyway_schema_history`.
Flyway intentionally fails closed on a non-empty schema without history:

```powershell
$env:LYAPUNOV_JDBC_URL = "jdbc:postgresql://localhost:5432/lyapunov"
$env:LYAPUNOV_DB_USER = "lyapunov"
$env:LYAPUNOV_DB_PASSWORD = "password"
$env:LYAPUNOV_DEPLOY_OPERATOR = "release-bot"
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli baseline
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli migrate
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli validate
```

`baseline` records version `0` ("Pre-Flyway bootstrap schema") without dropping
data; `migrate` then applies V001–V013 idempotently and fills the audit history.

## Validation, drift and repair

```powershell
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli info
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli validate
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli repair
```

`validate` runs Flyway checksum validation plus `SchemaDriftChecker` (missing
tables/columns, failed history rows). `repair` realigns checksums and removes
failed history entries; use it only after fixing the underlying SQL and with
DBA approval.

## Rollback

Flyway Community Edition does not include automated `undo`. Reviewed,
destructive down scripts live in `src/main/resources/db/rollback/`
(`U013__*.sql` – `U001__*.sql`) and are applied in reverse order:

```powershell
# Take and verify a backup first (docs/PRODUCTION_DEPLOYMENT.md).
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.schema.SchemaMigrationCli rollback-to 009 --confirm-data-loss
```

Rollback removes `flyway_schema_history` rows above the target, compacts
`installed_rank`, and writes an audit entry. It refuses to run without
`--confirm-data-loss`, and refuses if any down script is missing. **Restore
from a verified backup is the preferred rollback for production data**;
down scripts are for controlled teardown or roll-forward remediation where data
loss is understood.

## Audited deployments

Set `LYAPUNOV_DEPLOY_OPERATOR` to the CI/release identity or operator name.
Inspect deployment history with:

```sql
SELECT installed_rank, version, description, script, installed_by, installed_on, success
FROM flyway_schema_history ORDER BY installed_rank;
SELECT id, action, from_version, to_version, applied_by, details, occurred_at
FROM lyapunov_schema_audit ORDER BY id DESC;
```
