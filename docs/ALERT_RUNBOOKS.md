# Alert ownership and runbooks

All alerts are defined in `docker/prometheus/lyapunov-alerts.yml` and carry
`owner`, `runbook` and `severity` labels. Prometheus runs with the rule file
mounted; Alertmanager routes by `severity` and `owner` (configure your
Alertmanager receiver per team; no external paging credentials live in this
repository).

| Team / owner | Responsibility |
| --- | --- |
| `reliability-platform` | LYAPUNOV outbox, worker, consumer, API and metrics pipeline |
| `data-platform` | PostgreSQL primary/replicas, backups, connection pooling |
| `kafka-platform` | Kafka brokers, topics, consumer groups, ACLs/TLS |

## Worker and outbox alerts

### `LyapunovWorkerDown` (critical, `reliability-platform`)
- **Signal:** `lyapunov_worker_up == 0` for 1m (no RUNNING worker heartbeat).
- **Diagnose:** `java -cp ... com.lyapunov.cli.WorkerHeartbeatCli`,
  `docker compose logs worker`; check DB connectivity and credentials.
- **Mitigate:** restart the relay worker (`docker compose restart worker` or
  `kubectl rollout restart deployment/lyapunov-worker -n lyapunov`). Claims
  are lease-fenced; expired leases are reclaimed automatically. Verify
  `lyapunov_outbox_oldest_pending_age_seconds` drops.

### `LyapunovWorkerStale` (warning, `reliability-platform`)
- **Signal:** `lyapunov_worker_stale == 1` for 30s.
- **Diagnose:** heartbeat `last_seen_at` age vs `LYAPUNOV_WORKER_HEARTBEAT_SECONDS`;
  inspect GC pauses, CPU throttling, DB pool saturation.
- **Mitigate:** relieve pressure or restart worker; confirm heartbeats resume.

### `LyapunovWorkerPublishFailures` (warning, `reliability-platform`)
- **Signal:** `increase(lyapunov_worker_failed_total[5m]) > 0`.
- **Diagnose:** worker logs, `KAFKA_BOOTSTRAP_SERVERS`, SASL/TLS truststore,
  broker health (`lyapunov_kafka_brokers_up`), topic existence.
- **Mitigate:** restore Kafka connectivity/credentials; retries are scheduled
  with exponential backoff. If events reach `DEAD`, follow the dead-letter
  runbook below.

### `LyapunovNoRecentSuccessfulPublish` (warning, `reliability-platform`)
- **Signal:** `lyapunov_worker_last_successful_publish_age_seconds > 300` for 2m.
- **Diagnose:** combine with pending count, retries due and Kafka broker health.
  If no events are being produced this may be a quiet-period false positive.
- **Mitigate:** produce a canary event via `lyapunov events create` and confirm
  it publishes; otherwise escalate to `LyapunovWorkerDown` steps.

### `LyapunovDeadLettersPresent` (warning, `reliability-platform`)
- **Signal:** `lyapunov_reliability_dead_letters_total > 0` for 1m.
- **Diagnose:** `lyapunov events dead --limit 50` (outbox DEAD) and
  `lyapunov consumer-dead-letters list --status OPEN` (consumer DLQ).
- **Mitigate:** fix the root cause (invalid payload or downstream bug), then
  replay via `lyapunov events retry` / `lyapunov consumer-dead-letters replay`
  or skip with an audited reason. Never bypass the operator audit trail.

### `LyapunovRetriesDue` (warning, `reliability-platform`)
- **Signal:** `lyapunov_outbox_retries_due > 0` for 5m.
- **Diagnose:** transient Kafka or DB failures; check worker publish errors.
- **Mitigate:** restore downstream health; backoff drains automatically.

### `LyapunovExpiredClaims` (critical, `reliability-platform`)
- **Signal:** `lyapunov_outbox_expired_claims > 0` for 1m.
- **Diagnose:** worker crashed or stalled past `LYAPUNOV_WORKER_LEASE_SECONDS`.
- **Mitigate:** ensure at least one healthy worker is running; lease fencing
  prevents a zombie worker from committing stale publishes.

### `LyapunovPublishLatencyHigh` (warning, `reliability-platform`)
- **Signal:** `lyapunov_outbox_oldest_pending_age_seconds > 300` for 2m.
- **Diagnose:** compare pending vs claimed, worker count, DB pool saturation,
  Kafka broker health and consumer lag.
- **Mitigate:** scale relay workers or remove downstream bottleneck.

### `LyapunovConsumerInboxUnprocessedHigh` (warning, `reliability-platform`)
- **Signal:** `lyapunov_consumer_inbox_unprocessed > 100` for 5m.
- **Note:** this is a **database** inbox count, not Kafka consumer-group lag;
  distinguish it from `lyapunov_kafka_consumer_lag_max`.
- **Mitigate:** inspect consumer logs and DB pool saturation.

## Kafka alerts

### `LyapunovKafkaBrokersDown` (critical, `kafka-platform`)
- **Signal:** `lyapunov_kafka_brokers_up < 2` for 2m (or fewer than expected).
- **Diagnose:** broker pods, disk, ZooKeeper/KRaft quorum, TLS certificate expiry.
- **Mitigate:** restore brokers; `min.insync.replicas=2` protects committed data.

### `LyapunovKafkaConsumerLagHigh` (warning, `kafka-platform` + `reliability-platform`)
- **Signal:** `lyapunov_kafka_consumer_lag_max > 1000` for 5m.
- **Diagnose:** consumer pod health, DB pool saturation, poison-pill messages
  in `consumer_dead_letters`, partition skew.
- **Mitigate:** scale consumer replicas up to partition count, fix downstream
  DB pressure, resolve dead letters with the audited DLQ CLI.

## Database and replication alerts

### `LyapunovDbPoolSaturated` (warning, `data-platform`)
- **Signal:** `lyapunov_db_pool_active / lyapunov_db_pool_total > 0.9` or
  `lyapunov_db_pool_threads_awaiting > 0` for 2m.
- **Diagnose:** `pg_stat_activity`, slow queries, connection leak, Hikari pool
  size vs PostgreSQL `max_connections`.
- **Mitigate:** reduce pool size if oversubscribed across replicas, terminate
  idle-in-transaction sessions, optimize slow queries; increase carefully.

### `LyapunovPostgresReplicationLagHigh` (warning, `data-platform`)
- **Signal:** `lyapunov_postgres_replication_lag_seconds_max > 30` for 3m.
- **Diagnose:** `SELECT * FROM pg_stat_replication`, network throughput,
  WAL archive health, replica disk I/O.
- **Mitigate:** restore replica connectivity or throttle heavy writes; do not
  promote a lagging replica until it catches up (`synchronous_commit=on`).

### `LyapunovPostgresReplicasMissing` (critical, `data-platform`)
- **Signal:** `lyapunov_postgres_replication_clients < 1` for 2m (on primary).
- **Diagnose:** `kubectl get pods -l app.kubernetes.io/name=lyapunov-postgres`,
  `pg_basebackup` init logs, replication TLS credentials.
- **Mitigate:** restore standby pods; verify `lyapunov-postgres-primary` Service
  selector before any failover. See [PRODUCTION_DEPLOYMENT.md](PRODUCTION_DEPLOYMENT.md).

### `LyapunovPostgresInRecoveryUnexpected` (critical, `data-platform`)
- **Signal:** `lyapunov_postgres_in_recovery == 1` on the write endpoint.
- **Diagnose:** primary pod was demoted or the Service selector points to a standby.
- **Mitigate:** stop writes, follow the documented promotion runbook, re-point
  `lyapunov-postgres-primary`, verify Flyway history and outbox consistency.

## API alerts

### `LyapunovApiErrorRateHigh` (critical, `reliability-platform`)
- **Signal:** 5xx rate > 5% of `/api/` requests over 5m, or auth failure spike.
- **Diagnose:** `lyapunov_api_requests_total{status_class="5xx"}`,
  `lyapunov_api_auth_failures_total`, API logs, DB availability.
- **Mitigate:** roll back the bad deployment
  (`kubectl rollout undo deployment/lyapunov-reliability-api`), verify token
  rotation on clients, check DB pool saturation.

### `LyapunovApiLatencyHigh` (warning, `reliability-platform`)
- **Signal:** 95th percentile `/api/` request latency > 2s for 5m.
- **Diagnose:** `lyapunov_api_request_duration_seconds_bucket`, DB query time,
  advisory-lock contention on schema startup, pod CPU throttling.
- **Mitigate:** scale API replicas, tune DB pool/queries, check resource limits.

## Verification checklist after mitigation

1. `java -cp target/lyapunov-0.2.0-all.jar com.lyapunov.schema.SchemaMigrationCli validate`
2. Check `/api/v1/health/ready` returns 200.
3. Confirm alert expression returns 0 in Prometheus.
4. Record incident cause, action and any dead-letter resolutions in the change log.
