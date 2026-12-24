# Hardened deployment reference

`docker-compose.yml` is **local/demo only**: default passwords, plaintext Kafka,
loopback-bound host ports, single PostgreSQL instance, single Kafka broker.
The Kubernetes manifests in `deploy/kubernetes/` are a **hardened deployment
reference** for running LYAPUNOV components with TLS/SASL, secrets management,
replication, backups, network policies, resource limits, and health-based rolling
deployments. They assume an existing cluster with the Strimzi Kafka Operator,
cert-manager, External Secrets Operator (or Vault Agent), a CSI/storage class
named `fast-ssd`, and an ingress/monitoring namespace.

> LYAPUNOV remains a reliability engineering and fault-verification platform.
> These manifests harden its own runtime and dependencies; they do not turn
> injected application-level chaos faults into real infrastructure outages or
> make `POST /api/v1/events` an atomic enqueue API for a separate business
> database. See [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md).

## Apply order

```powershell
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl apply -f deploy/kubernetes/secrets-example.yaml   # replace placeholders first
kubectl apply -f deploy/kubernetes/configmap.yaml
kubectl apply -f deploy/kubernetes/postgres.yaml
kubectl apply -f deploy/kubernetes/kafka-strimzi.yaml
kubectl apply -f deploy/kubernetes/networkpolicies.yaml
kubectl apply -f deploy/kubernetes/workloads.yaml
kubectl apply -f deploy/kubernetes/backup-cronjob.yaml
```

## 1. Replication and high availability

- **PostgreSQL** (`postgres.yaml`): 3-pod StatefulSet (`lyapunov-postgres-0`
  primary, `-1`/`-2` streaming replicas) initialized via `pg_basebackup -R`.
  `wal_level=replica`, `max_wal_senders=10`, `wal_keep_size=4096MB`,
  `synchronous_commit=on`, `hot_standby=on`. The headless Service serves
  replication; `lyapunov-postgres-primary` pins writes to pod 0 and must be
  updated by the manual promotion runbook during failover.
- **Kafka** (`kafka-strimzi.yaml`): 3 brokers with 3 ZooKeeper nodes,
  `default.replication.factor=3`, `min.insync.replicas=2`,
  `auto.create.topics.enable=false`; `lyapunov.events` has 6 partitions, RF=3.
- **Stateless workloads** (`workloads.yaml`): 2 replicas each of the
  Reliability API, health API, relay worker and inbox consumer, with
  `preferredDuringSchedulingIgnoredDuringExecution` pod anti-affinity on the
  Reliability API and PodDisruptionBudgets (`minAvailable: 1` / `2` for
  PostgreSQL). Workers and consumers use lease-based claiming and Kafka consumer
  groups, so multiple replicas are safe.

## 2. Backups and restore procedures

- Automated nightly logical backups: `backup-cronjob.yaml` runs
  `pg_dump --format=custom --no-owner --no-privileges --compress=9` at 02:15 UTC
  over `sslmode=verify-full`, verifies the archive with `pg_restore --list`,
  writes a SHA-256 checksum, and prunes backups older than 14 days.
- **Off-site copy is mandatory**: a PVC is not a backup. Mirror
  `/backups/*.dump` and `.sha256` to object storage with versioning and
  object-lock/immutability (Velero, stash, or a cloud upload sidecar).
- Point-in-time recovery (PITR): enable `archive_mode=on` and an
  `archive_command` writing WAL segments to the same immutable bucket, take
  periodic `pg_basebackup -Ft -Xs -z` base images, and restore with
  `restore_command` + `recovery_target_time` on a clean PVC.
- Restore procedure (`deploy/scripts/restore-postgres.sh`):
  1. Freeze writes and scale down `lyapunov-worker`, `lyapunov-consumer`,
     `lyapunov-reliability-api`, `lyapunov-api`, `metrics-updater` to 0.
  2. Verify the dump checksum (`sha256sum -c`).
  3. Restore into an **empty** database with
     `CONFIRM_RESTORE=yes ./deploy/scripts/restore-postgres.sh /backups/<dump>.dump`.
     The script refuses non-empty targets and verifies
     `flyway_schema_history`, `outbox_events`, `consumer_dead_letters`.
  4. Replay or reconcile Kafka consumer offsets for any events published after
     the backup ( Kafka is not rolled back by a PostgreSQL restore; the inbox
     deduplicates replays).
  5. Scale workloads back up and check `/api/v1/health/ready`.
- Test restore quarterly into an isolated namespace and record the RTO/RPO.

## 3. TLS and SASL

- **REST API**: terminate TLS at ingress; keep `lyapunov-reliability-api` and
  `lyapunov-api` ports cluster-internal only. Authenticate callers with scoped
  tokens (`LYAPUNOV_API_TOKENS` or `LYAPUNOV_API_TOKEN_FILE`); health probes
  remain unauthenticated for kubelet probes. Never set
  `LYAPUNOV_API_AUTH_DISABLED=true` outside a local demo.
- **PostgreSQL**: `postgresql.conf` enables `ssl=on` with cert-manager-issued
  server certificate; `pg_hba.conf` uses `scram-sha-256` for all host and
  replication connections, and replication is restricted to `hostssl`.
  Clients connect with
  `jdbc:postgresql://lyapunov-postgres-primary:5432/lyapunov?ssl=true&sslmode=verify-full&sslrootcert=/etc/ssl/postgres/ca.crt`.
- **Kafka**: Strimzi listener `secure:9093` uses `tls: true` and
  `scram-sha-512`. `KafkaUser lyapunov-client` grants ACLs only to
  `lyapunov.events` and group `lyapunov-consumer`. Every LYAPUNOV Kafka client
  (relay publisher, inbox consumer, DLQ replay publisher, observer) loads TLS
  and SASL settings through `com.lyapunov.kafka.KafkaClientConfig`. Set:
  - `KAFKA_SECURITY_PROTOCOL=SASL_SSL`
  - `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`
  - `KAFKA_SASL_JAAS_CONFIG` (from the Strimzi `KafkaUser` secret)
  - `KAFKA_SSL_TRUSTSTORE_LOCATION` / `KAFKA_SSL_TRUSTSTORE_PASSWORD` (mounted
    PKCS#12 truststore; mTLS adds `KAFKA_SSL_KEYSTORE_*` and `KAFKA_SSL_KEY_PASSWORD`)
  Missing SASL or truststore settings fail closed at client construction.

## 4. Secret management and rotation

- `secrets-example.yaml` shows both External Secrets Operator (preferred, backed
  by Vault) and a placeholder-only fallback Kubernetes Secret. **No real tokens,
  JAAS configs or passwords belong in Git.**
- Secrets (`lyapunov-secrets`): `LYAPUNOV_DB_PASSWORD`,
  `POSTGRES_REPLICATION_PASSWORD`, `LYAPUNOV_API_TOKENS`,
  `KAFKA_SASL_JAAS_CONFIG`. TLS material (`lyapunov-postgres-tls`) is issued and
  renewed by cert-manager (2160h validity, renew 360h before expiry).
- Rotate DB passwords, replication password, API tokens, and Kafka SCRAM
  credentials on a fixed schedule; update the external secret store, trigger
  `kubectl rollout restart` for dependents, and confirm health probes before
  closing the rotation ticket. Use distinct scoped tokens per client role
  (`events:write`, `events:read`, `workers:read`, `chaos:control`,
  `dlq:operator`, `metrics:read`).

## 5. Network policies

`networkpolicies.yaml` implements default-deny ingress **and** egress in the
`lyapunov` namespace, DNS egress to `kube-system`, and explicit allow rules for:

- application/migration/metrics pods → PostgreSQL TCP 5432 and
  Strimzi Kafka TCP 9093;
- PostgreSQL replication between PostgreSQL pods on TCP 5432;
- monitoring namespace → health/metrics ports 8080, 8081, 9100, 9464.

Adjust namespace labels and CIDRs to match the cluster before applying.

## 6. Resource limits and health-based rolling deployments

- Every Compose service has CPU/memory limits and reservations; every Kubernetes
  workload sets `resources.requests` and `resources.limits`, drops all Linux
  capabilities, disables privilege escalation, runs as UID 10001 non-root with
  RuntimeDefault seccomp, and sets `terminationGracePeriodSeconds: 60` for
  worker/consumer drain.
- `lyapunov-reliability-api` has `/health` readiness + liveness probes;
  `lyapunov-api` has `/api/v1/health/ready` and `/api/v1/health/live`
  (`ApiHealthcheckCli` also supports an explicit path argument).
- All Deployments use `strategy.type: RollingUpdate` with
  `maxUnavailable: 0, maxSurge: 1`, plus `preStop` sleep so endpoints drain
  before SIGTERM. Roll out with
  `kubectl rollout status deployment/lyapunov-reliability-api -n lyapunov`
  and use `kubectl rollout undo` to revert a failed rollout.
- Run Flyway migrations as a pre-deploy Job (see
  [MIGRATIONS.md](MIGRATIONS.md)) before starting new application pods.
