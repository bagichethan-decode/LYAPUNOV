# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-26T06:18:35.891648600Z
- **Finished:** 2026-12-26T06:19:08.295809500Z
- **Elapsed:** PT32.4041609S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-96116cf3-80bd-46e4-8a96-6036efd45969 |
| topic | lyapunov-publish-window-e82fbc2f-1829-4ab6-954a-fc2b54ac85e3 |
| classpath | lyapunov-0.3.0-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | cdc9e52b-f249-4481-99fc-ab366a7e5cab |
| kafkaCopies | 2 |
| expectedCommittedOffset | 2 |
| committedOffset | 2 |
| committedPastBothCopies | true |
| businessEffects | 1 |
| processedInboxRows | 1 |
| outboxStatusAtCrash | CLAIMED |
| outboxRetryCountAtCrash | 0 |
| workerCrashExitCode | 70 |
| heartbeatStopped | true |
| atLeastOnceObservedCopies | 2 |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: dbb7d03d-4ac5-46cc-975f-fd6a42cd0450 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-e82fbc2f-1829-4ab6-954a-fc2b54ac85e3 Batch size: 10 Max retries: 8 ======================================== 11:48:44.788 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 11:48:45.081 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.167s) 11:48:45.153 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 11:48:45.167 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 11:48:45.398 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop. 11:48:46.374 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-26T06:18:56.330348Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 9fd5f3fb-bf48-40f3-8605-accaa2df280c Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-e82fbc2f-1829-4ab6-954a-fc2b54ac85e3 Batch size: 10 Max retries: 8 ======================================== 11:48:57.878 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 11:48:58.200 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.193s) 11:48:58.270 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 11:48:58.282 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 11:48:58.550 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-96116cf3-80bd-46e4-8a96-6036efd45969 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-e82fbc2f-1829-4ab6-954a-fc2b54ac85e3 Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 11:49:05.157 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 11:49:05.482 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.184s) 11:49:05.556 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 11:49:05.567 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 11:49:05.857 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Inbox consumer started. Press Ctrl+C to stop. 11:49:08.239 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-26T06:18:46.328589800Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-26T06:18:46.342178Z | durationMillis=10000, expiresAt=2026-12-26T06:18:56.330348Z, fault=post_publish_crash | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-26T06:18:47.434471100Z | exitCode=70, expectedExitCode=70, heartbeatStopped=true, outboxStatus=CLAIMED, processExited=true, retryCount=0 | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-26T06:18:48.758610400Z | eventId=cdc9e52b-f249-4481-99fc-ab366a7e5cab, observedInKafka=1, outboxStatus=CLAIMED | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-26T06:18:54.332230300Z | eventId=cdc9e52b-f249-4481-99fc-ab366a7e5cab, leaseExpired=true | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-26T06:19:00.521313700Z | workerRestarted=true, outboxStatus=PUBLISHED, publishedInDatabase=true | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-26T06:19:01.258216100Z | eventId=cdc9e52b-f249-4481-99fc-ab366a7e5cab, allCopiesHaveSameEventId=true, kafkaCopies=2 | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-26T06:19:08.248576400Z | consumerGroupId=lyapunov-publish-window-verifier-96116cf3-80bd-46e4-8a96-6036efd45969, topic=lyapunov-publish-window-e82fbc2f-1829-4ab6-954a-fc2b54ac85e3, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-26T06:19:08.262326600Z | consumerCommittedBothCopies=true, kafkaCopies=2, businessEffects=1, committedOffset=2, expectedCommittedOffset=2, processedInboxRows=1 | After committing both Kafka copies, the transactional inbox had applied the event only once
