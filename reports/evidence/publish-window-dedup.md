# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-26T08:01:17.776333500Z
- **Finished:** 2026-12-26T08:01:48.830793900Z
- **Elapsed:** PT31.0544604S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-b3b5022d-63b6-4b58-add2-a8bfca849662 |
| topic | lyapunov-publish-window-7cff3010-04e2-4042-9d67-6f726144fe2f |
| classpath | lyapunov-0.3.1-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | ebf8983c-926d-43a2-9fd8-9b2716d492a7 |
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
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 624597a9-891d-4763-99c0-1fa6d9d376aa Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-7cff3010-04e2-4042-9d67-6f726144fe2f Batch size: 10 Max retries: 8 ======================================== 13:31:26.101 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:31:26.366 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.156s) 13:31:26.424 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 13:31:26.432 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:31:26.634 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop. 13:31:27.688 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-26T08:01:37.570373Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: a6a79bad-7fcb-42af-b06e-a7529ceb205a Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-7cff3010-04e2-4042-9d67-6f726144fe2f Batch size: 10 Max retries: 8 ======================================== 13:31:39.012 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:31:39.282 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.170s) 13:31:39.342 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 13:31:39.364 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:31:39.636 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-b3b5022d-63b6-4b58-add2-a8bfca849662 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-7cff3010-04e2-4042-9d67-6f726144fe2f Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 13:31:46.014 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:31:46.305 INFO  o.f.core.internal.command.DbValidate - Successfully validated 14 migrations (execution time 00:00.179s) 13:31:46.368 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 013 13:31:46.375 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:31:46.584 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Inbox consumer started. Press Ctrl+C to stop. 13:31:48.732 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-26T08:01:27.568777600Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-26T08:01:27.578160800Z | durationMillis=10000, fault=post_publish_crash, expiresAt=2026-12-26T08:01:37.570373Z | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-26T08:01:28.587544500Z | expectedExitCode=70, exitCode=70, retryCount=0, processExited=true, outboxStatus=CLAIMED, heartbeatStopped=true | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-26T08:01:29.689495800Z | observedInKafka=1, eventId=ebf8983c-926d-43a2-9fd8-9b2716d492a7, outboxStatus=CLAIMED | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-26T08:01:35.540842Z | eventId=ebf8983c-926d-43a2-9fd8-9b2716d492a7, leaseExpired=true | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-26T08:01:41.666129500Z | workerRestarted=true, publishedInDatabase=true, outboxStatus=PUBLISHED | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-26T08:01:42.333422100Z | allCopiesHaveSameEventId=true, eventId=ebf8983c-926d-43a2-9fd8-9b2716d492a7, kafkaCopies=2 | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-26T08:01:48.784452500Z | consumerGroupId=lyapunov-publish-window-verifier-b3b5022d-63b6-4b58-add2-a8bfca849662, topic=lyapunov-publish-window-7cff3010-04e2-4042-9d67-6f726144fe2f, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-26T08:01:48.799698700Z | expectedCommittedOffset=2, committedOffset=2, businessEffects=1, kafkaCopies=2, consumerCommittedBothCopies=true, processedInboxRows=1 | After committing both Kafka copies, the transactional inbox had applied the event only once
