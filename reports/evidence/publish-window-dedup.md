# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-25T07:53:19.339364900Z
- **Finished:** 2026-12-25T07:53:51.055589900Z
- **Elapsed:** PT31.716225S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-328ad7e1-e479-4ffb-97d8-e7adf950f5bd |
| topic | lyapunov-publish-window-935ff744-eeb1-410b-a5b5-e7f52ac04e98 |
| classpath | lyapunov-0.2.0-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | 82daf318-0e2c-421e-9213-e057f6b47c2c |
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
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: ad684e71-1c2b-4081-a5b9-9f915de364cc Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-935ff744-eeb1-410b-a5b5-e7f52ac04e98 Batch size: 10 Max retries: 8 ======================================== 13:23:27.984 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:23:28.272 INFO  o.f.core.internal.command.DbValidate - Successfully validated 12 migrations (execution time 00:00.150s) 13:23:28.352 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 011 13:23:28.361 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:23:28.633 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop. 13:23:29.667 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-25T07:53:39.632902Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: f3879ce8-5013-43f8-9766-14e88a2cda86 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-935ff744-eeb1-410b-a5b5-e7f52ac04e98 Batch size: 10 Max retries: 8 ======================================== 13:23:41.182 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:23:41.448 INFO  o.f.core.internal.command.DbValidate - Successfully validated 12 migrations (execution time 00:00.143s) 13:23:41.509 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 011 13:23:41.526 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:23:41.740 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-328ad7e1-e479-4ffb-97d8-e7adf950f5bd Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-935ff744-eeb1-410b-a5b5-e7f52ac04e98 Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 13:23:48.221 INFO  org.flywaydb.core.FlywayExecutor - Database: jdbc:postgresql://localhost:5432/lyapunov (PostgreSQL 16.15) 13:23:48.500 INFO  o.f.core.internal.command.DbValidate - Successfully validated 12 migrations (execution time 00:00.172s) 13:23:48.559 INFO  o.f.core.internal.command.DbMigrate - Current version of schema "public": 011 13:23:48.566 INFO  o.f.core.internal.command.DbMigrate - Schema "public" is up to date. No migration necessary. 13:23:48.769 INFO  c.l.schema.SchemaMigrationRunner - Flyway migration complete: applied=0, version=null Inbox consumer started. Press Ctrl+C to stop. 13:23:50.946 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-25T07:53:29.630702400Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-25T07:53:29.649032400Z | expiresAt=2026-12-25T07:53:39.632902Z, durationMillis=10000, fault=post_publish_crash | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-25T07:53:30.804386800Z | processExited=true, outboxStatus=CLAIMED, heartbeatStopped=true, expectedExitCode=70, exitCode=70, retryCount=0 | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-25T07:53:31.938892Z | outboxStatus=CLAIMED, observedInKafka=1, eventId=82daf318-0e2c-421e-9213-e057f6b47c2c | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-25T07:53:37.740778600Z | leaseExpired=true, eventId=82daf318-0e2c-421e-9213-e057f6b47c2c | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-25T07:53:43.706679200Z | outboxStatus=PUBLISHED, workerRestarted=true, publishedInDatabase=true | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-25T07:53:44.409705200Z | kafkaCopies=2, allCopiesHaveSameEventId=true, eventId=82daf318-0e2c-421e-9213-e057f6b47c2c | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-25T07:53:50.986170600Z | consumerGroupId=lyapunov-publish-window-verifier-328ad7e1-e479-4ffb-97d8-e7adf950f5bd, topic=lyapunov-publish-window-935ff744-eeb1-410b-a5b5-e7f52ac04e98, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-25T07:53:51.011242400Z | processedInboxRows=1, expectedCommittedOffset=2, committedOffset=2, businessEffects=1, kafkaCopies=2, consumerCommittedBothCopies=true | After committing both Kafka copies, the transactional inbox had applied the event only once
