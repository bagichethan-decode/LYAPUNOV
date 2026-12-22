# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-22T18:21:14.149153200Z
- **Finished:** 2026-12-22T18:21:42.280550Z
- **Elapsed:** PT28.1313968S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-cf12c99b-22be-497f-a85b-46bcf099b143 |
| topic | lyapunov-publish-window-f63bb6d4-ee28-447f-934f-89abd783d302 |
| classpath | lyapunov-0.1.0-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | a5eee767-9552-4d97-a624-8e88dfabe930 |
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
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: ed081964-c9ad-425a-ad1c-3af57cbb097a Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-f63bb6d4-ee28-447f-934f-89abd783d302 Batch size: 10 Max retries: 8 ======================================== 23:51:21.365 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop. 23:51:22.707 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-22T18:21:32.626930Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: d87b2658-8e03-4ba7-be9c-02cf1900eb96 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-f63bb6d4-ee28-447f-934f-89abd783d302 Batch size: 10 Max retries: 8 ======================================== 23:51:33.410 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-cf12c99b-22be-497f-a85b-46bcf099b143 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-f63bb6d4-ee28-447f-934f-89abd783d302 Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 23:51:39.520 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Inbox consumer started. Press Ctrl+C to stop. 23:51:42.148 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-22T18:21:22.625596100Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-22T18:21:22.639283800Z | expiresAt=2026-12-22T18:21:32.626930Z, fault=post_publish_crash, durationMillis=10000 | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-22T18:21:23.656967100Z | exitCode=70, expectedExitCode=70, heartbeatStopped=true, outboxStatus=CLAIMED, processExited=true, retryCount=0 | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-22T18:21:25.015926300Z | observedInKafka=1, outboxStatus=CLAIMED, eventId=a5eee767-9552-4d97-a624-8e88dfabe930 | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-22T18:21:30.704561200Z | leaseExpired=true, eventId=a5eee767-9552-4d97-a624-8e88dfabe930 | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-22T18:21:35.971870700Z | outboxStatus=PUBLISHED, publishedInDatabase=true, workerRestarted=true | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-22T18:21:36.628973900Z | allCopiesHaveSameEventId=true, kafkaCopies=2, eventId=a5eee767-9552-4d97-a624-8e88dfabe930 | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-22T18:21:42.235231700Z | consumerGroupId=lyapunov-publish-window-verifier-cf12c99b-22be-497f-a85b-46bcf099b143, topic=lyapunov-publish-window-f63bb6d4-ee28-447f-934f-89abd783d302, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-22T18:21:42.248456800Z | businessEffects=1, committedOffset=2, expectedCommittedOffset=2, processedInboxRows=1, consumerCommittedBothCopies=true, kafkaCopies=2 | After committing both Kafka copies, the transactional inbox had applied the event only once
