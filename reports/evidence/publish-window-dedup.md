# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-21T17:11:21.434806100Z
- **Finished:** 2026-12-21T17:11:47.021616500Z
- **Elapsed:** PT25.5868104S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-1e411707-4249-4570-a6e4-c66c80184867 |
| topic | lyapunov-publish-window-8fa4961d-7efb-4fbc-983b-61f031e5a17f |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | 16ae09e5-4df8-49d1-bd26-2db20e1ccacb |
| kafkaCopies | 2 |
| businessEffects | 1 |
| processedInboxRows | 1 |
| outboxStatusAtCrash | CLAIMED |
| outboxRetryCountAtCrash | 0 |
| workerCrashExitCode | 70 |
| heartbeatStopped | true |
| atLeastOnceObservedCopies | 2 |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 74d30c37-9674-409b-922b-464dd27f4187 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-8fa4961d-7efb-4fbc-983b-61f031e5a17f Batch size: 10 Max retries: 8 ======================================== 22:41:27.494 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-21T17:11:35.154636Z requestedBy=publish-window-evidence-cli 22:41:27.518 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop. Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 81507a0d-a787-4724-b1e6-cb2747472004 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-8fa4961d-7efb-4fbc-983b-61f031e5a17f Batch size: 10 Max retries: 8 ======================================== 22:41:39.216 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-1e411707-4249-4570-a6e4-c66c80184867 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-8fa4961d-7efb-4fbc-983b-61f031e5a17f Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 22:41:44.877 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Inbox consumer started. Press Ctrl+C to stop.  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T17:11:25.152551800Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-21T17:11:25.163601300Z | expiresAt=2026-12-21T17:11:35.154636Z, fault=post_publish_crash, durationMillis=10000 | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-21T17:11:29.959494200Z | exitCode=70, expectedExitCode=70, heartbeatStopped=true, outboxStatus=CLAIMED, processExited=true, retryCount=0 | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-21T17:11:31.176571700Z | observedInKafka=1, outboxStatus=CLAIMED, eventId=16ae09e5-4df8-49d1-bd26-2db20e1ccacb | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-21T17:11:36.955969600Z | leaseExpired=true, eventId=16ae09e5-4df8-49d1-bd26-2db20e1ccacb | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-21T17:11:41.497796Z | workerRestarted=true, outboxStatus=PUBLISHED, publishedInDatabase=true | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-21T17:11:42.186903200Z | allCopiesHaveSameEventId=true, kafkaCopies=2, eventId=16ae09e5-4df8-49d1-bd26-2db20e1ccacb | Kafka delivered the same event twice because publication was not committed before the crash
| single_business_effect | PASS | 2026-12-21T17:11:46.991494400Z | processedInboxRows=1, consumerApplied=true, kafkaCopies=2, businessEffects=1 | Duplicate delivery was absorbed by the transactional inbox
