# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-21T18:14:05.613722300Z
- **Finished:** 2026-12-21T18:14:40.540316900Z
- **Elapsed:** PT34.9265946S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-cb6cb528-9169-43ca-8264-289c093f8699 |
| topic | lyapunov-publish-window-a01a46d6-eb71-415e-9458-bb94cb86b799 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | e5aab5a3-7999-4bbf-abaa-977df70d6a37 |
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
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 62221bd0-fd77-492c-b781-65e26b192979 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-a01a46d6-eb71-415e-9458-bb94cb86b799 Batch size: 10 Max retries: 8 ======================================== 23:44:15.497 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop. 23:44:17.741 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-21T18:14:27.608034Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 1aa4b339-bd29-4c4b-9c1f-3aec95e8698a Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-a01a46d6-eb71-415e-9458-bb94cb86b799 Batch size: 10 Max retries: 8 ======================================== 23:44:29.990 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-cb6cb528-9169-43ca-8264-289c093f8699 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-a01a46d6-eb71-415e-9458-bb94cb86b799 Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 23:44:38.368 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Inbox consumer started. Press Ctrl+C to stop. 23:44:40.413 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T18:14:17.606056200Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-21T18:14:17.642765200Z | durationMillis=10000, fault=post_publish_crash, expiresAt=2026-12-21T18:14:27.608034Z | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-21T18:14:20.029914500Z | retryCount=0, processExited=true, outboxStatus=CLAIMED, heartbeatStopped=true, expectedExitCode=70, exitCode=70 | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-21T18:14:22.319811300Z | eventId=e5aab5a3-7999-4bbf-abaa-977df70d6a37, outboxStatus=CLAIMED, observedInKafka=1 | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-21T18:14:25.577880Z | leaseExpired=true, eventId=e5aab5a3-7999-4bbf-abaa-977df70d6a37 | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-21T18:14:32.428389100Z | publishedInDatabase=true, outboxStatus=PUBLISHED, workerRestarted=true | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-21T18:14:33.785561Z | eventId=e5aab5a3-7999-4bbf-abaa-977df70d6a37, kafkaCopies=2, allCopiesHaveSameEventId=true | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-21T18:14:40.505602200Z | consumerGroupId=lyapunov-publish-window-verifier-cb6cb528-9169-43ca-8264-289c093f8699, topic=lyapunov-publish-window-a01a46d6-eb71-415e-9458-bb94cb86b799, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-21T18:14:40.515092800Z | consumerCommittedBothCopies=true, processedInboxRows=1, expectedCommittedOffset=2, committedOffset=2, businessEffects=1, kafkaCopies=2 | After committing both Kafka copies, the transactional inbox had applied the event only once
