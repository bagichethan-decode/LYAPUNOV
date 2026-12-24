# Reliability evidence: publish-window-dedup

- **Verdict:** PASS
- **Started:** 2026-12-24T17:06:33.021482600Z
- **Finished:** 2026-12-24T17:07:06.145039400Z
- **Elapsed:** PT33.1235568S

## Summary

| Key | Value |
| --- | --- |
| scenario | publish crash window and inbox deduplication |
| workerId | lyapunov-publish-window-worker |
| consumerName | lyapunov-publish-window-consumer |
| consumerGroupId | lyapunov-publish-window-verifier-1c18629f-ad63-4756-8dba-4bfe0d3e6109 |
| topic | lyapunov-publish-window-63f69327-5e60-48fc-a736-2414bfb73568 |
| classpath | lyapunov-0.1.1-all.jar |

## Measured metrics

| Key | Value |
| --- | --- |
| eventId | eace711a-1929-42c5-859b-9c1823052ef0 |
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
| crashWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: 0c0b8da8-e828-43be-9290-5a408dccc634 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-63f69327-5e60-48fc-a736-2414bfb73568 Batch size: 10 Max retries: 8 ======================================== 22:36:39.310 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop. 22:36:41.781 WARN  c.lyapunov.chaos.ChaosControlService - Chaos fault armed from database: fault=post_publish_crash expiresAt=2026-12-24T17:06:51.613320Z requestedBy=publish-window-evidence-cli Chaos post_publish_crash injected; exiting with 70 Relay worker stopped.  |
| replayWorkerLog | ======================================== LYAPUNOV OUTBOX RELAY WORKER ======================================== Worker ID: lyapunov-publish-window-worker Instance ID: d7e78de5-f084-43ef-a6dd-c14a29ffa627 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-63f69327-5e60-48fc-a736-2414bfb73568 Batch size: 10 Max retries: 8 ======================================== 22:36:52.522 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Relay worker started. Press Ctrl+C to stop.  |
| consumerLog | ======================================== LYAPUNOV KAFKA INBOX CONSUMER ======================================== Consumer name: lyapunov-publish-window-consumer Kafka group: lyapunov-publish-window-verifier-1c18629f-ad63-4756-8dba-4bfe0d3e6109 Database: jdbc:postgresql://localhost:5432/lyapunov Kafka: localhost:9092 Topic: lyapunov-publish-window-63f69327-5e60-48fc-a736-2414bfb73568 Max business attempts: 5 Max poll records: 10 Max poll interval (ms): 300000 ======================================== 22:37:00.815 INFO  com.lyapunov.schema.SchemaBootstrap - LYAPUNOV schema verified/applied from /db/init.sql Inbox consumer started. Press Ctrl+C to stop. 22:37:05.969 INFO  c.lyapunov.cli.KafkaInboxConsumerCli - Processed 2 Kafka record(s) for consumer=lyapunov-publish-window-consumer  |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-24T17:06:41.610853600Z | workerId=lyapunov-publish-window-worker | Started a real OutboxRelayWorkerCli process
| fault_armed_post_publish_crash | PASS | 2026-12-24T17:06:41.627131700Z | durationMillis=10000, fault=post_publish_crash, expiresAt=2026-12-24T17:06:51.613320Z | Armed a fatal fault in the shared PostgreSQL chaos channel
| crash_before_publication | PASS | 2026-12-24T17:06:43.096624600Z | expectedExitCode=70, exitCode=70, retryCount=0, processExited=true, outboxStatus=CLAIMED, heartbeatStopped=true | Worker died after the fault; PostgreSQL had not marked the event PUBLISHED
| kafka_accepted_before_publication | PASS | 2026-12-24T17:06:45.077159700Z | observedInKafka=1, eventId=eace711a-1929-42c5-859b-9c1823052ef0, outboxStatus=CLAIMED | Kafka had already acknowledged the record when the worker died
| lease_expired_for_replay | PASS | 2026-12-24T17:06:49.668193700Z | eventId=eace711a-1929-42c5-859b-9c1823052ef0, leaseExpired=true | The abandoned claim became eligible for another worker cycle
| replay_published | PASS | 2026-12-24T17:06:55.515737300Z | workerRestarted=true, publishedInDatabase=true, outboxStatus=PUBLISHED | A fresh worker republished the event after the lease expired
| duplicate_kafka_delivery | PASS | 2026-12-24T17:06:56.462847400Z | allCopiesHaveSameEventId=true, eventId=eace711a-1929-42c5-859b-9c1823052ef0, kafkaCopies=2 | Kafka delivered the same event twice because publication was not committed before the crash
| consumer_committed_both_copies | PASS | 2026-12-24T17:07:06.082335700Z | consumerGroupId=lyapunov-publish-window-verifier-1c18629f-ad63-4756-8dba-4bfe0d3e6109, topic=lyapunov-publish-window-63f69327-5e60-48fc-a736-2414bfb73568, partition=0, kafkaCopies=2, expectedCommittedOffset=2, committedOffset=2 | The consumer group committed past both Kafka copies
| single_business_effect | PASS | 2026-12-24T17:07:06.095058600Z | expectedCommittedOffset=2, committedOffset=2, businessEffects=1, kafkaCopies=2, consumerCommittedBothCopies=true, processedInboxRows=1 | After committing both Kafka copies, the transactional inbox had applied the event only once
