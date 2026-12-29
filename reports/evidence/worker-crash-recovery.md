# Reliability evidence: worker-crash-recovery

- **Verdict:** PASS
- **Started:** 2026-12-29T18:27:39.332280400Z
- **Finished:** 2026-12-29T18:28:20.412175800Z
- **Elapsed:** PT41.0798954S

## Summary

| Key | Value |
| --- | --- |
| scenario | worker crash and lease-based recovery of real relay processes |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| killMechanism | Process.destroyForcibly() (OS hard kill, no JVM shutdown hook) |
| topic | lyapunov-crash-5aa296f3bdcb |
| correlationId | crash-00e74601-c7ae-460d-9357-33a2d9d7f50c |
| batchSize | 200 |
| publishedBeforeKill | 5 |
| abandonedClaimedAtKill | 95 |
| abandonedReclaimedByWorkerB | 95 |
| prematureReclaimCount | 0 |
| killToFirstReclaimByBMillis | 7070 |
| killToAllOutboxPublishedMillis | 12316 |
| physicalKafkaRecordsForBatch | 201 |
| extraPhysicalKafkaCopies | 1 |
| businessEffectsPerEvent | 1 |
| verifierRawVerdict | FAIL |
| cleanupPerformed | true |

## Measured metrics

| Key | Value |
| --- | --- |
| correlationId | crash-00e74601-c7ae-460d-9357-33a2d9d7f50c |
| workerAId | lyapunov-crash-a-5aa296f3bdcb |
| workerBId | lyapunov-crash-b-5aa296f3bdcb |
| consumerName | lyapunov-crash-consumer-5aa296f3bdcb |
| consumerGroupId | lyapunov-crash-group-5aa296f3bdcb |
| topic | lyapunov-crash-5aa296f3bdcb |
| partitions | 3 |
| batchSize | 200 |
| leaseSeconds | 5 |
| workerBatchSize | 100 |
| minPublishedBeforeKillThreshold | 5 |
| minAbandonedClaimedThreshold | 50 |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| activeChaosCommandsAtStart | 0 |
| workerAAliveAtKillTrigger | true |
| workerAAliveAfterKill | false |
| workerAExitCode | 1 |
| workerAKillSignalToExitMillis | 0 |
| workerAHeartbeatStatusAfterKill | RUNNING |
| workerAInstanceId | d7d424df-f1ad-4bfe-885e-5dd5688d145f |
| workerADistinctClaimedEvents | 100 |
| publishedBeforeKill | 5 |
| abandonedClaimedAtKill | 95 |
| unexpiredLeaseCountAtKill | 95 |
| minLeaseRemainingAtKillMillis | 3514 |
| prematureReclaimCount | 0 |
| abandonedReclaimedByWorkerB | 95 |
| abandonedWithNewClaimToken | 95 |
| publishedBeforeKillReclaimedByB | 0 |
| killToFirstReclaimByBMillis | 7070 |
| killToAllOutboxPublishedMillis | 12316 |
| minReclaimTimestampMinusLeaseExpiryMillis | 2240 |
| outboxPublishedCount | 200 |
| outboxPendingCount | 0 |
| outboxClaimedCount | 0 |
| outboxOtherStatusCount | 0 |
| workerBInstanceId | 3035676c-80f7-417a-9848-2203c17fb917 |
| eventHistoryPublishedRowsForBatch | 200 |
| workerAHeartbeatFrozenAfterKill | true |
| workerAHeartbeatStatusAtEnd | RUNNING |
| consumerBusinessEffectRows | 200 |
| consumerDistinctBusinessEffectEventIds | 200 |
| consumerInboxRows | 200 |
| consumerProcessedInboxRows | 200 |
| consumerDeadLetterRows | 0 |
| consumerGroupPartitionsCaughtUp | 3 |
| consumerProcessedMatchingBatchIds | 200 |
| physicalKafkaRecordsForBatch | 201 |
| kafkaDistinctEventIds | 200 |
| kafkaUnknownEventIdsForCorrelation | 0 |
| extraPhysicalKafkaCopies | 1 |
| verifierExpected | 200 |
| verifierMissing | 0 |
| verifierDuplicates | 1 |
| verifierOrderingIssues | 0 |
| verifierUnexpected | 0 |
| verifierOutsideRetention | 0 |
| verifierReliable | false |
| verifierExitCode | 1 |
| verifierVerdict | FAIL |
| verifierRawVerdict | FAIL |
| cleanupPerformed | true |
| cleanup | {correlationId=crash-00e74601-c7ae-460d-9357-33a2d9d7f50c, consumerName=lyapunov-crash-consumer-5aa296f3bdcb, topicExplicitlyProvided=false, deletedTopic=lyapunov-crash-5aa296f3bdcb, remainingGroupOffsets=0, deletedDatabaseRowsScope=correlation_id and consumer_name and worker ids of this run} |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| topic_created_and_batch_enqueued | PASS | 2026-12-29T18:27:49.229756400Z | enqueuedRows=200, topic=lyapunov-crash-5aa296f3bdcb, topicPartitions=3, correlationId=crash-00e74601-c7ae-460d-9357-33a2d9d7f50c, activeChaosCommandsAtStart=0 | Enqueued batch with unique aggregate IDs on a dedicated topic
| worker_a_started | PASS | 2026-12-29T18:28:02.893573Z | workerId=lyapunov-crash-a-5aa296f3bdcb, pid=32308, instanceId=d7d424df-f1ad-4bfe-885e-5dd5688d145f, alive=true | Real OutboxRelayWorkerCli child JVM started with RUNNING heartbeat
| worker_a_hard_killed_with_unexpired_claims | PASS | 2026-12-29T18:28:04.559470300Z | aliveAtKillTrigger=true, aliveAfterKill=false, exitCode=1, killSignalToExitMillis=0, heartbeatStatusAfterKill=RUNNING, publishedBeforeKill=5, abandonedClaimedAtKill=95, unexpiredLeaseCountAtKill=95, minLeaseRemainingAtKillMillis=3514, allAbandonedClaimedByA=true, allAbandonedHaveClaimToken=true | Hard-killed worker A via Process.destroyForcibly() without shutdown hook while leases remained
| worker_b_reclaimed_expired_leases_with_fencing_tokens | PASS | 2026-12-29T18:28:16.873914Z | abandonedAtKill=95, abandonedReclaimedByWorkerB=95, abandonedWithNewClaimToken=95, prematureReclaimCount=0, publishedBeforeKillReclaimedByB=0, minReclaimTimestampMinusLeaseExpiryMillis=2240, killToFirstReclaimByBMillis=7070 | Reclaimed via lease expiry (claim token rotated, retry_count not relied upon); no pre-expiry steals within transaction timestamp tolerance
| outbox_drained_and_dead_worker_heartbeat_frozen | PASS | 2026-12-29T18:28:16.882163700Z | outboxPublishedCount=200, outboxPendingCount=0, outboxClaimedCount=0, outboxOtherStatusCount=0, eventHistoryPublishedRowsForBatch=200, killToFirstReclaimByBMillis=7070, killToAllOutboxPublishedMillis=12316, workerAHeartbeatFrozenAfterKill=true | All expected events reached PUBLISHED exactly once in event_history; killed worker heartbeat was never marked STOPPED and never updated again
| consumer_inbox_and_business_effects_converged_once_per_event | PASS | 2026-12-29T18:28:17.069064600Z | businessEffectRows=200, distinctBusinessEffectEventIds=200, inboxRows=200, processedInboxRows=200, deadLetterRows=0, partitionsCaughtUp=3, partitions=3, processedMatchingBatchIds=200 | Transactional inbox guarantees one committed business projection per event_id despite any at-least-once Kafka duplicates produced by the crash
| physical_kafka_copies_and_live_verifier_observed | PASS | 2026-12-29T18:28:20.007835900Z | physicalKafkaRecordsForBatch=201, extraPhysicalKafkaCopies=1, kafkaDistinctEventIds=200, kafkaUnknownEventIdsForCorrelation=0, verifierRawVerdict=FAIL, verifierReliable=false, verifierDuplicates=1, verifierMissing=0 | Observed physical Kafka copies honestly; ReliabilityVerifier PASS iff no duplicates/missing/unexpected/ordering issues, while inbox still yields one business effect per event
| cleanup | PASS | 2026-12-29T18:28:20.408733500Z | correlationId=crash-00e74601-c7ae-460d-9357-33a2d9d7f50c, consumerName=lyapunov-crash-consumer-5aa296f3bdcb, topicExplicitlyProvided=false, deletedTopic=lyapunov-crash-5aa296f3bdcb, remainingGroupOffsets=0, deletedDatabaseRowsScope=correlation_id and consumer_name and worker ids of this run | Removed only this run's database rows, consumer group offsets and per-run topic
