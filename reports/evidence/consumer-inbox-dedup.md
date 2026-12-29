# Reliability evidence: consumer-inbox-deduplication

- **Verdict:** PASS
- **Started:** 2026-12-29T17:58:39.249928100Z
- **Finished:** 2026-12-29T17:58:51.764103800Z
- **Elapsed:** PT12.5141757S

## Summary

| Key | Value |
| --- | --- |
| scenario | consumer inbox deduplication under real Kafka redelivery |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| topic | lyapunov-dedup-5812dfb6-11a5-4406-af2a-aa1bcdbb4b29 |
| consumerName | lyapunov-dedup-consumer-62ba434f |
| consumerGroupId | lyapunov-dedup-group-67669f0d-b44d-4ee8-9baa-fc7197a1c2ff |
| eventId | d0de1749-c484-49ef-b9f2-c14537c3470d |
| kafkaCopiesInTopic | 2 |
| totalTargetEventDeliveries | 4 |
| totalTargetEventDuplicateDetections | 3 |
| targetEventWorkExecutions | 1 |
| targetEventInboxRows | 1 |
| targetEventBusinessEffects | 1 |
| cleanupPerformed | true |

## Measured metrics

| Key | Value |
| --- | --- |
| round1CommittedRecords | 1 |
| round1WorkExecutions | 1 |
| round1DuplicateDetections | 0 |
| round1InboxRows | 1 |
| round1ProcessedInboxRows | 1 |
| round1BusinessEffects | 1 |
| round1CommittedOffset | 1 |
| round2CommittedRecords | 1 |
| round2WorkExecutions | 0 |
| round2DuplicateDetections | 1 |
| round2InboxRows | 1 |
| round2ProcessedInboxRows | 1 |
| round2BusinessEffects | 1 |
| round2CommittedOffset | 2 |
| round3CommittedRecords | 2 |
| round3WorkExecutions | 0 |
| round3DuplicateDetections | 2 |
| round3InboxRows | 1 |
| round3ProcessedInboxRows | 1 |
| round3BusinessEffects | 1 |
| round3CommittedOffset | 2 |
| eventId | d0de1749-c484-49ef-b9f2-c14537c3470d |
| correlationId | dedup-evidence-270335fa-e77f-4018-819c-a87ba6a24079 |
| consumerName | lyapunov-dedup-consumer-62ba434f |
| consumerGroupId | lyapunov-dedup-group-67669f0d-b44d-4ee8-9baa-fc7197a1c2ff |
| topic | lyapunov-dedup-5812dfb6-11a5-4406-af2a-aa1bcdbb4b29 |
| targetPartition | 1 |
| initialOffset | 0 |
| kafkaCopiesInTopic | 2 |
| totalTargetEventDeliveries | 4 |
| totalTargetEventDuplicateDetections | 3 |
| totalTargetEventWorkExecutions | 1 |
| inboxRowCount | 1 |
| processedInboxRowCount | 1 |
| businessEffects | 1 |
| deadLetterRows | 0 |
| controlEventId | e06b1b44-507c-4913-8690-47ec7cdf8ebb |
| controlEventBusinessEffects | 1 |
| targetBusinessEffectsAfterControl | 1 |
| totalConsumerBusinessEffectsAfterControl | 2 |
| workExecutionsIncludingControl | 2 |
| consumerInstancesStarted | 4 |
| deliveryGuarantee | at-least-once Kafka delivery with transactional inbox deduplication |
| cleanupPerformed | true |
| cleanup | {deletedDeadLetterRows=0, deletedProcessedProjectionRows=2, deletedInboxRows=2, deletedEventHistoryRows=6, deletedOutboxRows=2, deletedConsumerGroup=lyapunov-dedup-group-67669f0d-b44d-4ee8-9baa-fc7197a1c2ff, deletedTopic=lyapunov-dedup-5812dfb6-11a5-4406-af2a-aa1bcdbb4b29, removedOutboxIds=[d0de1749-c484-49ef-b9f2-c14537c3470d, e06b1b44-507c-4913-8690-47ec7cdf8ebb]} |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| topic_created_and_event_published | PASS | 2026-12-29T17:58:47.468076900Z | eventId=d0de1749-c484-49ef-b9f2-c14537c3470d, correlationId=dedup-evidence-270335fa-e77f-4018-819c-a87ba6a24079, relayProcessedRows=1, outboxStatus=PUBLISHED, partition=1, offset=0 | Published one outbox event to Kafka via the real OutboxRelayWorker and KafkaEventPublisher
| initial_processing | PASS | 2026-12-29T17:58:48.251163500Z | businessEffects=1, inboxRows=1, committedRecords=1, workExecutions=1, inboxProcessingResultBranch=PROCESSED (work.execute invoked once and inbox committed) | Real consumer processed the first delivery, inserted inbox and projection rows in one transaction, and committed the offset
| redelivered_same_event | PASS | 2026-12-29T17:58:48.964803Z | partitionEndOffsetAfterSecondCopy=2, firstOffset=0, eventId=d0de1749-c484-49ef-b9f2-c14537c3470d, physicalKafkaCopies=2, identicalKeyAndHeadersAndPayload=true | Produced a second physical Kafka record with identical key, value and headers (at-least-once redelivery)
| inbox_deduplicated_second_delivery | PASS | 2026-12-29T17:58:49.630626800Z | workExecutionsDuringRound=0, businessEffects=1, consumerInstance=fresh KafkaInboxConsumer #2 (empty in-memory state), inboxProcessingResultBranch=DUPLICATE (work.execute not invoked, offset still committed), duplicateDetections=1, recordsConsumedAndOffsetsCommitted=1, committedOffset=2, expectedCommittedOffset=2, inboxRows=1 | Fresh consumer consumed and committed the second physical Kafka copy, but PostgreSQL inbox suppressed the business write
| offset_replay_deduplicated | PASS | 2026-12-29T17:58:50.291466700Z | duplicateDetections=2, committedOffset=2, rewoundOffsetTo=0, workExecutionsDuringRound=0, recordsConsumedAndOffsetsCommitted=2 | After resetting group offsets, both Kafka records were consumed and committed again without re-running business work
| single_business_effect | PASS | 2026-12-29T17:58:50.310718600Z | processedInboxRows=1, physicalKafkaCopies=2, businessEffects=1, deadLetterRows=0, targetEventDeliveriesProcessedAndCommitted=4, duplicateDetections=3, workExecutions=1, inboxRows=1 | 4 physical record deliveries of the same event ID (2 distinct Kafka offsets + offset replay) produced 1 inbox row and 1 business projection
| distinct_event_control | PASS | 2026-12-29T17:58:51.615000300Z | controlEventId=e06b1b44-507c-4913-8690-47ec7cdf8ebb, controlBusinessEffects=1, totalConsumerBusinessEffects=2, targetBusinessEffectsAfterControl=1, controlRecordsCommitted=1 | Non-vacuity check: a distinct event ID is processed normally, proving deduplication is keyed on (consumer_name, event_id)
| cleanup | PASS | 2026-12-29T17:58:51.761094100Z | deletedDeadLetterRows=0, deletedProcessedProjectionRows=2, deletedInboxRows=2, deletedEventHistoryRows=6, deletedOutboxRows=2, deletedConsumerGroup=lyapunov-dedup-group-67669f0d-b44d-4ee8-9baa-fc7197a1c2ff, deletedTopic=lyapunov-dedup-5812dfb6-11a5-4406-af2a-aa1bcdbb4b29, removedOutboxIds=[d0de1749-c484-49ef-b9f2-c14537c3470d, e06b1b44-507c-4913-8690-47ec7cdf8ebb] | Removed only this run's database rows, consumer group offsets and per-run topic
