# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-21T17:12:01.763547100Z
- **Finished:** 2026-12-21T17:12:21.191935200Z
- **Elapsed:** PT19.4283881S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-00374a93-3693-4404-9096-a6ff09c216a4 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 1092 |
| restartRecoveryMillis | 5249 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 63 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T17:12:05.433170100Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-21T17:12:10.678673700Z | expected=6, publishedInDatabase=true, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-21T17:12:10.688158700Z | durationMillis=4000, fault=broker_outage, expiresAt=2026-12-21T17:12:14.679674Z, commandId=17 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-21T17:12:12.520921600Z | chaosExceptionFingerprints=3, maxRetryCount=1, eventsRetried=3, fault=broker_outage, expectedRetries=3 | Broker outage caused real ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-21T17:12:13.297240700Z | recoveryMillis=1092, observedInKafka=3, expected=3, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-21T17:12:13.302437400Z | durationMillis=4000, fault=worker_crash, expiresAt=2026-12-21T17:12:17.297241Z, commandId=18 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-21T17:12:14.063723200Z | exitCode=70, heartbeatStopped=true, expectedExitCode=70, processExited=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-21T17:12:15.121901700Z | workerRunning=false, statuses={fd6b9b12-01a1-4a9b-b97e-d90dcbd77b68=PENDING, 9b871e8b-726d-46fa-8bcb-45967844ed5c=PENDING, cfd7de72-e584-449b-8701-ee505a4b0243=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-21T17:12:20.380476Z | expected=3, downWindowMillis=6316, observedInKafka=3, workerRestarted=true, recoveryMillis=5249, publishedInDatabase=true | A fresh worker process drained the events queued during the outage
| end_to_end_reliability | PASS | 2026-12-21T17:12:21.107200600Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
