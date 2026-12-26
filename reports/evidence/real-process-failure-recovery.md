# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-26T06:19:09.715349Z
- **Finished:** 2026-12-26T06:19:32.384654100Z
- **Elapsed:** PT22.6693051S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-c7fc082f-4bb4-4865-a98a-509314298ab8 |
| classpath | lyapunov-0.3.0-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 659 |
| restartRecoveryMillis | 6198 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 183 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-26T06:19:19.649333700Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-26T06:19:21.125323900Z | expected=6, observedInKafka=6, publishedInDatabase=true | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-26T06:19:21.135887600Z | fault=broker_outage, durationMillis=4000, commandId=82, expiresAt=2026-12-26T06:19:25.126506Z | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-26T06:19:22.967845800Z | eventsRetried=3, maxRetryCount=1, chaosExceptionFingerprints=3, expectedRetries=3, fault=broker_outage | Application-level broker-failure simulation caused ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-26T06:19:23.321393200Z | recoveryMillis=659, publishedInDatabase=true, expected=3, observedInKafka=3 | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-26T06:19:23.328818900Z | fault=worker_crash, durationMillis=4000, commandId=83, expiresAt=2026-12-26T06:19:27.321393Z | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-26T06:19:24.287236400Z | exitCode=70, processExited=true, expectedExitCode=70, heartbeatStopped=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-26T06:19:25.360120200Z | workerRunning=false, statuses={17cdf6a7-f856-43b6-8243-600c3af95b6a=PENDING, 20b62431-4a8f-4d79-bd72-d9d9202d46fa=PENDING, 2fe9c807-65a2-4b4e-ba9a-e30c84cb6579=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-26T06:19:31.571401800Z | publishedInDatabase=true, recoveryMillis=6198, workerRestarted=true, observedInKafka=3, downWindowMillis=7283, expected=3 | A fresh worker process drained the events queued while the worker was down
| end_to_end_reliability | PASS | 2026-12-26T06:19:32.297999800Z | orderingViolations=[], expectedCount=12, observedCount=12, duplicates=[], missing=[], unexpected=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
