# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-26T08:01:50.188930700Z
- **Finished:** 2026-12-26T08:02:14.768156100Z
- **Elapsed:** PT24.5792254S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-18d05318-9e89-4cde-a249-ebc2feea45aa |
| classpath | lyapunov-0.3.1-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 2101 |
| restartRecoveryMillis | 6389 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 195 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-26T08:02:00.988485600Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-26T08:02:02.614337300Z | expected=6, publishedInDatabase=true, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-26T08:02:02.624063300Z | durationMillis=4000, fault=broker_outage, expiresAt=2026-12-26T08:02:06.614337Z, commandId=86 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-26T08:02:04.453708900Z | chaosExceptionFingerprints=3, maxRetryCount=1, eventsRetried=3, fault=broker_outage, expectedRetries=3 | Application-level broker-failure simulation caused ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-26T08:02:06.247823Z | recoveryMillis=2101, observedInKafka=3, expected=3, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-26T08:02:06.254692200Z | durationMillis=4000, fault=worker_crash, expiresAt=2026-12-26T08:02:10.247823Z, commandId=87 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-26T08:02:06.473923500Z | exitCode=70, heartbeatStopped=true, expectedExitCode=70, processExited=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-26T08:02:07.538178100Z | workerRunning=false, statuses={ace210f9-214d-4ada-9e92-be90c8317202=PENDING, 683a4b8c-61fa-4c5e-b70f-317ecada78ab=PENDING, d0a3d0a0-ecbe-4c4e-abe4-4d0538e273b8=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-26T08:02:13.944461Z | expected=3, downWindowMillis=7470, observedInKafka=3, workerRestarted=true, recoveryMillis=6389, publishedInDatabase=true | A fresh worker process drained the events queued while the worker was down
| end_to_end_reliability | PASS | 2026-12-26T08:02:14.676727800Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
