# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-21T16:34:05.984716400Z
- **Finished:** 2026-12-21T16:34:15.478433300Z
- **Elapsed:** PT9.4937169S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-d93acc7c-0049-4a6f-8ad8-ea1858a8a087 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 1020 |
| restartRecoveryMillis | 1753 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 36 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T16:34:07.187679800Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-21T16:34:08.938309500Z | expected=6, publishedInDatabase=true, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-21T16:34:08.944444800Z | durationMillis=4000, fault=broker_outage, expiresAt=2026-12-21T16:34:12.938310Z, commandId=9 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-21T16:34:10.635127800Z | chaosExceptionFingerprints=3, maxRetryCount=1, eventsRetried=3, fault=broker_outage, expectedRetries=3 | Broker outage caused real ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-21T16:34:11.473016800Z | recoveryMillis=1020, observedInKafka=3, expected=3, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-21T16:34:11.478175600Z | durationMillis=4000, fault=worker_crash, expiresAt=2026-12-21T16:34:15.473017Z, commandId=10 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-21T16:34:12.031123900Z | exitCode=70, heartbeatStopped=true, expectedExitCode=70, processExited=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-21T16:34:13.078804800Z | workerRunning=false, statuses={ab9da297-7387-4b10-b5c8-8df3196f85d3=PENDING, e65f839c-e899-407d-ad55-7c552e455079=PENDING, 56d72203-8b02-4e73-94a9-a147f9cee1b2=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-21T16:34:14.836450700Z | expected=3, downWindowMillis=2805, observedInKafka=3, workerRestarted=true, recoveryMillis=1753, publishedInDatabase=true | A fresh worker process drained the events queued during the outage
| end_to_end_reliability | PASS | 2026-12-21T16:34:15.419327400Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | Every injected event was observed exactly once in order
