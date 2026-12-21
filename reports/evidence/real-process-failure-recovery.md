# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-21T16:25:09.578970400Z
- **Finished:** 2026-12-21T16:25:19.439452400Z
- **Elapsed:** PT9.860482S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-a12bee39-2eeb-499f-897d-6a4bb70db461 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 586 |
| restartRecoveryMillis | 1854 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 29 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T16:25:10.922435100Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-21T16:25:12.810705200Z | observedInKafka=6, publishedInDatabase=true, expected=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-21T16:25:12.816201800Z | fault=broker_outage, durationMillis=4000, commandId=7, expiresAt=2026-12-21T16:25:16.810705Z | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-21T16:25:14.486856900Z | maxRetryCount=1, chaosExceptionFingerprints=3, expectedRetries=3, fault=broker_outage, eventsRetried=3 | Broker outage caused real ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-21T16:25:14.911234600Z | recoveryMillis=586, publishedInDatabase=true, expected=3, observedInKafka=3 | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-21T16:25:14.913261900Z | fault=worker_crash, durationMillis=4000, commandId=8, expiresAt=2026-12-21T16:25:18.911235Z | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-21T16:25:15.841093600Z | exitCode=70, processExited=true, expectedExitCode=70, heartbeatStopped=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-21T16:25:16.886889200Z | workerRunning=false, statuses={2a9b1918-a590-4da7-8139-baae27d5ca1a=PENDING, 9fa2b22e-1a9f-431e-b0e4-b0a97e210bb1=PENDING, 19bc6a35-96e4-46fa-be37-aa6cdca6c707=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-21T16:25:18.746967600Z | publishedInDatabase=true, recoveryMillis=1854, workerRestarted=true, observedInKafka=3, downWindowMillis=2905, expected=3 | A fresh worker process drained the events queued during the outage
| end_to_end_reliability | PASS | 2026-12-21T16:25:19.366829100Z | orderingViolations=[], expectedCount=12, observedCount=12, duplicates=[], missing=[], unexpected=[] | Every injected event was observed exactly once in order
