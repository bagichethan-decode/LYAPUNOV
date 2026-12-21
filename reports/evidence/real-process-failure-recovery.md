# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-21T16:38:38.500617800Z
- **Finished:** 2026-12-21T16:38:49.513115300Z
- **Elapsed:** PT11.0124975S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-3ce7a39c-d56c-414a-8ad5-10909bbb5896 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 1939 |
| restartRecoveryMillis | 1648 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 48 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T16:38:39.902226Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-21T16:38:42.546976400Z | publishedInDatabase=true, expected=6, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-21T16:38:42.555563500Z | expiresAt=2026-12-21T16:38:46.546976Z, fault=broker_outage, durationMillis=4000, commandId=11 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-21T16:38:44.235854Z | expectedRetries=3, fault=broker_outage, eventsRetried=3, maxRetryCount=1, chaosExceptionFingerprints=3 | Broker outage caused real ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-21T16:38:46.003434200Z | expected=3, observedInKafka=3, recoveryMillis=1939, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-21T16:38:46.009624600Z | expiresAt=2026-12-21T16:38:50.003434Z, fault=worker_crash, durationMillis=4000, commandId=12 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-21T16:38:46.189752400Z | heartbeatStopped=true, exitCode=70, processExited=true, expectedExitCode=70 | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-21T16:38:47.217944300Z | statuses={9a39d2ee-0bb4-4d24-91e7-27d7d96f33e3=PENDING, e145fdd4-1b76-4ae3-84d8-08853aad50c3=PENDING, 1229c467-3e42-4322-8f32-597d6aa00292=PENDING}, workerRunning=false | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-21T16:38:48.869865300Z | downWindowMillis=2680, expected=3, publishedInDatabase=true, recoveryMillis=1648, workerRestarted=true, observedInKafka=3 | A fresh worker process drained the events queued during the outage
| end_to_end_reliability | PASS | 2026-12-21T16:38:49.447810Z | missing=[], unexpected=[], orderingViolations=[], expectedCount=12, observedCount=12, duplicates=[] | Every injected event was observed exactly once in order
