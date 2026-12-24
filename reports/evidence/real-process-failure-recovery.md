# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-24T17:06:10.467728700Z
- **Finished:** 2026-12-24T17:06:32.363966400Z
- **Elapsed:** PT21.8962377S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-e09cbaf4-6064-4f06-bbc3-12b7d9d98d78 |
| classpath | lyapunov-0.1.1-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 2 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 2166 |
| restartRecoveryMillis | 5428 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 161 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-24T17:06:18.695053400Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-24T17:06:20.828698100Z | expected=6, publishedInDatabase=true, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-24T17:06:20.840139700Z | expiresAt=2026-12-24T17:06:24.829976Z, commandId=73, durationMillis=4000, fault=broker_outage | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-24T17:06:22.759268200Z | eventsRetried=3, fault=broker_outage, expectedRetries=3, chaosExceptionFingerprints=3, maxRetryCount=2 | Application-level broker-failure simulation caused ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-24T17:06:24.517441Z | observedInKafka=3, expected=3, publishedInDatabase=true, recoveryMillis=2166 | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-24T17:06:24.525257700Z | expiresAt=2026-12-24T17:06:28.517441Z, commandId=74, durationMillis=4000, fault=worker_crash | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-24T17:06:24.753215800Z | heartbeatStopped=true, expectedExitCode=70, processExited=true, exitCode=70 | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-24T17:06:25.835558800Z | statuses={1e5c0e6c-b10f-4be5-a455-4ab5927eee5c=PENDING, 12bf77cd-2ef5-41e6-9b7d-b5d453f06c0d=PENDING, 1358cbcf-b93d-40c5-816c-d7f4f5c61280=PENDING}, workerRunning=false | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-24T17:06:31.371257700Z | expected=3, downWindowMillis=6617, observedInKafka=3, workerRestarted=true, recoveryMillis=5428, publishedInDatabase=true | A fresh worker process drained the events queued while the worker was down
| end_to_end_reliability | PASS | 2026-12-24T17:06:32.283470500Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
