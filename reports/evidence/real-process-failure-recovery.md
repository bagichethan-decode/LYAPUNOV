# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-21T18:14:41.233945700Z
- **Finished:** 2026-12-21T18:14:56.890216800Z
- **Elapsed:** PT15.6562711S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-f8643f98-8dbd-442b-835f-2532b55a53b2 |
| classpath | lyapunov-0.1.0-SNAPSHOT-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 2051 |
| restartRecoveryMillis | 3545 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 110 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-21T18:14:46.141180200Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-21T18:14:47.681517900Z | publishedInDatabase=true, observedInKafka=6, expected=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-21T18:14:47.691816600Z | expiresAt=2026-12-21T18:14:51.682642Z, commandId=29, durationMillis=4000, fault=broker_outage | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-21T18:14:49.622047700Z | fault=broker_outage, expectedRetries=3, chaosExceptionFingerprints=3, maxRetryCount=1, eventsRetried=3 | Broker outage caused real ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-21T18:14:51.257971500Z | observedInKafka=3, expected=3, publishedInDatabase=true, recoveryMillis=2051 | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-21T18:14:51.264993200Z | expiresAt=2026-12-21T18:14:55.257972Z, commandId=30, durationMillis=4000, fault=worker_crash | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-21T18:14:51.534282700Z | heartbeatStopped=true, expectedExitCode=70, processExited=true, exitCode=70 | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-21T18:14:52.587066600Z | statuses={fcc2d609-bdf9-4e66-ab93-ab5a88fb5750=PENDING, 6649acf8-f555-46b5-bb09-408b5805f201=PENDING, 24acc508-b0fe-40b0-832f-cfc05a3b74a5=PENDING}, workerRunning=false | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-21T18:14:56.140194200Z | expected=3, downWindowMillis=4605, observedInKafka=3, workerRestarted=true, recoveryMillis=3545, publishedInDatabase=true | A fresh worker process drained the events queued during the outage
| end_to_end_reliability | PASS | 2026-12-21T18:14:56.800153600Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
