# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-22T18:21:43.675601800Z
- **Finished:** 2026-12-22T18:22:04.832981100Z
- **Elapsed:** PT21.1573793S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-537784cc-0e69-493b-8939-307336515e9c |
| classpath | lyapunov-0.1.0-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 2007 |
| restartRecoveryMillis | 5341 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 149 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-22T18:21:51.896152300Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-22T18:21:53.667011700Z | expected=6, publishedInDatabase=true, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-22T18:21:53.681781700Z | durationMillis=4000, fault=broker_outage, expiresAt=2026-12-22T18:21:57.668031Z, commandId=71 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-22T18:21:55.550225500Z | chaosExceptionFingerprints=3, maxRetryCount=1, eventsRetried=3, fault=broker_outage, expectedRetries=3 | Application-level broker-failure simulation caused ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-22T18:21:57.206564900Z | recoveryMillis=2007, observedInKafka=3, expected=3, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-22T18:21:57.211394100Z | durationMillis=4000, fault=worker_crash, expiresAt=2026-12-22T18:22:01.206565Z, commandId=72 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-22T18:21:57.537576300Z | exitCode=70, heartbeatStopped=true, expectedExitCode=70, processExited=true | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-22T18:21:58.606764400Z | workerRunning=false, statuses={1ae417c4-64a1-4bdc-b301-624f5319fb55=PENDING, d0059530-b3ec-4420-9970-6f74d9541eee=PENDING, e909fed5-6165-45e9-9975-3c1cd0ebd276=PENDING} | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-22T18:22:03.960811400Z | expected=3, downWindowMillis=6423, observedInKafka=3, workerRestarted=true, recoveryMillis=5341, publishedInDatabase=true | A fresh worker process drained the events queued while the worker was down
| end_to_end_reliability | PASS | 2026-12-22T18:22:04.742918200Z | unexpected=[], missing=[], duplicates=[], observedCount=12, expectedCount=12, orderingViolations=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
