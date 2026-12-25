# Reliability evidence: real-process-failure-recovery

- **Verdict:** PASS
- **Started:** 2026-12-25T07:52:45.579609300Z
- **Finished:** 2026-12-25T07:53:10.616290200Z
- **Elapsed:** PT25.0366809S

## Summary

| Key | Value |
| --- | --- |
| scenario | real-process failure and recovery |
| workerId | lyapunov-evidence-worker |
| topic | lyapunov-evidence-ceb3037e-3c95-490a-b1a7-cfb47a1c54ab |
| classpath | lyapunov-0.2.0-all.jar |
| expectedEvents | 12 |

## Measured metrics

| Key | Value |
| --- | --- |
| injectedRetryEvents | 3 |
| maxRetryCount | 1 |
| chaosExceptionFingerprints | 3 |
| outageRecoveryMillis | 2131 |
| restartRecoveryMillis | 6647 |
| workerCrashExitCode | 70 |
| reliability | true |
| outboxRetriesTotal | 177 |
| outboxDeadLetters | 0 |
| consumerDeadLetters | 0 |
| recoveryCandidates | 0 |
| workerLog | reports\evidence\real-process-failure-recovery-worker.log |

## Observed steps

| Step | Status | At | Details |
| --- | --- | --- | --- |
| worker_start | PASS | 2026-12-25T07:52:56.303335500Z | workerId=lyapunov-evidence-worker | Started OutboxRelayWorkerCli as an operating-system process
| baseline_delivery | PASS | 2026-12-25T07:52:57.873077Z | publishedInDatabase=true, expected=6, observedInKafka=6 | Worker published events before any fault was injected
| fault_armed_broker_outage | PASS | 2026-12-25T07:52:57.883789300Z | expiresAt=2026-12-25T07:53:01.873852Z, fault=broker_outage, durationMillis=4000, commandId=78 | Fault armed through the shared PostgreSQL control channel
| fault_injected | PASS | 2026-12-25T07:52:59.744262900Z | expectedRetries=3, fault=broker_outage, eventsRetried=3, maxRetryCount=1, chaosExceptionFingerprints=3 | Application-level broker-failure simulation caused ChaosException failures and persisted retries
| fault_recovery | PASS | 2026-12-25T07:53:01.564522800Z | expected=3, observedInKafka=3, recoveryMillis=2131, publishedInDatabase=true | Events retried and published after the fault was cleared
| fault_armed_worker_crash | PASS | 2026-12-25T07:53:01.577766400Z | expiresAt=2026-12-25T07:53:05.564523Z, fault=worker_crash, durationMillis=4000, commandId=79 | Fault armed through the shared PostgreSQL control channel
| process_crash | PASS | 2026-12-25T07:53:01.946868300Z | heartbeatStopped=true, exitCode=70, processExited=true, expectedExitCode=70 | WORKER_CRASH exited the real worker process with the injected code
| events_queued_while_process_down | PASS | 2026-12-25T07:53:03.021092400Z | statuses={e35f367f-f3b0-40f0-a7c8-9db3f680a1cd=PENDING, 70e3dcbc-b15e-445c-8784-ea67d1f13595=PENDING, 0acea4c2-e988-45fb-a66a-b68a6d0276d8=PENDING}, workerRunning=false | Events remained safely in PostgreSQL while the worker was down
| process_recovery | PASS | 2026-12-25T07:53:09.678685600Z | downWindowMillis=7732, expected=3, publishedInDatabase=true, recoveryMillis=6647, workerRestarted=true, observedInKafka=3 | A fresh worker process drained the events queued while the worker was down
| end_to_end_reliability | PASS | 2026-12-25T07:53:10.513805400Z | missing=[], unexpected=[], orderingViolations=[], expectedCount=12, observedCount=12, duplicates=[] | One copy of every injected event was observed in this run, in order; at-least-once delivery with inbox deduplication, not a general exactly-once Kafka guarantee
