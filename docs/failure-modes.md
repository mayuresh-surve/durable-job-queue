# Failure modes

What happens to a job when a worker, the database or the network fails. Each outcome links to the test that shows it. **CI** tests run on every push. **Chaos** means `ops/chaos/run.sh`, which CI does not run; its 20 recorded runs are in [results.md](results.md#correctness-under-chaos).

Two rules cover almost everything below:

- **A job is never lost once its enqueue succeeded**, because it stays a row in Postgres until it is `completed` or `dead`.
- **A job may run more than once**, because a worker that goes quiet can't be told apart from one that died. Fencing protects the job's row, and `SideEffects.once` protects the handler's writes to the same database.

Times are for the default settings: 30 s lease, 5 s heartbeat, 30 s reaper interval.

## A worker fails

| Failure | What happens | Shown by |
|---|---|---|
| The process is killed mid-job (`kill -9`, OOM) | The job stays `running` until its lease expires. A reaper then requeues it, within about 60 s, and it runs again. The lost run counts as an attempt | CI: [`DeadWorkerRecoveryTest`](../src/test/java/com/jobqueue/DeadWorkerRecoveryTest.java). Chaos: 200 worker kills |
| A job crashes its worker every time | Each crash uses an attempt, so the job ends in `dead` after 4 instead of looping forever | CI: `ReaperTest.aJobOutOfAttemptsGoesToDead` |
| The worker is stopped normally (SIGTERM, a deploy) | It stops claiming and gives running handlers 20 s. A job still running then goes back to `queued` at once, with its attempt used | CI: [`GracefulShutdownTest`](../src/test/java/com/jobqueue/GracefulShutdownTest.java) |
| The worker freezes longer than its lease (long GC pause) | Another worker takes the job. When the first one wakes, its late write is rejected and the row is unchanged | CI: [`SlowWorkerFencingTest`](../src/test/java/com/jobqueue/SlowWorkerFencingTest.java), `WorkerTest.anOutcomeOfAJobTakenOverByAnotherWorkerIsDroppedAndCounted` |
| The handler throws | Retried with backoff, then `dead` after 4 attempts. `NonRetryableJobException` goes to `dead` at once | CI: `WorkerTest.aJobThatKeepsFailingEndsDeadAfterMaxAttemptsWithItsLastError`, `WorkerTest.aNonRetryableErrorEndsDeadOnTheFirstAttempt` |
| Two reapers find the same expired job | One moves it, the other changes 0 rows | CI: `ReaperTest.twoReapersAtOnceMoveEachJobExactlyOnce` |

## The database fails

| Failure | What happens | Shown by |
|---|---|---|
| Postgres is killed and restarts | Committed jobs survive crash recovery. Workers log errors and try again every 5 s until it is back. A job that finished while Postgres was down can't record it, so it runs again after its lease expires | CI: `JobLogTest.anOutcomeThatCannotBeSavedIsLoggedUnderTheJobsId` (the unsaved outcome). Chaos: 64 Postgres kills |
| Postgres is down while an app instance starts | The app exits, and Compose restarts it until Postgres answers | Chaos: some worker restarts land while Postgres is down |
| Faults keep hitting the same job | Every interrupted run uses an attempt, so after 4 the job goes to `dead`. It isn't lost, but someone has to replay it | CI: `ReaperTest.aJobOutOfAttemptsGoesToDead`, `JobControllerTest.replayPutsADeadJobBackInTheQueueWithItsAttemptsReset` |

## The network fails

| Failure | What happens | Shown by |
|---|---|---|
| Connections to Postgres are reset | The pool replaces them. The listener reconnects after 5 s, and until then workers find jobs by polling | CI: `ListenNotifyTest.withTheListenerDroppedJobsStillRunViaThePollAndTheListenerComesBack`. Chaos: every connection dropped 49 times |
| The network goes silent: no reset, no error, no reply | A thread waiting for a reply gives up after 20 s (`jobqueue.db.reply-timeout-seconds`) and tries again on a new connection. The listener checks its connection whenever it has heard nothing for 5 s | CI: [`SilentNetworkCutTest`](../src/test/java/com/jobqueue/SilentNetworkCutTest.java) |
| A worker is cut off from Postgres but keeps running | Its lease expires and another worker runs the job **at the same time**. The cut-off worker is not stopped; its result is dropped when it reconnects, and `jobqueue_fenced_total` goes up | CI: `WorkerTest.anOutcomeOfAJobTakenOverByAnotherWorkerIsDroppedAndCounted`, `SideEffectsTest.tenConcurrentRunsOfOneJobProduceOneSideEffect` |
| The app is cut off when a client calls `POST /jobs` | The client gets a 500 after waiting up to about 30 s for a connection, and no job is stored | CI: `SilentNetworkCutTest` |
| The reply to `POST /jobs` is lost | The client can't tell whether the job was stored. Repeating the request with the same `Idempotency-Key` returns the same job; without a key it creates a second one | CI: `JobControllerTest.repeatedKeyReturnsTheExistingJobAndCreatesOneRow`, `JobQueueTest.concurrentRequestsWithOneKeyCreateOneJob` |
| A `NOTIFY` is lost | The job waits for the next poll, at most 5 s | CI: `ListenNotifyTest` (as above) |

**The silent cut used to hang the app.** Before JQ-40 no reply timeout was set. In a manual test with two instances, cutting one off while its workers waited for a claim left both workers, its reaper and its listener waiting for good. The network came back and the process stayed up, but it completed 0 of the next 16 jobs, while the other instance did all 16.

The timeout has a cost: any statement that takes longer than 20 s is cut off, including a slow Flyway migration. Raise it for such a deploy.

## What to watch

| Signal | Means |
|---|---|
| `jobqueue_retries_total{reason="lease_expired"}` goes up | workers are dying, freezing or cut off |
| `jobqueue_fenced_total` goes up | a worker finished a job that was no longer its own, so the job may have run more than once: the lease is too short for real pauses, or the network is dropping |
| `jobqueue_dead_jobs` is above 0 | jobs used up their attempts and need a look, then a replay |
| `JobQueueOldestJobTooOld` or `JobQueueMetricsMissing` fires | work isn't being picked up, or the app can't be scraped |

## Not covered

- **Losing the Postgres disk loses the jobs.** There is one database, with no replica and no backup.
- **External side effects can happen twice.** An email or a payment needs the provider's own idempotency key, built from the job id; `SideEffects.once` can't undo a call made just before a crash.
- **A handler that never returns** keeps its worker thread, because heartbeats keep renewing its lease. There is no maximum run time.
