# Break-it demo: switching fencing off (JQ-35)

Fencing (design.md §6) makes every write a worker sends about a job check the job's current claim token, so a worker that lost its job can't change it. This page records what happens with that check removed: which test notices, and which one doesn't, and why.

Run on 2026-12-21 from commit `7570a7c`, on one laptop (Docker VM with 8 CPUs).

## How fencing was switched off

The token check was removed from all five fenced writes (heartbeat, complete, fail, dead-letter, release) in `JobQueue.java`. The `status = 'running'` check stays. The change was never committed.

```bash
sed -i '' 's/WHERE id = :id AND claim_token = :token AND status/WHERE id = :id AND status/' src/main/java/com/jobqueue/JobQueue.java
```

## 1. The fencing tests fail

`mvn test -Dtest='SlowWorkerFencingTest,FencingTest'` with fencing off: **7 of 10 fail.**

| Test | What the stale worker did, unfenced |
|---|---|
| `SlowWorkerFencingTest`: late complete | Marked the job `completed` while its new owner was still running it |
| `SlowWorkerFencingTest`: late fail | Put the job back in the queue, with its own error, while its new owner was still running it |
| `FencingTest`: stale complete | Changed the new owner's row (`stale write rejected`: expected false, was true) |
| `FencingTest`: stale fail | Requeued the new owner's job |
| `FencingTest`: stale heartbeat | Extended the new owner's lease |
| `FencingTest`: stale dead-letter | Moved the new owner's job to `dead` |
| `FencingTest`: stale release | Gave the new owner's job back to the queue on shutdown |

```
[ERROR] SlowWorkerFencingTest.aSlowWorkersLateCompleteIsRejectedWhileTheNewOwnerRunsTheJob:126 [A's late write accepted]
Expecting value to be false but was true
[ERROR] SlowWorkerFencingTest.aSlowWorkersLateFailIsRejectedWhileTheNewOwnerRunsTheJob:132 [A's late write accepted]
Expecting value to be false but was true
[ERROR] Tests run: 10, Failures: 7, Errors: 0, Skipped: 0
```

The 3 that still pass don't depend on the token: the new owner can still finish the job; a second write from the same worker after it finished changes nothing (the `status = 'running'` check, left in place, catches that); and an expired lease that wasn't reaped yet is still honoured. With the token check restored, all 10 pass.

## 2. The chaos test does not fail

`ops/chaos/run.sh` with fencing off, started 13:37:51: 100,000 jobs on 3 instances, with these faults:

```
    13:38:15  chaos: kill -9 app 30edfbc891be
    13:38:25  chaos: kill -9 app 8c57263300b4
    13:38:35  chaos: kill -9 app a3b256efb0c5
    13:38:37  chaos: kill -9 postgres
    13:38:48  chaos: kill -9 app a3b256efb0c5
    13:39:03  chaos: kill -9 app 8c57263300b4
    13:39:11  chaos: dropped 33 connections
    13:39:17  chaos: kill -9 app 8c57263300b4
    13:39:27  chaos: kill -9 postgres
    13:39:32  chaos: kill -9 app a3b256efb0c5
    13:39:46  chaos: dropped 33 connections
    13:39:49  chaos: kill -9 app a3b256efb0c5
    13:40:02  chaos: kill -9 postgres
    13:40:05  chaos: kill -9 app 30edfbc891be
    13:40:22  chaos: kill -9 app 30edfbc891be
```

```
  app instances                  3
  worker kill -9s                10
  postgres kill -9s              3
  times connections dropped      2
  jobs requested                 100000
  job rows                       100000
  completed                      100000
  dead                           0
  unfinished                     0
  went dead, then replayed       0
  effect rows                    100000
  jobs with exactly 1 effect     100000
  jobs with no effect (lost)     0
  jobs with >1 effect (dup)      0
  jobs run more than once        483
  total attempts                 100483
  drain time                     139 s (719 jobs/s)
```

**It passed.** No job was lost and no effect happened twice.

## Why only the targeted tests notice

There are two separate protections, and the chaos test only checks what the second one guards.

- **Fencing protects the job's row:** its status, lease, attempts and error. Without it, a worker that froze past its lease and woke up again can mark another worker's job finished, put it back in the queue, or extend its lease. The targeted tests make that happen on purpose and check the row, so they fail.
- **`SideEffects.once` protects the effect.** The chaos job writes its effect together with a marker row keyed by job id, in one transaction. However many times the job runs, and whatever a stale worker does to the row, the second effect insert is skipped. The chaos test checks effects, so it can't see the row damage.

So even when a stale write lands, the end result checked here is the same. A job wrongly put back in the queue runs again and its effect is skipped. A job wrongly marked completed has already had its effect, because a worker only reports completion after its effect transaction commits. (The run doesn't count how many stale writes landed: with the token check gone, nothing can tell a stale write from a valid one.)

**What this means for real handlers.** A handler whose effect isn't in the same database (an email, a payment call) can't use the marker row. For those, fencing still doesn't stop the duplicate on its own: a stale worker may have sent the email before its write was rejected. Such effects need an idempotency key at the provider. Fencing keeps the queue's own record correct; it doesn't make the work happen once.

## Reproduce

```bash
sed -i '' 's/WHERE id = :id AND claim_token = :token AND status/WHERE id = :id AND status/' src/main/java/com/jobqueue/JobQueue.java
mvn test -Dtest='SlowWorkerFencingTest,FencingTest'   # 7 of 10 fail
ops/chaos/run.sh                                       # passes
git checkout src/main/java/com/jobqueue/JobQueue.java
```

The chaos run's counts will differ from run to run.
