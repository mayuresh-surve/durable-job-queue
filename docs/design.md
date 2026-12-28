# Durable job queue on PostgreSQL — design v1

Status: **v1**. Skeptic review and answers in section 14.

## 1. What we promise

- **At-least-once delivery.** A job may run more than once (worker crash, lease expiry, network blip). It is never silently lost.
- **Handlers must be idempotent.** Protecting external side effects (charging a card, sending an email) is the handler's job, and must be atomic: a unique constraint on job id in the side-effect table, or an idempotency key passed to the downstream provider. A "check then act" lookup is not enough (two workers can both check, both see nothing, both act).
- **No ordering guarantee.** Jobs are claimed roughly in `run_at` order, but with concurrent workers job 2 may finish before job 1.

## 2. Why PostgreSQL

- **Transactional enqueue:** a job can be inserted in the same transaction as the business data that caused it. Both commit or neither does. A separate broker cannot give this. This is the transactional outbox pattern, with the jobs table as the outbox.
  - Delivered by a **Java library method**, `jobQueue.enqueue(type, payload, key)`, that joins the caller's current Spring transaction.
  - Only for services that use **the same Postgres database** as the jobs table.
  - `POST /jobs` stays for everyone else. It does **not** give this guarantee.
  - Cost: callers are coupled to our schema, schema changes need coordinating, and the queue cannot move to its own database without losing the guarantee.
  - Proven by a demo `orders` table and a test: roll back the order, and the job is gone too.
- **`FOR UPDATE SKIP LOCKED`** lets many workers claim concurrently without blocking each other or taking the same row.
- **One less system** to run, back up and monitor.

**When to use something else:**
- Kafka: replay of history, fan-out to many consumers, ordered streams.
- SQS: no need for transactional enqueue, prefer fully managed.
- Either: write volume high enough that row churn and vacuum become the bottleneck.

Throughput ceiling: measured in JQ-36 / JQ-37, recorded in `docs/`. No number is claimed before that.

## 3. Job lifecycle

Statuses: `queued`, `running`, `completed`, `dead`.

| From | To | Who | When |
|---|---|---|---|
| — | queued | API | enqueue (`run_at = now()` unless scheduled) |
| queued | running | worker (claim) | `run_at <= now()`; sets `claim_token`, `locked_by`, `lease_expires_at`, `attempts + 1` |
| running | completed | worker | handler succeeds (fenced write) |
| running | queued | worker | retryable failure, attempts left: `run_at` = now + backoff, `last_error` set (fenced write) |
| running | dead | worker | non-retryable error, or no attempts left (fenced write) |
| running | queued | reaper | lease expired, attempts left |
| running | dead | reaper | lease expired, no attempts left |
| running | queued | worker | graceful shutdown (JQ-20): release current job; the attempt stays counted (accepted: shutdowns are rare and it keeps the counter simple) |
| dead | queued | operator | manual replay from the dead-letter list; resets `attempts` to 0 and `run_at` to now |

There is no `failed` status: a failure is an event that moves the job to `queued` or `dead`.

## 4. Claim

Short transaction: lock, mark `running` with a lease, commit. The handler runs **outside** any transaction.

Holding the row lock for the whole handler was rejected because:
- a crash already releases the lock, so leases, heartbeats and fencing would be pointless;
- each running job would pin a pool connection, capping concurrency at pool size;
- long transactions hold back VACUUM and bloat the table;
- the `running` status would be uncommitted, so nobody else could see it.

Claim shape:

```
WHERE status = 'queued' AND run_at <= now()
ORDER BY run_at
LIMIT :batch
FOR UPDATE SKIP LOCKED
```

**Waking workers: LISTEN/NOTIFY plus a fallback poll.**
- After an enqueue commits, the instance sends `NOTIFY jobs`, **at most once every 10 ms** (`jobqueue.notify.min-interval`) however many jobs arrived in between, as its own short statement. Sending it after the commit means no worker wakes for a job it cannot see yet, and a rolled-back enqueue sends nothing. Replay, the reaper and shutdown release ring the same way.
  - It used to be a `NOTIFY` inside every enqueue transaction. Postgres lets only one transaction that sent a `NOTIFY` commit at a time, which capped enqueue at about 6,000 jobs/s (JQ-36, see [results](results.md)). The cost: an idle worker can wake up to 10 ms later.
- **One listener connection per app instance**, kept outside the pool, wakes idle workers. The notify carries no payload; it is only a doorbell, and workers still claim with `SKIP LOCKED`.
- Notifications are not durable (lost if the listener is disconnected) and do not fire when a scheduled or retried job becomes due. So every idle worker also **polls every 5 s**. That interval is how late a due retry can start.

Setting `run_at = now()` on enqueue means one column orders new jobs (FIFO) and retries (not before their backoff). A partial index on `(run_at) WHERE status = 'queued'` keeps the claim fast as completed rows pile up.

**Priorities (JQ-25).** `priority` is an int, 0 normal, higher first, -100..100 at the API. To stop a stream of high-priority work from starving old low-priority jobs, the claim has two tiers:
1. **Starved:** jobs due longer than `jobqueue.priority.max-wait` (5 min), oldest first, ahead of everything else.
2. **By priority:** the rest of the batch, `ORDER BY priority DESC, run_at`.

Each tier uses its own partial index (`(run_at)` and `(priority DESC, run_at)`), so a claim reads a few index entries instead of sorting every due job by a computed "aged priority" score. Bound: a due job waits at most about max-wait plus the time to drain the starved jobs older than it.

The final `UPDATE` picks its rows with `id = ANY(ARRAY(SELECT id FROM next))`, not a join. Tier 2's limit (`batch - count(starved)`) is unknown at planning time, so Postgres guesses 10% of the queue, and once the table has fresh statistics it joined those ids to `jobs` with a full scan on every claim. The array form uses the primary key. `ClaimTest` fails if a claim scans the whole table.

## 5. Lease, heartbeat and reaper

- Lease: **30 s** (configurable). Heartbeat: every **5 s**, from the worker to the database, extending `lease_expires_at`. Six missed heartbeats before the lease is lost.
- Short lease chosen to fail fast. Cost: a pause longer than 30 s (GC, DB failover) expires a live worker's lease and the job runs twice, which at-least-once allows.
- `attempts` is incremented **on claim**, so a lease expiry counts as an attempt the same way a failure does. A job that crashes its worker every time ends in `dead`, not an infinite loop.
- Reaper: one per app instance, every **30 s** (same as the lease), moves `running` jobs with an expired lease to `queued`, or to `dead` if out of attempts. Worst-case recovery after a crash is about lease + reaper interval = 60 s.
- **Several reapers are safe** because each requeue is one `UPDATE … WHERE status = 'running' AND lease_expires_at < now()`. If two reapers hit the same row, the second waits for the first's row lock, then Postgres checks the `WHERE` again against the new row. The row is now `queued`, so 0 rows change.
- If a heartbeat arrives after the reaper requeued the job, its token check fails. That is how the worker learns it lost the job.
- **If heartbeats fail, the worker keeps trying and its handler keeps running** (decided 2026-12-23, JQ-40). If the lease expires meanwhile, another worker runs the same job at the same time. Fencing drops the first worker's result, and `SideEffects.once` keeps its writes to our database from happening twice.
  - The first design cancelled the handler at a local deadline, last renewal + 25 s. It was never built and is dropped: a handler can ignore the interrupt, so it would shorten the overlap but not rule it out. The cost is wasted work, and external calls rely on idempotency keys.
- **A database reply that takes over 20 s is given up on** (`jobqueue.db.reply-timeout-seconds`). Without that, a silent network cut leaves threads waiting for good: [failure-modes.md](failure-modes.md).

## 6. Fencing

- Each claim writes a new random **UUID** to `claim_token`.
- Every write from a worker (heartbeat, complete, fail) is one statement that checks the token:
  `UPDATE jobs SET … WHERE id = ? AND claim_token = ? AND status = 'running'`.
  If 0 rows changed, the worker has lost the job. It gets a conflict and the row is left unchanged.
- The check and the write are one statement; reading first and writing second would race.
- **When a worker's fenced write changes 0 rows,** it drops the work: no retry, and no exception into the poll loop. It writes a **WARN** log line with the job id, its own `claim_token` and how long the handler ran, and increments the counter `jobqueue_fenced_total`. Each increment means the job was taken away while its handler ran, so it may have run more than once. A rising count says the lease is too short or handlers are stalling.
- The five fenced writes are heartbeat, complete, fail, dead-letter and release (shutdown). The reaper and replay take no token: they don't act for a claim, and their own `WHERE` (`running` with an expired lease; `dead`) is their guard.
- `id` stays in the `WHERE` next to the token because it is the primary key (one index lookup); `claim_token` has no index. `status = 'running'` stays because the token remains on a finished row: without it, a late `fail()` from the same worker could requeue a completed job.
- **A lease that expired but was not reaped yet is still honoured** (decided 2026-12-20): the token proves ownership, the lease only decides when the reaper may take the job away. No one else can hold the job until the reaper moves it, and that changes the token. Rejecting it would throw away finished work and cause a needless second run.
- A heartbeat that returns false (job reaped or claimed by someone else) stops the heartbeat; the handler keeps running and its final write is fenced. Duplicate side effects are left to handler idempotency (JQ-23).
- Fencing protects the jobs row only, not external side effects (see section 1). [break-it-fencing.md](break-it-fencing.md) shows it: with the token check removed, the fencing tests fail but the chaos test still passes, because `SideEffects.once` guards the effect.

## 7. Retries

- **3 retries** after the first attempt, so `max_attempts = 4` (attempts are counted on claim).
- `delay = min(60 s, 5 s × 2^(attempts − 1))`, then **equal jitter**: `delay/2 + random(0, delay/2)`.
  With the defaults the retries wait 5 s, 10 s, 20 s before jitter (2.5–5 s, 5–10 s, 10–20 s after). The 60 s cap only matters if `max_attempts` is raised.
- **Non-retryable:** the handler throws `NonRetryableJobException` for a permanent error (a payload it can never process, a functional error). The job goes straight to `dead`.
- A crash (OOM, `kill -9`) is not an exception the worker can catch. It shows up as a lease expiry, counts as an attempt, and so reaches `dead` only after all attempts are used.

## 8. Idempotent enqueue

- Unique key: **`(type, idempotency_key)`** (option c).
- Store a hash of the canonical payload (option b). Same key and same hash returns the existing job. Same key and a different hash returns **409 Conflict**.
- Concurrent duplicates are settled by the unique index (`INSERT … ON CONFLICT DO NOTHING`, then read the existing row), never by an application-side check.
- A key lasts as long as its job row. Once cleanup deletes the row, the same key creates a new job.

## 9. Payload

- Stored as `jsonb`, max **2 MB**, rejected at the API above that.
- Large files are stored externally and the job carries a reference.

## 10. Cleanup

- `completed` jobs kept **1 day**, `dead` jobs kept **7 days** (for replay), then deleted.
- Each app instance runs it at startup and then **hourly** (`jobqueue.cleanup.*`), deleting in batches of 1,000, each its own short transaction, until nothing old is left. Reasons in [D-012](decisions.md).
- **Several instances are safe:** each batch locks its rows with `SKIP LOCKED`, so they delete different ones. A dead job that is being replayed at that moment is skipped too.
- Dead jobs are aged by `updated_at`: only replay changes a dead job, and it makes it `queued`.
- Deleting a job also deletes its `job_side_effects` markers (cascade).
- **Enqueue can meet a deletion:** it finds the key taken, then the row is gone when it reads it. It then enqueues again, since the key is free.
- The reaper, the metrics refresh and cleanup each have their own scheduler thread. Spring's default is one thread for all, so a long cleanup would have held up the reaper.
- Because a key lasts as long as its row, the idempotency window is **1 day after completion**. A client that retries an enqueue later than that creates a new job.

## 11. Workers and connections

- Defaults: **50 workers** per app instance, **each claims 1 job** at a time, pool of **10 connections**.
- One job per worker keeps heartbeats simple: no claimed job ever sits waiting with its lease running out.
- The pool does not cap concurrency. With short transactions a connection is borrowed only for a few milliseconds per claim, heartbeat or complete, so **the worker count** sets how many jobs run at once.
- Heartbeat load: 50 workers every 5 s = 10 updates/s per instance. Risk: if the pool is exhausted, a heartbeat waits for a connection while its lease runs out. Mitigation if needed: one batched heartbeat per instance, `UPDATE … WHERE claim_token = ANY(?)`.

## 12. Schema (to be built in JQ-06)

Derived from the decisions above. Review every column.

| Column | Type | Why |
|---|---|---|
| id | uuid PK | job id returned by the API |
| type | text | handler registry key; part of the idempotency key |
| payload | jsonb | ≤ 2 MB |
| payload_hash | text | detects same key with a different payload |
| idempotency_key | text | unique with `type` |
| status | text, check in (queued, running, completed, dead) | lifecycle |
| run_at | timestamptz | claim order and retry backoff |
| attempts | int | incremented on claim |
| max_attempts | int, default 4 | 1 attempt + 3 retries |
| last_error | text | kept on retry and dead |
| claim_token | uuid | fencing |
| locked_by | text | which worker holds it |
| lease_expires_at | timestamptz | reaper input |
| created_at, updated_at, completed_at | timestamptz | cleanup and metrics |

Indexes:
- unique `(type, idempotency_key)`
- partial `(run_at) WHERE status = 'queued'` for the claim
- partial `(lease_expires_at) WHERE status = 'running'` for the reaper
- partial `(completed_at) WHERE status = 'completed'` for cleanup

## 13. Out of scope for v1

Ordering guarantees, exactly-once, multi-database sharding, job dependencies or workflows, a UI.

## 14. Skeptic review (2026-12-15)

Questions raised against this draft. Each needs a written answer or a change above.

1. **Transactional enqueue is the main reason for Postgres, but the API is `POST /jobs`.** An HTTP call cannot join the caller's database transaction. Do we also offer a Java `enqueue(tx, job)` for services that share the database, or do we drop that reason?
   **Answer:** add the library method, with a demo and a rollback test (section 2).
2. **Replay from `dead`.** Does replay reset `attempts` to 0? If not, the replayed job goes back to `dead` on its first failure.
   **Answer:** yes, replay resets `attempts` to 0 (section 3).
3. **Graceful shutdown.** Attempts are counted on claim, so a job released on shutdown has used an attempt it never really had. Does release decrement `attempts`, or is that accepted?
   **Answer:** accepted (section 3).
4. **Idle polling.** With 50 workers per instance and an empty queue, how often does each worker poll? A tight loop is 50 queries per interval for nothing. Fixed interval, backoff when empty, or `LISTEN/NOTIFY`?
   **Answer:** `LISTEN/NOTIFY`, one listener per instance, 5 s fallback poll (section 4).
5. **Stale worker response.** A fenced write that changes 0 rows: what does the worker do and log? Over HTTP it is a 409; inside the worker it is just a failed update.
   **Answer:** drop the work, WARN log with job id, token and run length, increment `jobqueue_fenced_total` (section 6).
6. **Deadline margin.** The worker gives up at last renewal + 25 s. Is one heartbeat interval enough margin, given that a slow database round-trip also eats into it?
   **Answer (superseded 2026-12-23: there is no deadline, section 5):** keep 5 s. A handler that takes longer to stop overlaps with the next worker and runs twice. That is accepted: fencing blocks its database write and handler idempotency blocks a second side effect.
