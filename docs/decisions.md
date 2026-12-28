# Decision log

One entry per significant choice. Details live in [design.md](design.md); this log records **why**, what it costs, and when to reconsider. Superseded entries stay, marked `Superseded by D-xxx`.

---

## D-001: PostgreSQL as the queue, not Kafka or SQS
Date: 2026-12-16
Status: Accepted

**Context:** Jobs must survive crashes and be delivered at least once. Some jobs are caused by business writes (an order triggers an email), and the job must not exist without the write, or the write without the job.

**Decision:** Store jobs in a Postgres table. Workers claim with `FOR UPDATE SKIP LOCKED`. Services on the same database enqueue with a library method that joins their own transaction (transactional outbox). Other callers use `POST /jobs`.

**Alternatives considered:**
- **Kafka:** no transactional enqueue with our database writes, so we would need an outbox plus a relay anyway. Per-job retry, delay and dead-lettering must be built on top of a log. Its strengths (replay, fan-out, ordered partitions) are not requirements here.
- **SQS:** managed and simple, but it cannot join a Postgres transaction either, and it adds a second system to run and test locally.
- **Redis:** fast, but durability depends on persistence settings, and it still cannot share a transaction with the business data.

**Trade-off:** Throughput is bounded by one Postgres primary, and every job is several row writes (insert, claim, heartbeats, complete), so dead tuples and vacuum become the limit at high volume. Library callers are coupled to our schema.

**Revisit when:** the sustained rate reaches half the claim ceiling measured on the real server, or we need replay of history, fan-out to many consumers, or ordered streams. On the test laptop one instance peaked at about 6,200 claims/s and 13,400 enqueues/s ([results](results.md)), so half is about 3,000 jobs/s. The other half is headroom for spikes and for draining a backlog, and it leaves time to migrate before anything breaks.

---

## D-002: Short claim transaction; handler runs outside any transaction
Date: 2026-12-16
Status: Accepted

**Context:** A worker must hold a job exclusively while its handler runs, which can take seconds or minutes.

**Decision:** Claim in a short transaction (lock with `SKIP LOCKED`, set `running`, lease, token, `attempts + 1`, commit). Run the handler with no transaction open. Finish with a fenced `UPDATE`.

**Alternatives considered:**
- **Hold the row lock (and transaction) for the whole handler.** Rejected:
  - each running job pins a pool connection, so the pool size caps concurrency;
  - long transactions hold back VACUUM and bloat the table;
  - the `running` status is uncommitted, so the status API and metrics cannot see it;
  - a handler doing network calls inside a database transaction is a known source of lock pile-ups.

**Trade-off:** Losing the lock no longer happens by itself when a worker dies, so we must build leases, heartbeats, a reaper and fencing (D-003, D-005). More moving parts, more to test.

**Revisit when:** Not expected to change. It is the basis of D-003 and D-005.

---

## D-003: 30 s lease, 5 s heartbeat, reaper every 30 s
Date: 2026-12-16
Status: Accepted

**Context:** With D-002, a crashed worker's job stays `running` until something notices. The lease length trades recovery speed against false expiries.

**Decision:** Lease 30 s (configurable), renewed by a heartbeat from the worker every 5 s. A reaper in each app instance runs every 30 s and requeues expired jobs (or moves them to `dead` if out of attempts). A worker that cannot renew keeps running its handler; fencing drops its result if the job was taken over (2026-12-23: this replaces a planned local deadline, see design.md section 5).

**Alternatives considered:**
- **Longer lease (e.g. 120 s, the first draft):** tolerates long pauses, but a crashed job waits minutes before anyone retries it.
- **Shorter lease (e.g. 10 s):** faster recovery, but with a 5 s heartbeat only one missed renewal is tolerated, so a GC pause or slow query causes a false expiry and a duplicate run.
- **Reaper every 2 min (the first draft):** made the 30 s lease pointless, since worst-case recovery is lease + reaper interval ≈ 2.5 min.
- **Claim query picks up expired leases itself (no reaper):** fewer parts, but a more complex claim query, and the `running → dead` move for exhausted jobs still needs a home.

**Trade-off:** Worst-case recovery after a crash is about 60 s (lease + reaper interval). Any pause longer than 30 s expires a live worker's lease and the job runs twice. At-least-once allows this, and fencing plus idempotent handlers contain it. Heartbeats cost 10 updates/s per instance at 50 workers.

**Revisit when:** `jobqueue_fenced_total` rises (lease too short for real pauses), or recovery time after crashes in the chaos tests (JQ-32) is too slow for users.

---

## D-004: Exponential backoff, 5 s base, ×2, 60 s cap, equal jitter, 3 retries
Date: 2026-12-16
Status: Accepted

**Context:** A failed job should be retried, but immediate retries hammer a dependency that is already failing, and many jobs failing together retry together.

**Decision:** `delay = min(60 s, 5 s × 2^(attempts − 1))`, then equal jitter: `delay/2 + random(0, delay/2)`. 3 retries after the first attempt (`max_attempts = 4`), then `dead`. The handler throws `NonRetryableJobException` for errors that can never succeed, which go straight to `dead`. The retry is stored as `run_at` in the future, so no worker sleeps on it.

**Alternatives considered:**
- **Fixed delay:** simple, but keeps the same pressure on a dependency that needs time to recover.
- **No jitter:** jobs that failed together (a shared outage) retry at the same instant and cause the next spike.
- **Full jitter (`random(0, delay)`):** spreads load best, but can retry almost immediately. Equal jitter keeps at least half the delay.
- **Multiplier ×3 or more:** reaches long waits in fewer steps. With only 3 retries, ×2 already spans 5 s to 20 s.

**Trade-off:** With the defaults a job reaches `dead` after about 17.5–35 s of waiting (plus run time), so an outage longer than that sends jobs to `dead`, and an operator must replay them. The 60 s cap never applies unless `max_attempts` is raised.

**Revisit when:** dead-letter count spikes during short dependency outages (raise attempts, and the cap starts to matter), or a job type needs its own policy.

---

## D-005: Fencing with a random UUID claim token
Date: 2026-12-16
Status: Accepted

**Context:** With leases (D-003), a stalled worker A can lose its job to worker B, then wake up and try to complete or fail it. Checking `status = 'running'` is not enough, because B also made it `running`.

**Decision:** Every claim writes a new random UUID to `claim_token`. Every worker write (heartbeat, complete, fail, release) is one statement: `UPDATE … WHERE id = ? AND claim_token = ? AND status = 'running'`. If 0 rows change, the worker drops the work, logs a WARN with job id, token and run length, and increments `jobqueue_fenced_total`.

**Alternatives considered:**
- **Monotonic counter (e.g. reuse `attempts`):** also allows "is this claim older?" comparisons and saves a column. Rejected because we only ever need "is this still my claim?", which equality answers, and a UUID cannot collide with a value a bug or a replay reset (replay sets `attempts` to 0) might reproduce.
- **Read the row, then write:** races. Another worker can claim between the read and the write.
- **No fencing, rely on idempotent handlers only:** the stale worker would overwrite the jobs row (e.g. mark `completed` while B is still running, or reset `run_at`).

**Trade-off:** Fencing protects the jobs row only. A's external side effects (a charge, an email) may already have happened, so handlers must still be idempotent. One extra uuid column and one more condition on every write.

**Revisit when:** we need to order claims (e.g. to tell which of two writers is newer for external systems). Then a monotonic token becomes necessary.

---

## D-006: Wake workers with `NOTIFY` after commit, at most every 10 ms, plus a 5 s poll
Date: 2026-12-19, changed 2026-12-22
Status: Accepted

**Context:** Idle workers should start a new job quickly without querying an empty table in a tight loop.

**Decision:** After an enqueue commits, the instance sends `NOTIFY jobs`, at most once per 10 ms however many jobs arrived. One listener connection per instance, outside the pool, wakes idle workers. Every idle worker also polls every 5 s. The notification only says "look now"; workers still claim with `SKIP LOCKED`.

**Alternatives considered:**
- **Polling only:** simplest, but a short interval costs constant queries (50 workers per instance) and a long one delays every job.
- **`NOTIFY` only:** notifications are lost while the listener is disconnected, and nothing fires when a scheduled job or a retry becomes due.
- **`NOTIFY` inside the enqueue transaction (the first version):** no gap between commit and wake-up, but Postgres lets only one transaction that sent a `NOTIFY` commit at a time. That capped enqueue at about 6,000 jobs/s; moving it out raised the peak to about 13,400.

**Trade-off:** An idle worker can wake up to 10 ms later. If the notification is lost, or the app dies between the commit and the `NOTIFY`, the job waits for a poll, up to 5 s. The same goes for a retry that becomes due. Each instance holds one extra connection.

**Revisit when:** scheduled jobs or retries must start less than 5 s late, or Postgres sits behind a transaction-mode connection pooler, which does not support `LISTEN`.

---

## D-007: Idempotent enqueue: unique `(type, key)`, and 409 if the payload differs
Date: 2026-12-16
Status: Accepted

**Context:** A client that loses the reply to `POST /jobs` cannot tell whether the job was stored, so it must be able to send the request again safely.

**Decision:** The client may send an idempotency key. A unique index on `(type, idempotency_key)` and `INSERT … ON CONFLICT DO NOTHING` make a repeat return the existing job. We also store a hash of the payload: the same key with a different payload gets a 409.

**Alternatives considered:**
- **Look for the key, then insert:** races. Two requests can both find nothing and both insert.
- **Key unique across all job types:** two unrelated job types using the same order id as their key would collide.
- **Return the existing job even if the payload differs:** hides a client bug. The caller believes its new payload was accepted when it was dropped.

**Trade-off:** One more unique index to maintain on every insert, and a hash per enqueue. Without a key there is no protection. A key lasts only as long as its job row (D-012).

**Revisit when:** clients need a key to outlive its job row. Then keys need their own table.

---

## D-008: At-least-once delivery, with `SideEffects.once` for effects in our database
Date: 2026-12-20
Status: Accepted

**Context:** A worker that goes quiet cannot be told apart from one that died, so a job may run twice (D-003). Fencing (D-005) protects the job's row, not what the handler did.

**Decision:** Promise at-least-once and require idempotent handlers. `SideEffects.once(jobId, name, effect)` inserts a marker row and runs the effect in one transaction, so a second run skips it. For external calls, the handler passes a key built from the job id to the provider.

**Alternatives considered:**
- **Promise exactly-once:** not possible for external effects. The worker can die after the email is sent and before that is recorded.
- **At-most-once (never rerun):** no duplicates, but a crash loses the job.
- **Check for the effect, then do it:** races. Two runs can both check, both find nothing and both act.

**Trade-off:** Handler authors must use the helper or a provider key; nothing forces them to. The effect holds a transaction and a pool connection while it runs, so it must be a short database write and not a network call, for the reasons in D-002. Every effect adds a marker row.

**Revisit when:** many handlers call external systems that accept no idempotency key.

---

## D-009: Priorities in two tiers, with a 5 min wait limit
Date: 2026-12-20
Status: Accepted

**Context:** Urgent jobs should go first, but a steady stream of them must not block old low-priority jobs forever.

**Decision:** A claim first takes jobs that have been due for more than 5 min, oldest first. It fills the rest of the batch by `priority DESC, run_at`. Each tier has its own partial index.

**Alternatives considered:**
- **Strict priority:** one simple `ORDER BY`, but low-priority jobs can starve.
- **A score that rises with age:** smoother, but it depends on the current time, so no index can serve it and every claim would sort all due jobs.
- **Reserve a share of claims for each tier:** high priority keeps moving under overload, but old jobs lose their wait limit and the claim gets more complex.

**Trade-off:** Priority helps with short spikes, not sustained overload. Once the queue is more than 5 min behind, the overdue jobs go first and **urgent jobs wait behind them**. That is accepted: such a queue needs more workers, and the oldest-job alert (over 2 min for 1 min) fires before the limit is reached. The second index adds work to every write that changes it.

**Revisit when:** urgent jobs must keep moving during a long backlog. Then reserve them a share of the claims, or give them their own workers.

---

## D-010: 50 workers per instance on a pool of 10 connections
Date: 2026-12-16, confirmed by measurement 2026-12-23
Status: Accepted

**Context:** The handler runs outside any transaction (D-002), so a worker needs a connection only briefly, to claim, renew and finish.

**Decision:** 50 workers per instance, one job each, sharing 10 connections. The worker count sets how many jobs run at once; the pool limits the load on Postgres.

**Alternatives considered:**
- **10 workers, where the claim benchmark levels off:** those jobs do no work. Real handlers mostly wait on I/O: with 100 ms jobs, 10 workers can do at most 100 jobs/s per instance and 50 can do 500.
- **50 connections:** no waiting for the pool, but every instance then takes 50 Postgres connections, and more active connections than CPU cores need not add throughput. Not measured.
- **Claim a batch per worker:** fewer claim queries, but claimed jobs would sit waiting while their leases run down.

**Trade-off:** For very short jobs the extra workers only queue for connections: claim p99 grew from 2.3 ms at 10 workers to 21.6 ms at 50, with no gain in throughput. Heartbeats share the pool, so a full pool can delay a renewal.

**Revisit when:** jobs are mostly shorter than a few milliseconds (use fewer workers), handlers are CPU-bound (match the cores), or heartbeats wait for connections.

---

## D-011: Give up on a database reply after 20 s; let a cut-off handler finish
Date: 2026-12-23
Status: Accepted

**Context:** When the network goes silent (no reset, no error), a thread waiting for a reply waits forever. In a manual test, an instance stayed up but completed no jobs after the network came back ([failure-modes](failure-modes.md)).

**Decision:** Set a 20 s socket timeout on every database connection, below the 30 s lease. The listener also checks its connection whenever it has heard nothing for 5 s. A worker that cannot renew its lease does not stop its handler; fencing drops the late result.

**Alternatives considered:**
- **TCP keepalive:** catches dead connections without limiting slow queries, but Linux waits 2 hours by default before the first probe, and changing that means tuning every host.
- **Stop the handler at last renewal + 25 s (the first design):** a handler can ignore the interrupt, so this shortens the overlap but cannot rule it out. Fencing and idempotency are needed anyway.

**Trade-off:** Any statement over 20 s is cut off, including a slow Flyway migration. A cut-off worker wastes work, and its job can run in two places at once.

**Revisit when:** a migration needs more than 20 s (raise the limit for that deploy), or `jobqueue_fenced_total` shows that overlapping runs are common.

---

## D-012: Delete completed jobs after 1 day and dead jobs after 7
Date: 2026-12-16, built 2026-12-28 (JQ-46)
Status: Accepted

**Context:** Every job leaves a row behind. At millions of jobs a day the table, its indexes and the vacuum work keep growing.

**Decision:** An hourly job deletes `completed` jobs after 1 day and `dead` jobs after 7, in small batches. Dead jobs stay longer so that someone has time to look into them and replay them.

**Alternatives considered:**
- **Keep everything:** full history and keys that never expire, but the table grows without limit.
- **Delete a job when it completes:** smallest table, but the status API could not report success, and a repeated idempotency key would create a second job.
- **Partition by day and drop old partitions:** much cheaper than deleting rows, but a unique index must include the partition key, so `(type, idempotency_key)` could no longer be unique across the whole table.

**Trade-off:** A client that repeats an enqueue more than 1 day after the job completed creates a new job. Dead jobs not replayed within 7 days are gone. `GET /jobs/{id}` returns 404 once a job is deleted. Finding old completed jobs needs one more index, which every completion has to update.

**Revisit when:** the hourly deletes cannot keep up or vacuum falls behind. Then partition, and move idempotency keys to their own table.
