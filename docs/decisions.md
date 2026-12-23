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

**Revisit when:** JQ-36 / JQ-37 show the needed rate is near the measured ceiling, or we need replay of history, fan-out to many consumers, or ordered streams.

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
