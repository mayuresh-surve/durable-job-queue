package com.jobqueue;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.ResponseStatus;
import tools.jackson.databind.JsonNode;

/**
 * The queue's Java API. Services that share this database call {@link #enqueue} directly:
 * it joins the caller's open transaction, so the job commits or rolls back together with
 * the caller's own writes (design.md §2, transactional outbox). POST /jobs calls it too.
 */
@Service
public class JobQueue {

    static final int MAX_PAYLOAD_BYTES = 2 * 1024 * 1024; // design.md §9
    static final int MAX_ERROR_CHARS = 2000; // keeps a huge exception message out of the row
    static final String NOTIFY_CHANNEL = "jobs";

    // jsonb sorts keys and drops whitespace, so its text form is a canonical payload: {"a":1,"b":2} and {"b":2,"a":1} hash the same.
    private static final String PAYLOAD_HASH = "encode(sha256(CAST(:payload AS jsonb)::text::bytea), 'hex')";

    public record Enqueued(UUID id, String status, boolean created) {
    }

    /** What a client may see about a job. The payload is left out: it can be up to 2 MB. */
    public record JobStatus(UUID id, String type, String status, int priority, int attempts, int maxAttempts, String lastError,
                            OffsetDateTime runAt, OffsetDateTime createdAt, OffsetDateTime updatedAt) {
    }

    private static final String STATUS_COLUMNS = "id, type, status, priority, attempts, max_attempts, last_error, run_at, created_at, updated_at";

    public Optional<JobStatus> find(UUID id) {
        return jdbc.sql("SELECT " + STATUS_COLUMNS + " FROM jobs WHERE id = :id")
                .param("id", id)
                .query(JobStatus.class)
                .optional();
    }

    /** Dead jobs, most recently failed first. */
    // shortcut: first page only (newest `limit`); add keyset paging on (updated_at, id) if the dead list grows large
    public List<JobStatus> listDead(int limit) {
        return jdbc.sql("SELECT " + STATUS_COLUMNS + " FROM jobs WHERE status = 'dead' ORDER BY updated_at DESC, id LIMIT :limit")
                .param("limit", limit)
                .query(JobStatus.class)
                .list();
    }

    /**
     * dead → queued, with attempts reset to 0 so it gets its full max_attempts again (design.md §3), due now.
     * last_error is kept until the next failure overwrites it, so you can still see why it died.
     * Empty if the job is not dead (or does not exist); nothing is changed then.
     */
    @Transactional
    public Optional<JobStatus> replay(UUID id) {
        Optional<JobStatus> replayed = jdbc.sql("""
                        UPDATE jobs SET status = 'queued', attempts = 0, run_at = now(), updated_at = now()
                        WHERE id = :id AND status = 'dead'
                        RETURNING\s""" + STATUS_COLUMNS) // \s: a text block drops a plain trailing space
                .param("id", id)
                .query(JobStatus.class)
                .optional();
        if (replayed.isPresent()) {
            notifier.jobsAdded(); // after commit, like enqueue
        }
        return replayed;
    }

    /** A job a worker now holds. claimToken fences every later write about it (design.md §6). */
    /** waitedSeconds: from when the job became due (run_at) to this claim, both on the database clock. */
    public record ClaimedJob(UUID id, String type, String payload, UUID claimToken, int attempts, int maxAttempts,
                             OffsetDateTime leaseExpiresAt, double waitedSeconds) {
    }

    private final JdbcClient jdbc;
    private final Backoff backoff;
    private final Duration lease;
    private final Duration maxWait; // a job due longer than this is claimed before fresher, higher-priority work
    private final JobNotifier notifier;

    JobQueue(JdbcClient jdbc, Backoff backoff, JobNotifier notifier, @Value("${jobqueue.lease}") Duration lease,
             @Value("${jobqueue.priority.max-wait}") Duration maxWait) {
        this.jdbc = jdbc;
        this.notifier = notifier;
        this.backoff = backoff;
        this.lease = lease;
        this.maxWait = maxWait;
    }

    /**
     * Claims up to {@code batchSize} due jobs for {@code workerId} in one short transaction (design.md §4).
     * Concurrent callers never receive the same job: each row is locked by exactly one of them.
     *
     * <p>Order (JQ-25): higher priority first, but a job that has been due longer than {@code jobqueue.priority.max-wait}
     * is "starved" and goes ahead of every fresher job, oldest first. So no job waits much past max-wait however
     * much higher-priority work keeps arriving. Two tiers, each served by its own partial index, instead of one
     * ORDER BY over a computed score, which would sort every due row on every claim.
     *
     * <pre>
     * WITH starved AS (                        -- tier 1: due for longer than max-wait, oldest first (jobs_claim_idx)
     *   SELECT id FROM jobs WHERE status = 'queued' AND run_at &lt;= now() - max_wait
     *   ORDER BY run_at LIMIT :batch FOR UPDATE SKIP LOCKED
     * ), by_priority AS (                      -- tier 2: the rest of the batch, by priority (jobs_claim_priority_idx)
     *   SELECT id FROM jobs WHERE status = 'queued' AND run_at &lt;= now()
     *     AND id NOT IN (SELECT id FROM starved) -- SKIP LOCKED does not skip rows this transaction just locked
     *   ORDER BY priority DESC, run_at LIMIT :batch - (SELECT count(*) FROM starved) FOR UPDATE SKIP LOCKED
     * )
     * UPDATE jobs ... WHERE id = ANY(ARRAY(starved UNION ALL by_priority))   -- running, new token per row, lease, attempts + 1
     * </pre>
     *
     * <p>ANY(ARRAY(...)), not a join: the planner cannot evaluate tier 2's LIMIT, guesses 10% of the queue, and would
     * join that many ids to jobs with a full table scan. For an array it assumes few ids and uses the primary key.
     *
     * A CTE that takes locks runs exactly once, so each LIMIT holds. FOR UPDATE makes the claim correct;
     * SKIP LOCKED makes concurrent claimers take different rows instead of queuing behind one another.
     */
    @Transactional
    public List<ClaimedJob> claim(String workerId, int batchSize) {
        return jdbc.sql("""
                        WITH starved AS (
                            SELECT id FROM jobs
                            WHERE status = 'queued' AND run_at <= now() - :maxWaitMillis * interval '1 millisecond'
                            ORDER BY run_at
                            LIMIT :batch
                            FOR UPDATE SKIP LOCKED
                        ), by_priority AS (
                            SELECT id FROM jobs
                            WHERE status = 'queued' AND run_at <= now() AND id NOT IN (SELECT id FROM starved)
                            ORDER BY priority DESC, run_at
                            LIMIT :batch - (SELECT count(*) FROM starved)
                            FOR UPDATE SKIP LOCKED
                        ), next AS (
                            SELECT id FROM starved UNION ALL SELECT id FROM by_priority
                        )
                        UPDATE jobs j SET
                            status = 'running',
                            claim_token = gen_random_uuid(),
                            locked_by = :worker,
                            lease_expires_at = now() + :leaseMillis * interval '1 millisecond',
                            attempts = j.attempts + 1,
                            updated_at = now()
                        WHERE j.id = ANY(ARRAY(SELECT id FROM next))
                        RETURNING j.id, j.type, j.payload::text AS payload, j.claim_token, j.attempts, j.max_attempts,
                                  j.lease_expires_at, extract(epoch FROM now() - j.run_at) AS waited_seconds""")
                .param("batch", batchSize)
                .param("worker", workerId)
                .param("leaseMillis", lease.toMillis())
                .param("maxWaitMillis", maxWait.toMillis())
                .query(ClaimedJob.class)
                .list();
    }

    /** Enqueues a job that is due now, at normal priority. See {@link #enqueue(String, JsonNode, String, OffsetDateTime, int)}. */
    public Enqueued enqueue(String type, JsonNode payload, String idempotencyKey) {
        return enqueue(type, payload, idempotencyKey, null, 0);
    }

    /**
     * Enqueues a job. With an idempotency key (design.md §8), a repeat of the same type, key and
     * payload returns the existing job instead of a new one; the same key with a different
     * payload throws {@link IdempotencyKeyConflictException}.
     *
     * @param runAt when the job becomes claimable (a scheduled job); null or a past time means now.
     *              The claim skips it until then (WHERE run_at &lt;= now()). A past time is clamped to now: the claim
     *              orders by run_at, so an old timestamp would otherwise jump the queue. (greatest() ignores a null.)
     * @param priority higher is claimed first; 0 is normal, negative is background work (see {@link #claim})
     */
    @Transactional
    public Enqueued enqueue(String type, JsonNode payload, String idempotencyKey, OffsetDateTime runAt, int priority) {
        String json = payload.toString();
        // shortcut: checked after the body is parsed, so a huge request still costs memory; add a body-size limit at the proxy or servlet filter before production
        if (json.getBytes(UTF_8).length > MAX_PAYLOAD_BYTES) {
            throw new PayloadTooLargeException();
        }

        // The unique index settles races: of two concurrent inserts with one key, the second waits for the first, then does nothing.
        var inserted = jdbc.sql("""
                        INSERT INTO jobs (type, payload, idempotency_key, payload_hash, run_at, priority)
                        VALUES (:type, CAST(:payload AS jsonb), :key, %s, greatest(CAST(:runAt AS timestamptz), now()), :priority)
                        ON CONFLICT (type, idempotency_key) DO NOTHING
                        RETURNING id""".formatted(PAYLOAD_HASH))
                .param("type", type).param("payload", json).param("key", idempotencyKey).param("runAt", runAt).param("priority", priority)
                .query(UUID.class).optional();
        if (inserted.isPresent()) {
            // Doorbell for idle workers (design.md §4), rung after this transaction commits, so no worker wakes
            // for a job it cannot see yet and a rolled-back enqueue rings nothing. Not a NOTIFY in this transaction: see JobNotifier.
            notifier.jobsAdded();
            return new Enqueued(inserted.get(), "queued", true);
        }

        // A separate statement gets a fresh snapshot (READ COMMITTED), so it sees the row the winning insert committed.
        // shortcut: under REPEATABLE READ or SERIALIZABLE a caller's snapshot may predate that row and this finds nothing; fine while callers use the default isolation
        record Existing(UUID id, String status, boolean samePayload) {
        }
        Existing existing = jdbc.sql("""
                        SELECT id, status, payload_hash = %s AS same_payload
                        FROM jobs WHERE type = :type AND idempotency_key = :key""".formatted(PAYLOAD_HASH))
                .param("type", type).param("payload", json).param("key", idempotencyKey)
                .query(Existing.class).optional().orElse(null);
        if (existing == null) { // cleanup deleted it between the two statements, so the key is free again
            return enqueue(type, payload, idempotencyKey, runAt, priority);
        }
        if (!existing.samePayload()) {
            throw new IdempotencyKeyConflictException();
        }
        return new Enqueued(existing.id(), existing.status(), false);
    }

    /**
     * Requeues every running job whose lease has expired: its worker crashed or stopped heartbeating (design.md §5).
     * A job out of attempts goes to dead instead; the expired lease already counted as an attempt at claim time.
     * Safe to run from several instances at once: if two reapers hit one row, the second waits for the first's
     * row lock, then Postgres re-checks the WHERE against the updated row, which is no longer running, so it skips it.
     * Returns how many jobs it moved.
     */
    /** A job the reaper took back: its status is now queued, or dead if it had no attempts left. */
    public record Reaped(UUID id, String type, int attempts, String status) {
    }

    public List<Reaped> reapExpired() {
        List<Reaped> moved = jdbc.sql("""
                        UPDATE jobs SET
                            status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
                            last_error = 'lease expired: ' || coalesce(locked_by, 'unknown worker') || ' stopped renewing it',
                            run_at = now(),
                            updated_at = now()
                        WHERE status = 'running' AND lease_expires_at < now()
                        RETURNING id, type, attempts, status""")
                .query(Reaped.class)
                .list();
        if (!moved.isEmpty()) {
            notifier.jobsAdded(); // wake idle workers for the requeued jobs
        }
        return moved;
    }

    /** Deletes up to {@code limit} jobs that completed longer than {@code age} ago, oldest first. Returns how many. */
    public int deleteCompleted(Duration age, int limit) {
        return deleteFinished("completed", "completed_at", age, limit);
    }

    /** Deletes up to {@code limit} jobs that went dead longer than {@code age} ago, oldest first. Returns how many. */
    public int deleteDead(Duration age, int limit) {
        return deleteFinished("dead", "updated_at", age, limit); // nothing updates a dead job except replay, which makes it queued
    }

    // SKIP LOCKED: several instances clean different rows, and a dead job being replayed right now is left alone.
    // The status is literal, not a parameter, so the planner can use the partial index. Markers in job_side_effects cascade.
    private int deleteFinished(String status, String finishedAt, Duration age, int limit) {
        return jdbc.sql("""
                        DELETE FROM jobs WHERE id = ANY(ARRAY(
                            SELECT id FROM jobs
                            WHERE status = '%1$s' AND %2$s < now() - :ageMillis * interval '1 millisecond'
                            ORDER BY %2$s
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED))""".formatted(status, finishedAt))
                .param("ageMillis", age.toMillis())
                .param("limit", limit)
                .update();
    }

    // Fencing (design.md §6): the five worker writes below each match id (primary key: one index lookup)
    // + this claim's token + status = 'running', in one statement. False means this worker no longer owns the job:
    // it was reaped, someone else claimed it, or it already finished (the token stays on a finished row, hence the
    // status check). A lease that expired but was not reaped yet is still honoured: the token proves ownership,
    // the lease only decides when the reaper may take the job away.

    /** Pushes a running job's lease to now + lease (design.md §5). False if this claim no longer owns the job. */
    public boolean heartbeat(UUID jobId, UUID claimToken) {
        return jdbc.sql("""
                        UPDATE jobs SET lease_expires_at = now() + :leaseMillis * interval '1 millisecond', updated_at = now()
                        WHERE id = :id AND claim_token = :token AND status = 'running'""")
                .param("id", jobId)
                .param("token", claimToken)
                .param("leaseMillis", lease.toMillis())
                .update() == 1;
    }

    /**
     * running → queued, due now, for a job this instance gives back on shutdown (design.md §3). The attempt stays
     * counted (accepted in design.md §14: shutdowns are rare). False if this claim no longer owns the job.
     */
    public boolean release(UUID jobId, UUID claimToken) {
        boolean released = jdbc.sql("""
                        UPDATE jobs SET status = 'queued', run_at = now(), updated_at = now()
                        WHERE id = :id AND claim_token = :token AND status = 'running'""")
                .param("id", jobId)
                .param("token", claimToken)
                .update() == 1;
        if (released) {
            notifier.jobsAdded(); // another instance can take it at once
        }
        return released;
    }

    /** running → completed. False if this claim no longer owns the job; nothing is changed then. */
    public boolean complete(UUID jobId, UUID claimToken) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'completed', completed_at = now(), updated_at = now()
                        WHERE id = :id AND claim_token = :token AND status = 'running'""")
                .param("id", jobId)
                .param("token", claimToken)
                .update() == 1;
    }

    /**
     * A failed attempt, keeping the error in last_error. With attempts left: running → queued, with run_at pushed out
     * by {@link Backoff} so the claim skips the job until then. Out of attempts (attempts >= max_attempts): running → dead.
     * {@code attempts} is the claimed job's count (already incremented at claim).
     * False if this claim no longer owns the job; nothing is changed then.
     */
    public boolean fail(UUID jobId, UUID claimToken, int attempts, String error) {
        return jdbc.sql("""
                        UPDATE jobs SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
                            last_error = :error,
                            -- only a job that will retry gets a future run_at; a dead one would show a retry time it never has
                            run_at = CASE WHEN attempts >= max_attempts THEN run_at
                                          ELSE now() + :delayMillis * interval '1 millisecond' END,
                            updated_at = now()
                        WHERE id = :id AND claim_token = :token AND status = 'running'""")
                .param("id", jobId)
                .param("token", claimToken)
                .param("error", cut(error))
                .param("delayMillis", backoff.delay(attempts).toMillis())
                .update() == 1;
    }

    /** A permanent failure ({@link NonRetryableJobException}): running → dead now, whatever attempts are left. */
    public boolean deadLetter(UUID jobId, UUID claimToken, String error) {
        return jdbc.sql("""
                        UPDATE jobs SET status = 'dead', last_error = :error, updated_at = now()
                        WHERE id = :id AND claim_token = :token AND status = 'running'""")
                .param("id", jobId)
                .param("token", claimToken)
                .param("error", cut(error))
                .update() == 1;
    }

    private static String cut(String error) {
        return error.length() > MAX_ERROR_CHARS ? error.substring(0, MAX_ERROR_CHARS) : error;
    }

    @ResponseStatus(value = HttpStatus.CONTENT_TOO_LARGE, reason = "payload is larger than 2 MB; store it elsewhere and enqueue a reference")
    public static class PayloadTooLargeException extends RuntimeException {
    }

    @ResponseStatus(value = HttpStatus.CONFLICT, reason = "idempotency key was already used with a different payload")
    public static class IdempotencyKeyConflictException extends RuntimeException {
    }
}
