package com.jobqueue;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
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

    // jsonb sorts keys and drops whitespace, so its text form is a canonical payload: {"a":1,"b":2} and {"b":2,"a":1} hash the same.
    private static final String PAYLOAD_HASH = "encode(sha256(CAST(:payload AS jsonb)::text::bytea), 'hex')";

    public record Enqueued(UUID id, String status, boolean created) {
    }

    /** What a client may see about a job. The payload is left out: it can be up to 2 MB. */
    public record JobStatus(UUID id, String type, String status, int attempts, int maxAttempts, String lastError,
                            OffsetDateTime runAt, OffsetDateTime createdAt, OffsetDateTime updatedAt) {
    }

    public Optional<JobStatus> find(UUID id) {
        return jdbc.sql("""
                        SELECT id, type, status, attempts, max_attempts, last_error, run_at, created_at, updated_at
                        FROM jobs WHERE id = :id""")
                .param("id", id)
                .query(JobStatus.class)
                .optional();
    }

    private final JdbcClient jdbc;

    JobQueue(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Enqueues a job. With an idempotency key (design.md §8), a repeat of the same type, key and
     * payload returns the existing job instead of a new one; the same key with a different
     * payload throws {@link IdempotencyKeyConflictException}.
     */
    @Transactional
    public Enqueued enqueue(String type, JsonNode payload, String idempotencyKey) {
        String json = payload.toString();
        // shortcut: checked after the body is parsed, so a huge request still costs memory; add a body-size limit at the proxy or servlet filter before production
        if (json.getBytes(UTF_8).length > MAX_PAYLOAD_BYTES) {
            throw new PayloadTooLargeException();
        }

        // The unique index settles races: of two concurrent inserts with one key, the second waits for the first, then does nothing.
        var inserted = jdbc.sql("""
                        INSERT INTO jobs (type, payload, idempotency_key, payload_hash)
                        VALUES (:type, CAST(:payload AS jsonb), :key, %s)
                        ON CONFLICT (type, idempotency_key) DO NOTHING
                        RETURNING id""".formatted(PAYLOAD_HASH))
                .param("type", type).param("payload", json).param("key", idempotencyKey)
                .query(UUID.class).optional();
        if (inserted.isPresent()) {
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
                .query(Existing.class).single();
        if (!existing.samePayload()) {
            throw new IdempotencyKeyConflictException();
        }
        return new Enqueued(existing.id(), existing.status(), false);
    }

    @ResponseStatus(value = HttpStatus.CONTENT_TOO_LARGE, reason = "payload is larger than 2 MB; store it elsewhere and enqueue a reference")
    public static class PayloadTooLargeException extends RuntimeException {
    }

    @ResponseStatus(value = HttpStatus.CONFLICT, reason = "idempotency key was already used with a different payload")
    public static class IdempotencyKeyConflictException extends RuntimeException {
    }
}
