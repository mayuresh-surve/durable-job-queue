package com.jobqueue;

import static java.nio.charset.StandardCharsets.UTF_8;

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

    private final JdbcClient jdbc;

    JobQueue(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public UUID enqueue(String type, JsonNode payload) {
        String json = payload.toString();
        // shortcut: checked after the body is parsed, so a huge request still costs memory; add a body-size limit at the proxy or servlet filter before production
        if (json.getBytes(UTF_8).length > MAX_PAYLOAD_BYTES) {
            throw new PayloadTooLargeException();
        }
        return jdbc.sql("INSERT INTO jobs (type, payload) VALUES (:type, CAST(:payload AS jsonb)) RETURNING id")
                .param("type", type)
                .param("payload", json)
                .query(UUID.class)
                .single();
    }

    @ResponseStatus(value = HttpStatus.CONTENT_TOO_LARGE, reason = "payload is larger than 2 MB; store it elsewhere and enqueue a reference")
    public static class PayloadTooLargeException extends RuntimeException {
    }
}
