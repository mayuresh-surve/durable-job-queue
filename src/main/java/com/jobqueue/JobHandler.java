package com.jobqueue;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * Runs one type of job. Register a handler by making it a Spring bean; the worker finds it by {@link #type()}.
 * A job can run more than once (at-least-once, design.md §1), so a handler must be idempotent: use
 * {@code jobId} to dedupe its side effects.
 */
public interface JobHandler {

    String type();

    void handle(UUID jobId, JsonNode payload) throws Exception;
}
