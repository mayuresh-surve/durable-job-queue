package com.jobqueue;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * Runs one type of job. Register a handler by making it a Spring bean; the worker finds it by {@link #type()}.
 * A job can run more than once (at-least-once, design.md §1), so a handler must be idempotent: wrap each side
 * effect in {@link SideEffects#once}, which uses {@code jobId} to do it at most once.
 */
public interface JobHandler {

    String type();

    void handle(UUID jobId, JsonNode payload) throws Exception;
}
