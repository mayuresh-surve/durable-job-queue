package com.jobqueue;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * The chaos harness's job (JQ-31, ops/chaos/run.sh): writes one chaos_effects row per job through
 * {@link SideEffects#once}, so a job that runs twice (a worker killed after the effect, before complete)
 * still leaves exactly one row. payload.workMillis (default 0) adds work before the effect, so a kill
 * is more likely to land mid-handler.
 */
@Component
class ChaosHandler implements JobHandler {

    private final SideEffects sideEffects;
    private final JdbcClient jdbc;

    ChaosHandler(SideEffects sideEffects, JdbcClient jdbc) {
        this.sideEffects = sideEffects;
        this.jdbc = jdbc;
    }

    @Override
    public String type() {
        return "chaos";
    }

    @Override
    public void handle(UUID jobId, JsonNode payload) throws Exception {
        long workMillis = payload.path("workMillis").asLong(0);
        if (workMillis > 0) {
            Thread.sleep(workMillis); // outside the transaction: holding a pooled connection while "working" would starve claims
        }
        sideEffects.once(jobId, "chaos-effect", () ->
                jdbc.sql("INSERT INTO chaos_effects (job_id) VALUES (:jobId)").param("jobId", jobId).update());
    }
}
