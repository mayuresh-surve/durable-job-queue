package com.jobqueue;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/** Sample handler for demos and chaos tests: a "sleep" job runs for payload.seconds (default 10), so it can be killed mid-run. */
@Component
class SleepHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(SleepHandler.class);

    @Override
    public String type() {
        return "sleep";
    }

    @Override
    public void handle(UUID jobId, JsonNode payload) throws InterruptedException {
        int seconds = payload.path("seconds").asInt(10);
        log.info("sleep job {}: sleeping {} s", jobId, seconds);
        Thread.sleep(seconds * 1000L);
        log.info("sleep job {}: done", jobId);
    }
}
