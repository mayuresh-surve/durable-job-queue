package com.jobqueue;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/** Sample handler for demos: logs the payload of every "echo" job. */
@Component
class EchoHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EchoHandler.class);

    @Override
    public String type() {
        return "echo";
    }

    @Override
    public void handle(UUID jobId, JsonNode payload) {
        log.info("echo job {}: {}", jobId, payload);
    }
}
