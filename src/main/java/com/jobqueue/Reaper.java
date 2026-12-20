package com.jobqueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** One per app instance: every {@code jobqueue.reaper.interval} it requeues jobs whose lease expired (design.md §5). */
@Component
@ConditionalOnProperty(name = "jobqueue.reaper.enabled", havingValue = "true")
class Reaper {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final JobQueue queue;

    Reaper(JobQueue queue) {
        this.queue = queue;
    }

    @Scheduled(fixedDelayString = "${jobqueue.reaper.interval}")
    void reap() {
        try {
            int moved = queue.reapExpired();
            if (moved > 0) {
                log.warn("reaped {} jobs whose lease expired", moved);
            }
        } catch (Exception e) {
            log.error("reaper failed; retrying next interval", e); // e.g. the database is down
        }
    }
}
