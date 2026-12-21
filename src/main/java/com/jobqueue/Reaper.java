package com.jobqueue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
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
    private final Counter retriedAfterLeaseExpired;

    Reaper(JobQueue queue, MeterRegistry registry) {
        this.queue = queue;
        this.retriedAfterLeaseExpired = Worker.retries(registry, "lease_expired");
    }

    @Scheduled(fixedDelayString = "${jobqueue.reaper.interval}")
    void reap() {
        try {
            for (JobQueue.Reaped job : queue.reapExpired()) {
                try (JobLog.Scope ignored = JobLog.context(job.id(), job.type(), job.attempts())) {
                    log.warn("reaped job {} of type {}: its lease expired on attempt {}; now {}", job.id(), job.type(), job.attempts(), job.status());
                }
                if (job.status().equals("queued")) {
                    retriedAfterLeaseExpired.increment();
                }
            }
        } catch (Exception e) {
            log.error("reaper failed; retrying next interval", e); // e.g. the database is down
        }
    }
}
