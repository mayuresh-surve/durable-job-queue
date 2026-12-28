package com.jobqueue;

import java.time.Duration;
import java.util.function.IntSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * One per app instance: every {@code jobqueue.cleanup.interval} it deletes finished jobs past their retention
 * (design.md §10). A deleted job's idempotency key can be used again, and a deleted dead job can't be replayed.
 */
@Component
@ConditionalOnProperty(name = "jobqueue.cleanup.enabled", havingValue = "true")
class Cleanup {

    static final int BATCH = 1000; // one short transaction each, so row locks are brief and vacuum is never held back

    private static final Logger log = LoggerFactory.getLogger(Cleanup.class);

    private final JobQueue queue;
    private final Duration completedAfter;
    private final Duration deadAfter;

    Cleanup(JobQueue queue, @Value("${jobqueue.cleanup.completed-after}") Duration completedAfter,
            @Value("${jobqueue.cleanup.dead-after}") Duration deadAfter) {
        this.queue = queue;
        this.completedAfter = completedAfter;
        this.deadAfter = deadAfter;
    }

    @Scheduled(fixedDelayString = "${jobqueue.cleanup.interval}")
    void clean() {
        try {
            int completed = inBatches(() -> queue.deleteCompleted(completedAfter, BATCH));
            int dead = inBatches(() -> queue.deleteDead(deadAfter, BATCH));
            if (completed + dead > 0) {
                log.info("cleanup deleted {} completed and {} dead jobs", completed, dead);
            }
        } catch (Exception e) {
            log.error("cleanup failed; retrying next interval", e); // e.g. the database is down; finished batches stay deleted
        }
    }

    private static int inBatches(IntSupplier deleteBatch) {
        int total = 0;
        int deleted;
        do {
            deleted = deleteBatch.getAsInt();
            total += deleted;
        } while (deleted == BATCH);
        return total;
    }
}
