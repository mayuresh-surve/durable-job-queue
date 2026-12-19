package com.jobqueue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs {@code jobqueue.worker.threads} poll loops. Each loop claims one job at a time (design.md §11),
 * runs the handler registered for its type, and sleeps {@code poll-interval} when the queue is empty.
 * Starts and stops with the Spring context.
 */
@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
class Worker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final JobQueue queue;
    private final Map<String, JobHandler> handlers;
    private final JsonMapper json;
    private final int threads;
    private final Duration pollInterval;
    private final String instanceId = "worker-" + ProcessHandle.current().pid();
    private volatile boolean running;
    private ExecutorService pool;

    Worker(JobQueue queue, List<JobHandler> handlers, JsonMapper json,
           @Value("${jobqueue.worker.threads}") int threads,
           @Value("${jobqueue.worker.poll-interval}") Duration pollInterval) {
        this.queue = queue;
        // toMap throws on a duplicate key, so two handlers for one type fail at startup, not at run time.
        this.handlers = handlers.stream().collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.json = json;
        this.threads = threads;
        this.pollInterval = pollInterval;
    }

    @Override
    public void start() {
        running = true;
        pool = Executors.newFixedThreadPool(threads);
        for (int i = 0; i < threads; i++) {
            String workerId = instanceId + "-" + i;
            pool.submit(() -> loop(workerId));
        }
        log.info("started {} workers for job types {}", threads, handlers.keySet());
    }

    // shortcut: interrupts handlers mid-job and leaves their jobs running until the lease expires; JQ-20 adds graceful finish-or-release
    @Override
    public void stop() {
        running = false;
        pool.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void loop(String workerId) {
        while (running) {
            try {
                List<JobQueue.ClaimedJob> claimed = queue.claim(workerId, 1);
                if (claimed.isEmpty()) {
                    Thread.sleep(pollInterval);
                }
                claimed.forEach(this::run);
            } catch (InterruptedException e) {
                return; // stop() was called
            } catch (Exception e) {
                // e.g. the database is down: log, back off, keep the loop alive
                log.error("{} failed to claim", workerId, e);
                try {
                    Thread.sleep(pollInterval);
                } catch (InterruptedException stopped) {
                    return;
                }
            }
        }
    }

    private void run(JobQueue.ClaimedJob job) {
        JobHandler handler = handlers.get(job.type());
        if (handler == null) {
            log.error("no handler for job {} of type {}", job.id(), job.type());
            recordOutcome(job, queue.fail(job.id(), "no handler for type " + job.type()));
            return;
        }
        try {
            handler.handle(job.id(), json.readTree(job.payload()));
        } catch (Exception e) {
            log.error("job {} of type {} failed on attempt {}", job.id(), job.type(), job.attempts(), e);
            recordOutcome(job, queue.fail(job.id(), e.toString()));
            return;
        }
        // Outside the try: if complete() itself throws (database down), the job must not be recorded as a handler failure.
        // It stays running and the lease expiry retries it, which at-least-once allows.
        recordOutcome(job, queue.complete(job.id()));
    }

    private static void recordOutcome(JobQueue.ClaimedJob job, boolean recorded) {
        if (!recorded) {
            log.warn("job {} was no longer running, so its outcome was not recorded", job.id());
        }
    }
}
