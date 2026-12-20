package com.jobqueue;

import java.util.UUID;
import org.slf4j.MDC;

/**
 * Tags every log line written about one job with its id, type and attempt (JQ-26). They go in the MDC,
 * so lines from handlers carry them too without the handler doing anything, as long as it logs on the worker's
 * own thread. With JSON logs (compose.yaml), {@code jq 'select(.jobId == "<id>")'} shows a job's whole history.
 */
final class JobLog {

    static final String JOB_ID = "jobId";
    static final String JOB_TYPE = "jobType";
    static final String ATTEMPT = "attempt";

    /** try-with-resources without a checked exception. */
    interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    private JobLog() {
    }

    static Scope context(UUID jobId, String type, int attempt) {
        MDC.put(JOB_ID, jobId.toString());
        MDC.put(JOB_TYPE, type);
        MDC.put(ATTEMPT, Integer.toString(attempt));
        return () -> {
            MDC.remove(JOB_ID);
            MDC.remove(JOB_TYPE);
            MDC.remove(ATTEMPT);
        };
    }

    static Scope context(JobQueue.ClaimedJob job) {
        return context(job.id(), job.type(), job.attempts());
    }
}
