package com.jobqueue;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Queue gauges for /actuator/prometheus (JQ-27). One query every {@code jobqueue.metrics.refresh-interval}
 * refreshes all three, so the database load does not grow with the number of scrapers.
 * The values describe the whole table, not this instance: every instance reports the same numbers,
 * so aggregate them with max(), never sum(). Retries are a counter in {@link Worker} and {@link Reaper}.
 */
@Component
class QueueMetrics {

    static final String QUEUE_DEPTH = "jobqueue.queue.depth";
    static final String OLDEST_JOB_AGE = "jobqueue.oldest.job.age";
    static final String DEAD_JOBS = "jobqueue.dead.jobs";
    static final String RETRIES = "jobqueue.retries";
    static final String FENCED = "jobqueue.fenced";                         // JQ-40, recorded by Worker
    static final String CLAIM_LATENCY = "jobqueue.claim.latency";           // JQ-28, recorded by Worker
    static final String CLAIM_QUERY = "jobqueue.claim.query";               // JQ-28, recorded by Worker
    static final String PROCESSING_LATENCY = "jobqueue.processing.latency"; // JQ-28, recorded by Worker

    private static final Logger log = LoggerFactory.getLogger(QueueMetrics.class);

    private record Snapshot(double depth, double oldestAgeSeconds, double dead) {
    }

    private final JdbcClient jdbc;
    // NaN until the first refresh, and after a failed one: a gap on the graph, not a stale number that looks fine
    private volatile Snapshot snapshot = new Snapshot(Double.NaN, Double.NaN, Double.NaN);

    QueueMetrics(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        Gauge.builder(QUEUE_DEPTH, this, m -> m.snapshot.depth())
                .description("Queued jobs that are due now (scheduled jobs not yet due are not counted)")
                .register(registry);
        Gauge.builder(OLDEST_JOB_AGE, this, m -> m.snapshot.oldestAgeSeconds())
                .description("How long the longest-waiting due job has been due; 0 when none is waiting")
                .baseUnit("seconds")
                .register(registry);
        Gauge.builder(DEAD_JOBS, this, m -> m.snapshot.dead())
                .description("Jobs in the dead-letter state")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${jobqueue.metrics.refresh-interval}")
    void refresh() {
        try {
            // Due queued jobs come from jobs_claim_idx, dead ones from jobs_dead_idx: both partial, so neither reads completed rows.
            snapshot = jdbc.sql("""
                            SELECT
                                (SELECT count(*) FROM jobs WHERE status = 'queued' AND run_at <= now()) AS depth,
                                (SELECT coalesce(extract(epoch FROM now() - min(run_at)), 0)
                                   FROM jobs WHERE status = 'queued' AND run_at <= now()) AS oldest_age_seconds,
                                (SELECT count(*) FROM jobs WHERE status = 'dead') AS dead""")
                    .query(Snapshot.class)
                    .single();
        } catch (Exception e) {
            snapshot = new Snapshot(Double.NaN, Double.NaN, Double.NaN);
            log.warn("could not refresh queue metrics; they read NaN until the next refresh", e);
        }
    }
}
