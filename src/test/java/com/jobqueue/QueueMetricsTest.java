package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.transaction.annotation.Transactional;

/**
 * JQ-27. Workers stay off so the rows each test inserts are not claimed. The reaper bean is on (so its retry counter
 * exists, as in production) but scheduled an hour apart; tests call it and refresh() themselves.
 * Transactional: inserts, refresh() and MockMvc share the test thread's transaction, so now() is one instant
 * and every row is rolled back.
 */
@SpringBootTest(properties = {
        "jobqueue.reaper.enabled=true",
        "jobqueue.reaper.interval=1h",
        "jobqueue.metrics.refresh-interval=1h"})
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
@Transactional
class QueueMetricsTest {

    @Autowired
    QueueMetrics metrics;

    @Autowired
    Reaper reaper;

    @Autowired
    MeterRegistry registry;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MockMvcTester mvc;

    private void insert(String status, String runAtOffset) {
        jdbc.update("INSERT INTO jobs (type, payload, status, run_at) VALUES ('t', '{}', ?, now() + CAST(? AS interval))", status, runAtOffset);
    }

    private double gauge(String name) {
        return registry.get(name).gauge().value();
    }

    private double retries(String reason) {
        return registry.get(QueueMetrics.RETRIES).tag("reason", reason).counter().count();
    }

    @Test
    void gaugesCountOnlyDueQueuedJobsAndDeadOnes() {
        insert("queued", "-10 seconds"); // the longest-waiting due job
        insert("queued", "-3 seconds");
        insert("queued", "1 hour");      // scheduled, not due: not backlog yet
        insert("dead", "-1 hour");
        insert("dead", "-1 hour");
        insert("completed", "-1 hour");

        metrics.refresh();

        assertThat(gauge(QueueMetrics.QUEUE_DEPTH)).isEqualTo(2);
        assertThat(gauge(QueueMetrics.OLDEST_JOB_AGE)).isEqualTo(10); // one transaction, so now() is the same instant
        assertThat(gauge(QueueMetrics.DEAD_JOBS)).isEqualTo(2);
    }

    @Test
    void anEmptyQueueReadsZeroNotNaN() {
        metrics.refresh();

        assertThat(gauge(QueueMetrics.QUEUE_DEPTH)).isZero();
        assertThat(gauge(QueueMetrics.OLDEST_JOB_AGE)).isZero();
        assertThat(gauge(QueueMetrics.DEAD_JOBS)).isZero();
    }

    @Test
    void aReapedJobCountsAsARetryUnlessItWentDead() {
        double before = retries("lease_expired");
        jdbc.update("""
                INSERT INTO jobs (type, payload, status, attempts, max_attempts, claim_token, locked_by, lease_expires_at) VALUES
                    ('t', '{}', 'running', 1, 4, gen_random_uuid(), 'w', now() - interval '1 second'),
                    ('t', '{}', 'running', 4, 4, gen_random_uuid(), 'w', now() - interval '1 second')""");

        reaper.reap();

        assertThat(retries("lease_expired") - before).as("only the job with attempts left").isEqualTo(1);
    }

    @Test
    void thePrometheusEndpointShowsAllFour() {
        metrics.refresh();

        assertThat(mvc.get().uri("/actuator/prometheus")).hasStatusOk().bodyText()
                .contains("jobqueue_queue_depth ")
                .contains("jobqueue_oldest_job_age_seconds ")
                .contains("jobqueue_dead_jobs ")
                .contains("jobqueue_retries_total{reason=\"lease_expired\"}");
    }
}
