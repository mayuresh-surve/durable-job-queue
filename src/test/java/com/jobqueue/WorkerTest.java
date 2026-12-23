package com.jobqueue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One worker thread, so jobs run in the order they were enqueued and each test can wait on the next result.
 * Backoff is shrunk to 50–100 ms so a failing job uses up its 4 attempts in well under a second.
 */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms",
        "jobqueue.retry.base=50ms",
        "jobqueue.retry.cap=100ms"})
@Import({TestcontainersConfiguration.class, WorkerTest.Handlers.class})
class WorkerTest {

    record Ran(UUID jobId, JsonNode payload) {
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final BlockingQueue<Ran> ran = new LinkedBlockingQueue<>();

        @Bean
        JobHandler recordingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-record";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    ran.add(new Ran(jobId, payload));
                }
            };
        }

        @Bean
        JobHandler failingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-fail";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    throw new IllegalStateException("boom");
                }
            };
        }

        @Bean
        JobHandler poisonHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-poison";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    throw new NonRetryableJobException("payload can never be processed");
                }
            };
        }

        /** While it runs, its job is claimed by someone else: what a worker cut off from the database for a whole lease finds. */
        @Bean
        JobHandler losesItsJobHandler(JdbcTemplate jdbc) {
            return new JobHandler() {
                public String type() {
                    return "test-lost";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    jdbc.update("UPDATE jobs SET claim_token = gen_random_uuid(), locked_by = 'worker-B', attempts = 2 WHERE id = ?", jobId);
                }
            };
        }
    }

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MeterRegistry registry;

    private final JsonMapper json = new JsonMapper();

    @AfterEach
    void cleanUp() {
        Handlers.ran.clear();
        jdbc.update("DELETE FROM jobs");
    }

    private UUID enqueue(String type, String payload) {
        return jobQueue.enqueue(type, json.readTree(payload), null).id();
    }

    @Test
    void sampleHandlerRunsEndToEnd() throws Exception {
        UUID id = enqueue("test-record", "{\"to\": \"a@example.com\"}");

        Ran ran = Handlers.ran.poll(5, SECONDS);

        assertThat(ran).as("handler ran within 5 s").isNotNull();
        assertThat(ran.jobId()).isEqualTo(id);
        assertThat(ran.payload().get("to").asString()).isEqualTo("a@example.com");
        Map<String, Object> row = awaitRow(id, "status = 'completed'");
        assertThat(row).containsEntry("attempts", 1);
        assertThat((String) row.get("locked_by"))
                .startsWith("worker-" + Worker.hostName() + "-" + ProcessHandle.current().pid() + "-");
        assertThat(row.get("lease_expires_at")).isNotNull();
    }

    @Test
    void aFailingHandlerRecordsItsErrorAndDoesNotStopTheWorker() throws Exception {
        UUID failing = enqueue("test-fail", "{}");
        UUID next = enqueue("test-record", "{}");

        assertThat(Handlers.ran.poll(5, SECONDS)).extracting(Ran::jobId).isEqualTo(next);
        assertThat(awaitRow(failing, "last_error IS NOT NULL").get("last_error"))
                .isEqualTo("java.lang.IllegalStateException: boom");
    }

    @Test
    void aJobThatKeepsFailingEndsDeadAfterMaxAttemptsWithItsLastError() throws Exception {
        UUID id = enqueue("test-fail", "{}");

        Map<String, Object> row = awaitRow(id, "status = 'dead'");

        assertThat(row).containsEntry("attempts", 4).containsEntry("max_attempts", 4)
                .containsEntry("last_error", "java.lang.IllegalStateException: boom");
    }

    @Test
    void retriesCountEveryRequeueButNotTheFinalFailure() throws Exception {
        var retries = registry.get(QueueMetrics.RETRIES).tag("reason", "handler_failure").counter();
        double before = retries.count();
        UUID id = enqueue("test-fail", "{}");

        awaitRow(id, "status = 'dead'"); // the counter is bumped on the worker thread before it claims the next attempt

        assertThat(retries.count() - before).as("4 attempts: 3 requeues, then dead").isEqualTo(3);
    }

    @Test
    void anOutcomeOfAJobTakenOverByAnotherWorkerIsDroppedAndCounted() throws Exception {
        var fenced = registry.get(QueueMetrics.FENCED).counter();
        double before = fenced.count();
        UUID lost = enqueue("test-lost", "{}");
        UUID next = enqueue("test-record", "{}");

        // One worker thread: once it runs the next job, it is done with the lost one.
        assertThat(Handlers.ran.poll(5, SECONDS)).extracting(Ran::jobId).isEqualTo(next);
        assertThat(fenced.count() - before).isEqualTo(1);
        assertThat(jdbc.queryForMap("SELECT status, locked_by, attempts FROM jobs WHERE id = ?", lost))
                .containsEntry("status", "running").containsEntry("locked_by", "worker-B").containsEntry("attempts", 2);
    }

    @Test
    void aReplayedDeadJobRunsAgainAndCompletes() throws Exception {
        UUID id = jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, last_error)
                VALUES ('test-record', '{"replayed": true}', 'dead', 4, 'java.io.IOException: SMTP refused')
                RETURNING id""", UUID.class);

        assertThat(jobQueue.replay(id)).isPresent();

        assertThat(Handlers.ran.poll(5, SECONDS)).extracting(Ran::jobId).isEqualTo(id);
        assertThat(awaitRow(id, "status = 'completed'")).containsEntry("attempts", 1);
    }

    @Test
    void aScheduledJobIsNotRunBeforeItsRunTimeAndRunsOnceDue() throws Exception {
        UUID id = jobQueue.enqueue("test-record", json.readTree("{}"), null, OffsetDateTime.now().plusSeconds(2), 0).id();

        // The worker polls every 50 ms here, so it sees the job many times before it is due.
        assertThat(Handlers.ran.poll(1_200, MILLISECONDS)).as("ran before its run time").isNull();
        assertThat(Handlers.ran.poll(5, SECONDS)).as("ran once due").extracting(Ran::jobId).isEqualTo(id);
    }

    @Test
    void aNonRetryableErrorEndsDeadOnTheFirstAttempt() throws Exception {
        UUID id = enqueue("test-poison", "{}");

        Map<String, Object> row = awaitRow(id, "status = 'dead'");

        assertThat(row).containsEntry("attempts", 1)
                .containsEntry("last_error", "com.jobqueue.NonRetryableJobException: payload can never be processed");
    }

    /** The worker records the outcome just after the handler returns, so poll briefly for it. */
    private Map<String, Object> awaitRow(UUID id, String condition) throws InterruptedException {
        String sql = "SELECT * FROM jobs WHERE id = ? AND " + condition;
        for (int i = 0; i < 100; i++) {
            var rows = jdbc.queryForList(sql, id);
            if (!rows.isEmpty()) {
                return rows.getFirst();
            }
            Thread.sleep(50);
        }
        throw new AssertionError("job " + id + " never matched: " + condition);
    }

    @Test
    void aJobWithNoHandlerDoesNotStopTheWorker() throws Exception {
        enqueue("nobody-handles-this", "{}");
        UUID next = enqueue("test-record", "{}");

        assertThat(Handlers.ran.poll(5, SECONDS)).extracting(Ran::jobId).isEqualTo(next);
    }
    /** Seconds recorded so far by a timer, 0 if it was never registered. */
    private double seconds(String name, String... tags) {
        var timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0 : timer.totalTime(SECONDS);
    }

    private long count(String name, String... tags) {
        var timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0 : timer.count();
    }

    @Test
    void claimLatencyIsTimeFromDueToClaimNotQueryTime() throws Exception {
        double before = seconds(QueueMetrics.CLAIM_LATENCY, "type", "test-record");
        UUID id = jdbc.queryForObject(
                "INSERT INTO jobs (type, payload, run_at) VALUES ('test-record', '{}', now() - interval '30 seconds') RETURNING id", UUID.class);

        assertThat(Handlers.ran.poll(5, SECONDS)).extracting(Ran::jobId).isEqualTo(id);

        assertThat(seconds(QueueMetrics.CLAIM_LATENCY, "type", "test-record") - before)
                .as("it was due 30 s before the worker claimed it").isBetween(30.0, 35.0);
    }

    @Test
    void processingLatencyIsTaggedWithTheOutcome() throws Exception {
        long succeededBefore = count(QueueMetrics.PROCESSING_LATENCY, "type", "test-record", "outcome", "success");
        long failedBefore = count(QueueMetrics.PROCESSING_LATENCY, "type", "test-fail", "outcome", "failure");
        UUID failing = enqueue("test-fail", "{}");
        enqueue("test-record", "{}");

        Handlers.ran.poll(5, SECONDS);
        awaitRow(failing, "status = 'dead'");

        assertThat(count(QueueMetrics.PROCESSING_LATENCY, "type", "test-record", "outcome", "success") - succeededBefore).isEqualTo(1);
        assertThat(count(QueueMetrics.PROCESSING_LATENCY, "type", "test-fail", "outcome", "failure") - failedBefore)
                .as("one per attempt").isEqualTo(4);
        assertThat(registry.get(QueueMetrics.PROCESSING_LATENCY).tags("type", "test-record").timer().takeSnapshot().histogramCounts())
                .as("buckets for histogram_quantile in Prometheus").isNotEmpty();
    }

    @Test
    void claimQueryDurationIsTaggedWithWhetherItFoundAJob() throws Exception {
        long claimedBefore = count(QueueMetrics.CLAIM_QUERY, "result", "claimed");
        long emptyBefore = count(QueueMetrics.CLAIM_QUERY, "result", "empty");
        enqueue("test-record", "{}");

        Handlers.ran.poll(5, SECONDS);
        Thread.sleep(200); // the idle worker polls every 50 ms, each poll an empty claim

        assertThat(count(QueueMetrics.CLAIM_QUERY, "result", "claimed") - claimedBefore).isEqualTo(1);
        assertThat(count(QueueMetrics.CLAIM_QUERY, "result", "empty") - emptyBefore).isPositive();
        assertThat(registry.get(QueueMetrics.CLAIM_QUERY).tags("result", "claimed").timer().takeSnapshot().histogramCounts())
                .isNotEmpty();
    }

    @Test
    void aTypeWithNoHandlerIsLabelledUnknownSoMadeUpTypesCannotMultiplyTimeSeries() throws Exception {
        long before = count(QueueMetrics.CLAIM_LATENCY, "type", "unknown");
        UUID id = enqueue("made-up-type-" + UUID.randomUUID(), "{}");

        awaitRow(id, "last_error IS NOT NULL");

        assertThat(count(QueueMetrics.CLAIM_LATENCY, "type", "unknown") - before).isGreaterThanOrEqualTo(1);
        assertThat(registry.find(QueueMetrics.CLAIM_LATENCY).timers())
                .noneMatch(t -> t.getId().getTag("type").startsWith("made-up-type-"));
    }
}
