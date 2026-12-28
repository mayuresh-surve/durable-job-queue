package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * JQ-46, with the retention from application.yml: completed jobs 1 day, dead jobs 7. The scheduled run happens once,
 * at startup on an empty table; the tests call clean() themselves. Not @Transactional: some tests need real commits.
 */
@SpringBootTest(properties = {
        "jobqueue.reaper.enabled=true",
        "jobqueue.reaper.interval=1h",
        "jobqueue.cleanup.enabled=true"})
@Import(TestcontainersConfiguration.class)
class CleanupTest {

    @Autowired
    Cleanup cleanup;

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    private final JsonMapper json = new JsonMapper();

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM jobs");
    }

    /** A job whose every timestamp is {@code age} old, so only its status decides what cleanup does with it. */
    private UUID job(String status, String age) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, claim_token, run_at, created_at, updated_at, lease_expires_at, completed_at)
                SELECT 'send-email', '{}', s, gen_random_uuid(), t, t, t, t, CASE WHEN s = 'completed' THEN t END
                FROM (SELECT ?::text AS s, now() - ?::interval AS t) AS v
                RETURNING id""", UUID.class, status, age);
    }

    private int count(String sql, Object... args) {
        return jdbc.queryForObject(sql, Integer.class, args);
    }

    @Test
    void deletesOnlyFinishedJobsPastTheirRetention() {
        job("completed", "25 hours");
        job("dead", "7 days 1 hour");
        UUID recentCompleted = job("completed", "23 hours");
        UUID recentDead = job("dead", "6 days 23 hours");
        UUID oldQueued = job("queued", "30 days");
        UUID oldRunning = job("running", "30 days");

        cleanup.clean();

        assertThat(jdbc.queryForList("SELECT id FROM jobs", UUID.class))
                .containsExactlyInAnyOrder(recentCompleted, recentDead, oldQueued, oldRunning);
    }

    @Test
    void deletesInBatchesUntilNothingOldIsLeft() {
        jdbc.update("""
                INSERT INTO jobs (type, payload, status, completed_at)
                SELECT 'send-email', '{}', 'completed', now() - interval '2 days' FROM generate_series(1, ?)""", 2 * Cleanup.BATCH + 500);

        assertThat(jobQueue.deleteCompleted(Duration.ofDays(1), Cleanup.BATCH)).as("one batch").isEqualTo(Cleanup.BATCH);
        cleanup.clean();

        assertThat(count("SELECT count(*) FROM jobs")).isZero();
    }

    @Test
    void deletingAJobDeletesItsSideEffectMarkers() {
        UUID old = job("completed", "2 days");
        jdbc.update("INSERT INTO job_side_effects (job_id, effect) VALUES (?, 'send-receipt')", old);

        cleanup.clean();

        assertThat(count("SELECT count(*) FROM job_side_effects WHERE job_id = ?", old)).isZero();
    }

    @Test
    void anExpiredKeyCreatesANewJob() {
        var payload = json.readTree("{\"order\": 42}");
        UUID first = jobQueue.enqueue("send-email", payload, "order-42").id();
        jdbc.update("UPDATE jobs SET status = 'completed', completed_at = now() - interval '23 hours' WHERE id = ?", first);
        cleanup.clean();
        assertThat(jobQueue.enqueue("send-email", payload, "order-42").id()).as("key still held after 23 h").isEqualTo(first);

        jdbc.update("UPDATE jobs SET completed_at = now() - interval '25 hours' WHERE id = ?", first);
        cleanup.clean();
        JobQueue.Enqueued second = jobQueue.enqueue("send-email", payload, "order-42");

        assertThat(second.created()).isTrue();
        assertThat(second.id()).isNotEqualTo(first);
    }

    @Test
    void skipsADeadJobThatIsBeingReplayed() {
        UUID id = job("dead", "8 days");

        tx.executeWithoutResult(status -> {
            jobQueue.replay(id); // holds the row lock, not committed yet
            CompletableFuture.runAsync(cleanup::clean).orTimeout(10, SECONDS).join();
        });

        assertThat(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id)).isEqualTo("queued");
    }

    /** Enqueue finds the key taken, then reads that job. Cleanup can delete it in between; that must not fail the caller. */
    @Test
    void enqueueSurvivesTheJobWithItsKeyBeingDeletedMeanwhile() {
        var payload = json.readTree("{\"order\": 42}");
        var enqueuing = CompletableFuture.runAsync(() -> {
            for (int i = 0; i < 5000; i++) {
                jobQueue.enqueue("send-email", payload, "order-42");
            }
        });
        while (!enqueuing.isDone()) {
            jdbc.update("DELETE FROM jobs");
        }
        enqueuing.join(); // throws if any enqueue failed
    }

    @Test
    void aBatchNeverScansTheWholeTable() {
        jdbc.update("""
                INSERT INTO jobs (type, payload, status, completed_at)
                SELECT 'send-email', '{}', 'completed', now() - n * interval '1 minute' FROM generate_series(1, 20000) AS n""");
        jdbc.execute("ANALYZE jobs");

        tx.executeWithoutResult(status -> {
            long before = fullScansOfJobs(); // may include earlier statements on this connection
            jobQueue.deleteCompleted(Duration.ofDays(1), 100);
            jobQueue.deleteDead(Duration.ofDays(7), 100);
            assertThat(fullScansOfJobs() - before).isZero();
        });
    }

    private long fullScansOfJobs() {
        return jdbc.queryForObject("SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relname = 'jobs'", Long.class);
    }

    /** With Spring's default of one thread, a long cleanup would hold up the reaper and the metrics. */
    @Test
    void everyScheduledTaskHasItsOwnThread(@Autowired ThreadPoolTaskScheduler scheduler, @Autowired ScheduledTaskHolder tasks) {
        assertThat(tasks.getScheduledTasks()).hasSizeBetween(3, scheduler.getScheduledThreadPoolExecutor().getCorePoolSize());
    }
}
