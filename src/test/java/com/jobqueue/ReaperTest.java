package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/** JobQueue.reapExpired on its own; workers and the scheduled reaper are off. Not @Transactional: one test needs two real reapers. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class ReaperTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM jobs");
    }

    /** A running job held by {@code worker}, whose lease ends {@code leaseSeconds} from now (negative = expired). */
    private UUID running(String worker, int attempts, int leaseSeconds) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, claim_token, locked_by, lease_expires_at)
                VALUES ('send-email', '{}', 'running', ?, gen_random_uuid(), ?, now() + ? * interval '1 second')
                RETURNING id""", UUID.class, attempts, worker, leaseSeconds);
    }

    private Map<String, Object> row(UUID id) {
        return jdbc.queryForMap("SELECT status, attempts, last_error, run_at <= now() AS due FROM jobs WHERE id = ?", id);
    }

    @Test
    void requeuesAJobWhoseLeaseExpiredAndSaysWhoHeldIt() {
        UUID id = running("worker-host-1-3", 1, -5);

        assertThat(jobQueue.reapExpired()).hasSize(1);

        assertThat(row(id)).containsEntry("status", "queued")
                .containsEntry("attempts", 1) // counted at claim, not again here
                .containsEntry("last_error", "lease expired: worker-host-1-3 stopped renewing it")
                .containsEntry("due", true);
    }

    @Test
    void leavesAJobWithALiveLeaseAlone() {
        UUID id = running("w1", 1, 30);

        assertThat(jobQueue.reapExpired()).isEmpty();
        assertThat(row(id)).containsEntry("status", "running");
    }

    @Test
    void aJobOutOfAttemptsGoesToDead() {
        UUID id = running("w1", 4, -5); // max_attempts defaults to 4

        jobQueue.reapExpired();

        assertThat(row(id)).containsEntry("status", "dead").containsEntry("attempts", 4);
    }

    @Test
    void twoReapersAtOnceMoveEachJobExactlyOnce() {
        int jobs = 500;
        jdbc.update("""
                INSERT INTO jobs (type, payload, status, attempts, claim_token, locked_by, lease_expires_at)
                SELECT 'send-email', '{}', 'running', 1, gen_random_uuid(), 'w1', now() - interval '5 seconds'
                FROM generate_series(1, ?)""", jobs);

        CountDownLatch start = new CountDownLatch(1);
        var first = CompletableFuture.supplyAsync(() -> awaitThen(start));
        var second = CompletableFuture.supplyAsync(() -> awaitThen(start));
        start.countDown();

        assertThat(first.join() + second.join()).as("jobs moved by both reapers together").isEqualTo(jobs);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE status = 'queued'", Integer.class)).isEqualTo(jobs);
    }

    private int awaitThen(CountDownLatch start) {
        try {
            start.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return jobQueue.reapExpired().size();
    }
}
