package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Not @Transactional: claims must really commit for the concurrency test, so rows are deleted after each test. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class ClaimTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM jobs");
    }

    /** Inserts a job whose run_at is {@code secondsFromNow} away (negative = already due). */
    private UUID job(String status, int secondsFromNow) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, run_at, claim_token, lease_expires_at)
                VALUES ('send-email', '{}', ?, now() + ? * interval '1 second',
                        CASE WHEN ? = 'running' THEN gen_random_uuid() END,
                        CASE WHEN ? = 'running' THEN now() + interval '30 seconds' END)
                RETURNING id""", UUID.class, status, secondsFromNow, status, status);
    }

    private static List<UUID> ids(List<JobQueue.ClaimedJob> claimed) {
        return claimed.stream().map(JobQueue.ClaimedJob::id).toList();
    }

    @Test
    void claimsTheOldestDueJobsUpToTheBatchSize() {
        UUID oldest = job("queued", -180);
        UUID older = job("queued", -120);
        job("queued", -60);

        assertThat(ids(jobQueue.claim("w1", 2))).containsExactlyInAnyOrder(oldest, older);
    }

    @Test
    void claimMarksTheRowRunningWithLeaseTokenOwnerAndAttempt() {
        UUID id = job("queued", -1);

        JobQueue.ClaimedJob claimed = jobQueue.claim("w1", 1).getFirst();

        Map<String, Object> row = jdbc.queryForMap("SELECT * FROM jobs WHERE id = ?", id);
        assertThat(row).containsEntry("status", "running")
                .containsEntry("locked_by", "w1")
                .containsEntry("claim_token", claimed.claimToken())
                .containsEntry("attempts", 1);
        assertThat(claimed.leaseExpiresAt()).isCloseTo(OffsetDateTime.now().plusSeconds(30), within(5, ChronoUnit.SECONDS));
    }

    @Test
    void doesNotClaimFutureRunningCompletedOrDeadJobs() {
        job("queued", 60); // scheduled or backing off
        job("running", -1);
        job("completed", -1);
        job("dead", -1);

        assertThat(jobQueue.claim("w1", 10)).isEmpty();
    }

    @Test
    void everyClaimedJobGetsItsOwnToken() {
        for (int i = 0; i < 5; i++) {
            job("queued", -1);
        }
        List<JobQueue.ClaimedJob> claimed = jobQueue.claim("w1", 5);

        assertThat(claimed).hasSize(5);
        assertThat(claimed.stream().map(JobQueue.ClaimedJob::claimToken).distinct()).hasSize(5);
    }

    @Test
    void twentyConcurrentWorkersNeverReceiveTheSameJob() throws Exception {
        int jobs = 2000, workers = 20, batch = 5;
        jdbc.update("INSERT INTO jobs (type, payload) SELECT 'send-email', '{}' FROM generate_series(1, ?)", jobs);

        ConcurrentLinkedQueue<UUID> claimed = new ConcurrentLinkedQueue<>();
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < workers; w++) {
                String workerId = "w" + w;
                futures.add(pool.submit(() -> {
                    start.await();
                    List<JobQueue.ClaimedJob> got;
                    while (!(got = jobQueue.claim(workerId, batch)).isEmpty()) {
                        got.forEach(j -> claimed.add(j.id()));
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(new HashSet<>(claimed)).as("distinct jobs claimed").hasSize(jobs);
        assertThat(claimed).as("total claims, duplicates included").hasSize(jobs);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE status = 'running' AND attempts = 1", Integer.class))
                .isEqualTo(jobs);
    }

    /**
     * With fresh statistics the planner used to join the claimed ids to jobs with a full table scan, on every claim:
     * throughput fell about 5x as soon as autovacuum first analyzed a large jobs table.
     */
    @Test
    void aClaimNeverScansTheWholeTableEvenWithFreshStatistics() {
        jdbc.update("INSERT INTO jobs (type, payload) SELECT 'send-email', '{}' FROM generate_series(1, 20000)");
        jdbc.execute("ANALYZE jobs");

        // One transaction, so one connection: the counter is per connection and can still hold earlier scans.
        Long fullScans = tx.execute(status -> {
            long before = fullScansOfJobs();
            assertThat(jobQueue.claim("w1", 1)).hasSize(1);
            return fullScansOfJobs() - before;
        });

        assertThat(fullScans).as("full scans of jobs in one claim").isZero();
    }

    private long fullScansOfJobs() {
        return jdbc.queryForObject("SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relname = 'jobs'", Long.class);
    }
}
