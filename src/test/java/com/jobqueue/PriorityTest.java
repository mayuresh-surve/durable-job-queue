package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * JQ-25: higher priority is claimed first; no starvation of old low-priority jobs.
 * max-wait is 1 s here (5 min in production) so starvation shows up in a test.
 */
@SpringBootTest(properties = "jobqueue.priority.max-wait=1s")
@Import(TestcontainersConfiguration.class)
class PriorityTest {

    static final Duration MAX_WAIT = Duration.ofSeconds(1);

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM jobs");
    }

    /** A queued job with this priority that became due {@code dueMillisAgo} ms ago. */
    private UUID job(int priority, long dueMillisAgo) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, priority, run_at) VALUES ('send-email', '{}', ?, now() - ? * interval '1 millisecond')
                RETURNING id""", UUID.class, priority, dueMillisAgo);
    }

    private List<UUID> claim(int batch) {
        return jobQueue.claim("w1", batch).stream().map(JobQueue.ClaimedJob::id).toList();
    }

    @Test
    void higherPriorityIsClaimedFirstEvenIfYounger() {
        UUID olderLow = job(0, 500);
        UUID youngerHigh = job(5, 100);

        assertThat(claim(1)).containsExactly(youngerHigh);
        assertThat(claim(1)).containsExactly(olderLow);
    }

    @Test
    void withinOnePriorityTheOldestDueGoesFirst() {
        UUID older = job(3, 500);
        job(3, 100);

        assertThat(claim(1)).containsExactly(older);
    }

    @Test
    void aJobDueLongerThanMaxWaitBeatsAnyFresherJob() {
        UUID starvedLow = job(-10, 1_500); // background work, due 1.5 s (> max-wait)
        job(100, 0);                        // top priority, due now

        assertThat(claim(1)).containsExactly(starvedLow);
    }

    @Test
    void aBatchTakesStarvedJobsFirstThenFillsUpByPriority() {
        UUID starved1 = job(0, 3_000);
        UUID starved2 = job(0, 2_000);
        UUID high = job(9, 0);
        job(1, 0);

        List<UUID> batch = claim(3);

        assertThat(batch).containsExactlyInAnyOrder(starved1, starved2, high);
        assertThat(new HashSet<>(batch)).as("no job twice in one batch").hasSize(3);
    }

    @Test
    void aStarvedJobThatAlsoHasTopPriorityFillsOnlyOneSlotOfTheBatch() {
        // Both tiers would pick it: SKIP LOCKED does not skip a row this transaction just locked in the first tier.
        UUID starvedTop = job(9, 2_000);
        UUID fresh = job(1, 0);

        assertThat(claim(2)).as("a full batch, no slot wasted on the same job twice")
                .containsExactlyInAnyOrder(starvedTop, fresh);
    }

    @Test
    void anOldLowPriorityJobIsNotStarvedByAStreamOfHigherPriorityJobs() throws InterruptedException {
        UUID low = job(0, 0);
        long start = System.nanoTime();

        // Keep the queue full of fresh higher-priority work and claim one job at a time.
        UUID claimed = null;
        int highClaimed = 0;
        while (!low.equals(claimed) && System.nanoTime() - start < Duration.ofSeconds(5).toNanos()) {
            job(5, 0);
            job(5, 0);
            List<UUID> got = claim(1);
            claimed = got.isEmpty() ? null : got.getFirst();
            if (claimed != null && !claimed.equals(low)) {
                highClaimed++;
            }
            Thread.sleep(20);
        }
        Duration waited = Duration.ofNanos(System.nanoTime() - start);

        assertThat(claimed).as("the low-priority job was claimed").isEqualTo(low);
        assertThat(highClaimed).as("higher-priority jobs went first meanwhile").isPositive();
        assertThat(waited).as("it waited about max-wait, not forever")
                .isGreaterThanOrEqualTo(MAX_WAIT).isLessThan(MAX_WAIT.plusSeconds(2));
    }
}
