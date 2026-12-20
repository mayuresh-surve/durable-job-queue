package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;

/**
 * JQ-22: a slow worker finishes after its lease expired and someone else took the job; its late write is rejected.
 *
 * <p>The test plays worker A (decided 2026-12-20): it leaves a claim behind — running, A's token, a 1 s lease —
 * and then goes silent, exactly what a worker frozen by a long GC pause looks like to the database. Everything
 * else is real: the reaper requeues the job, the real Worker claims it as B and runs B's handler, which waits
 * until A has made its late write, so A writes while B still holds the job. That is the case only the token
 * check can catch: once B has finished, status = 'running' alone would also reject A.
 */
@SpringBootTest(properties = {
        "jobqueue.lease=1s",
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms",
        "jobqueue.worker.heartbeat-interval=300ms",
        "jobqueue.reaper.enabled=true",
        "jobqueue.reaper.interval=200ms"})
@Import({TestcontainersConfiguration.class, SlowWorkerFencingTest.Handlers.class})
class SlowWorkerFencingTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static volatile CountDownLatch bStarted;
        static volatile CountDownLatch aHasWritten;

        @Bean
        JobHandler workerBHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-slow";
                }

                public void handle(UUID jobId, JsonNode payload) throws InterruptedException {
                    bStarted.countDown();
                    aHasWritten.await(10, SECONDS); // B holds the job while A's late write lands
                }
            };
        }
    }

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    UUID id;
    final UUID tokenA = UUID.randomUUID();

    @BeforeEach
    void workerAClaimsTheJobAndThenFreezes() {
        Handlers.bStarted = new CountDownLatch(1);
        Handlers.aHasWritten = new CountDownLatch(1);
        id = jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, claim_token, locked_by, lease_expires_at)
                VALUES ('test-slow', '{}', 'running', 1, ?, 'worker-A', now() + interval '1 second')
                RETURNING id""", UUID.class, tokenA);
    }

    @AfterEach
    void cleanUp() {
        Handlers.aHasWritten.countDown(); // never leave B's handler blocked
        jdbc.update("DELETE FROM jobs");
    }

    /** The fields B's ownership is made of. lease_expires_at and updated_at are left out: B's own heartbeats move them. */
    private Map<String, Object> ownership() {
        return jdbc.queryForMap("""
                SELECT status, claim_token, locked_by, attempts, last_error, run_at, completed_at
                FROM jobs WHERE id = ?""", id);
    }

    private Map<String, Object> waitForBToHoldTheJob() throws InterruptedException {
        assertThat(Handlers.bStarted.await(10, SECONDS)).as("reaper requeued A's job and B started it").isTrue();
        Map<String, Object> b = ownership();
        assertThat(b).containsEntry("status", "running").containsEntry("attempts", 2);
        assertThat(b.get("claim_token")).as("B's own claim").isNotEqualTo(tokenA);
        assertThat((String) b.get("locked_by")).startsWith("worker-").isNotEqualTo("worker-A");
        return b;
    }

    private void lateWriteFromAIsRejected(Supplier<Boolean> lateWrite) throws InterruptedException {
        Map<String, Object> whileBHoldsIt = waitForBToHoldTheJob();

        boolean accepted = lateWrite.get(); // A wakes up, its handler done, and reports with its old token
        Map<String, Object> afterAsWrite = ownership(); // read before releasing B, or B may complete in between
        Handlers.aHasWritten.countDown();

        assertThat(accepted).as("A's late write accepted").isFalse();
        assertThat(afterAsWrite).as("B's row after A's late write").isEqualTo(whileBHoldsIt);

        // B still owns the job and finishes it normally.
        Map<String, Object> end = null;
        for (int i = 0; i < 100 && (end == null || !"completed".equals(end.get("status"))); i++) {
            Thread.sleep(50);
            end = ownership();
        }
        assertThat(end).containsEntry("status", "completed")
                .containsEntry("locked_by", whileBHoldsIt.get("locked_by"))
                .containsEntry("claim_token", whileBHoldsIt.get("claim_token"));
    }

    @Test
    void aSlowWorkersLateCompleteIsRejectedWhileTheNewOwnerRunsTheJob() throws Exception {
        // Without fencing this would mark B's still-running job completed.
        lateWriteFromAIsRejected(() -> jobQueue.complete(id, tokenA));
    }

    @Test
    void aSlowWorkersLateFailIsRejectedWhileTheNewOwnerRunsTheJob() throws Exception {
        // Without fencing this would put B's still-running job back in the queue with A's error.
        lateWriteFromAIsRejected(() -> jobQueue.fail(id, tokenA, 1, "java.io.IOException: SMTP timeout (after a long pause)"));
    }
}
