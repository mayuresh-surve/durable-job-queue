package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * JQ-21: worker A claims a job, stalls past its lease, the reaper requeues it and worker B claims it.
 * Every write A then sends with its old token must be rejected and leave B's row exactly as it was.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Transactional // single thread: every call joins this transaction and is rolled back after
class FencingTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    UUID id;
    UUID staleToken; // worker A's
    UUID liveToken;  // worker B's

    @BeforeEach
    void aStalledWorkerLostItsJobToAnother() {
        jobQueue.enqueue("send-email", new JsonMapper().readTree("{}"), null);
        JobQueue.ClaimedJob a = jobQueue.claim("worker-A", 1).getFirst();
        id = a.id();
        staleToken = a.claimToken();

        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = ?", id); // A stalls
        assertThat(jobQueue.reapExpired()).isEqualTo(1);
        jdbc.update("UPDATE jobs SET run_at = now() WHERE id = ?", id);

        JobQueue.ClaimedJob b = jobQueue.claim("worker-B", 1).getFirst();
        assertThat(b.id()).isEqualTo(id);
        liveToken = b.claimToken();
        assertThat(liveToken).isNotEqualTo(staleToken);
    }

    /** The whole row as JSON, to prove a rejected write changed nothing at all. */
    private String row() {
        return jdbc.queryForObject("SELECT to_jsonb(j)::text FROM jobs j WHERE id = ?", String.class, id);
    }

    private void assertRejectedAndRowUnchanged(Supplier<Boolean> staleWrite) {
        String before = row();
        assertThat(staleWrite.get()).as("stale write rejected").isFalse();
        assertThat(row()).as("row unchanged").isEqualTo(before);
    }

    @Test
    void aStaleCompleteIsRejectedAndTheRowIsUnchanged() {
        assertRejectedAndRowUnchanged(() -> jobQueue.complete(id, staleToken));
    }

    @Test
    void aStaleHeartbeatDoesNotExtendTheNewOwnersLease() {
        assertRejectedAndRowUnchanged(() -> jobQueue.heartbeat(id, staleToken));
    }

    @Test
    void aStaleFailDoesNotRequeueTheNewOwnersJob() {
        assertRejectedAndRowUnchanged(() -> jobQueue.fail(id, staleToken, 1, "java.io.IOException: late failure"));
    }

    @Test
    void aStaleDeadLetterIsRejected() {
        assertRejectedAndRowUnchanged(() -> jobQueue.deadLetter(id, staleToken, "late permanent failure"));
    }

    @Test
    void aStaleReleaseOnShutdownDoesNotGiveAwayTheNewOwnersJob() {
        assertRejectedAndRowUnchanged(() -> jobQueue.release(id, staleToken));
    }

    @Test
    void theNewOwnerCanStillFinishTheJob() {
        assertThat(jobQueue.complete(id, liveToken)).isTrue();
        assertThat(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id)).isEqualTo("completed");
    }

    @Test
    void aSecondCompleteOrALateFailFromTheSameWorkerChangesNothing() {
        jobQueue.complete(id, liveToken);

        assertRejectedAndRowUnchanged(() -> jobQueue.complete(id, liveToken));
        assertRejectedAndRowUnchanged(() -> jobQueue.fail(id, liveToken, 2, "late failure")); // would requeue a finished job
    }

    @Test
    void anExpiredButUnreapedLeaseIsStillHonoured() {
        // Decided 2026-12-20 (design.md §6): the token proves ownership; the lease only lets the reaper take the job.
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = ?", id);

        assertThat(jobQueue.heartbeat(id, liveToken)).isTrue();
        assertThat(jobQueue.complete(id, liveToken)).isTrue();
    }
}
