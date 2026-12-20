package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Transactional // single thread, so claim and the transitions join this transaction and roll back after
class CompleteFailTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    private UUID claimOne() {
        jobQueue.enqueue("send-email", new JsonMapper().readTree("{}"), null);
        return jobQueue.claim("w1", 1).getFirst().id();
    }

    /** The claim token currently on the row: the one this test's own claim holds. */
    private UUID token(UUID id) {
        return jdbc.queryForObject("SELECT claim_token FROM jobs WHERE id = ?", UUID.class, id);
    }

    private Map<String, Object> row(UUID id) {
        return jdbc.queryForMap("SELECT status, attempts, last_error, completed_at FROM jobs WHERE id = ?", id);
    }

    @Test
    void completeMovesRunningToCompletedAndKeepsTheAttempt() {
        UUID id = claimOne();

        assertThat(jobQueue.complete(id, token(id))).isTrue();

        Map<String, Object> row = row(id);
        assertThat(row).containsEntry("status", "completed").containsEntry("attempts", 1);
        assertThat(row.get("completed_at")).isNotNull();
    }

    @Test
    void failRequeuesWithTheErrorAndBacksOffBeforeTheNextAttempt() {
        UUID id = claimOne();

        assertThat(jobQueue.fail(id, token(id), 1, "java.io.IOException: SMTP timeout")).isTrue();

        assertThat(row(id)).containsEntry("status", "queued")
                .containsEntry("attempts", 1)
                .containsEntry("last_error", "java.io.IOException: SMTP timeout");
        // After attempt 1: base 5 s with equal jitter, so the retry waits 2.5–5 s.
        Double waitSeconds = jdbc.queryForObject(
                "SELECT extract(epoch FROM run_at - now()) FROM jobs WHERE id = ?", Double.class, id);
        assertThat(waitSeconds).isBetween(2.5, 5.0);
        assertThat(jobQueue.claim("w2", 1)).as("not claimable during the backoff").isEmpty();

        jdbc.update("UPDATE jobs SET run_at = now() WHERE id = ?", id); // fast-forward past the backoff
        assertThat(jobQueue.claim("w2", 1).getFirst()).satisfies(again -> {
            assertThat(again.id()).isEqualTo(id);
            assertThat(again.attempts()).isEqualTo(2);
        });
    }

    @Test
    void theLastAttemptsFailureMovesTheJobToDeadAndKeepsTheError() {
        UUID id = claimOne();
        jdbc.update("UPDATE jobs SET max_attempts = 2 WHERE id = ?", id);

        jobQueue.fail(id, token(id), 1, "java.io.IOException: SMTP timeout");
        assertThat(row(id)).containsEntry("status", "queued");

        jdbc.update("UPDATE jobs SET run_at = now() WHERE id = ?", id); // fast-forward past the backoff
        assertThat(jobQueue.claim("w2", 1).getFirst().attempts()).isEqualTo(2);
        jobQueue.fail(id, token(id), 2, "java.io.IOException: SMTP refused");

        assertThat(row(id)).containsEntry("status", "dead")
                .containsEntry("attempts", 2)
                .containsEntry("last_error", "java.io.IOException: SMTP refused");
        assertThat(jdbc.queryForObject("SELECT run_at <= now() FROM jobs WHERE id = ?", Boolean.class, id))
                .as("a dead job shows no future retry time").isTrue();
        jdbc.update("UPDATE jobs SET run_at = now() - interval '1 hour' WHERE id = ?", id);
        assertThat(jobQueue.claim("w3", 1)).as("a dead job is never claimed").isEmpty();
    }

    @Test
    void deadLetterMovesTheJobToDeadAtOnce() {
        UUID id = claimOne();

        assertThat(jobQueue.deadLetter(id, token(id), "com.jobqueue.NonRetryableJobException: unknown template")).isTrue();

        assertThat(row(id)).containsEntry("status", "dead")
                .containsEntry("attempts", 1)
                .containsEntry("last_error", "com.jobqueue.NonRetryableJobException: unknown template");
    }

    @Test
    void aVeryLongErrorIsCut() {
        UUID id = claimOne();
        jobQueue.fail(id, token(id), 1, "x".repeat(10_000));
        assertThat((String) row(id).get("last_error")).hasSize(JobQueue.MAX_ERROR_CHARS);
    }

    @Test
    void aJobThatIsNoLongerRunningIsLeftUnchanged() {
        UUID id = claimOne();
        jobQueue.complete(id, token(id));

        assertThat(jobQueue.complete(id, token(id))).isFalse();
        assertThat(jobQueue.fail(id, token(id), 1, "late failure")).isFalse();
        assertThat(row(id)).containsEntry("status", "completed").containsEntry("last_error", null);
    }
}
