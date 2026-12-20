package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
@Transactional // MockMvc runs on the test thread, so the insert joins this transaction and is rolled back
class JobControllerTest {

    @Autowired
    MockMvcTester mvc;

    @Autowired
    JdbcTemplate jdbc;

    private MvcTestResult post(String body) {
        return mvc.post().uri("/jobs").contentType(MediaType.APPLICATION_JSON).content(body).exchange();
    }

    private MvcTestResult post(String key, String body) {
        return mvc.post().uri("/jobs").header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).content(body).exchange();
    }

    private int jobCount() {
        return jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class);
    }

    @Test
    void getReturnsStatusAttemptsAndLastError() {
        String location = post("""
                {"type": "send-email", "payload": {"to": "a@example.com"}}""").getResponse().getHeader("Location");
        String id = location.substring("/jobs/".length());
        // Simulate one failed attempt, as the worker will do in JQ-12.
        jdbc.update("UPDATE jobs SET attempts = 1, last_error = 'SMTP timeout' WHERE id = ?", UUID.fromString(id));

        MvcTestResult result = mvc.get().uri(location).exchange();

        assertThat(result).hasStatus(HttpStatus.OK);
        assertThat(result).bodyJson().extractingPath("$.id").isEqualTo(id);
        assertThat(result).bodyJson().extractingPath("$.status").isEqualTo("queued");
        assertThat(result).bodyJson().extractingPath("$.attempts").isEqualTo(1);
        assertThat(result).bodyJson().extractingPath("$.maxAttempts").isEqualTo(4);
        assertThat(result).bodyJson().extractingPath("$.lastError").isEqualTo("SMTP timeout");
        assertThat(result).bodyJson().extractingPath("$.runAt").asString().isNotBlank();
        assertThat(result).bodyJson().doesNotHavePath("$.payload");
    }

    @Autowired
    JobQueue jobQueue;

    @Test
    void priorityIsStoredAndShownAndDefaultsToZero() {
        String high = post("""
                {"type": "send-email", "payload": {}, "priority": 7}""").getResponse().getHeader("Location");
        String normal = post("""
                {"type": "send-email", "payload": {}}""").getResponse().getHeader("Location");

        assertThat(mvc.get().uri(high).exchange()).bodyJson().extractingPath("$.priority").isEqualTo(7);
        assertThat(mvc.get().uri(normal).exchange()).bodyJson().extractingPath("$.priority").isEqualTo(0);
    }

    @Test
    void priorityOutsideMinus100To100Returns400() {
        assertThat(post("""
                {"type": "send-email", "payload": {}, "priority": 101}""")).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(post("""
                {"type": "send-email", "payload": {}, "priority": -101}""")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void aJobScheduledForLaterIsStoredWithItsRunAtAndIsNotClaimedYet() {
        String runAt = OffsetDateTime.now().plusHours(1).toString();

        MvcTestResult result = post("""
                {"type": "send-reminder", "payload": {}, "runAt": "%s"}""".formatted(runAt));

        assertThat(result).hasStatus(HttpStatus.CREATED);
        String id = result.getResponse().getHeader("Location").substring("/jobs/".length());
        Double offBy = jdbc.queryForObject("SELECT abs(extract(epoch FROM run_at - ?::timestamptz)) FROM jobs WHERE id = ?",
                Double.class, runAt, UUID.fromString(id));
        assertThat(offBy).as("seconds between requested and stored runAt").isLessThan(0.001);
        assertThat(jobQueue.claim("w1", 10)).as("claimable before its run time").isEmpty();
    }

    @Test
    void aPastRunAtIsClampedToNowSoItCannotJumpTheQueue() {
        String location = post("""
                {"type": "send-reminder", "payload": {}, "runAt": "1970-01-01T00:00:00Z"}""").getResponse().getHeader("Location");

        assertThat(jdbc.queryForObject("SELECT run_at = now() FROM jobs WHERE id = ?", Boolean.class,
                UUID.fromString(location.substring("/jobs/".length())))).isTrue();
    }

    @Test
    void aRunAtThatIsNotAnIsoTimeWithAnOffsetReturns400() {
        assertThat(post("""
                {"type": "send-reminder", "payload": {}, "runAt": "tomorrow"}""")).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(post("""
                {"type": "send-reminder", "payload": {}, "runAt": "2027-01-01T09:00:00"}""")) // no zone: ambiguous
                .hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isZero();
    }

    @Test
    void getUnknownJobReturns404() {
        assertThat(mvc.get().uri("/jobs/" + UUID.randomUUID()).exchange()).hasStatus(HttpStatus.NOT_FOUND);
    }

    @Test
    void getWithMalformedIdReturns400() {
        assertThat(mvc.get().uri("/jobs/not-a-uuid").exchange()).hasStatus(HttpStatus.BAD_REQUEST);
    }

    /** A job in {@code status} that last changed {@code minutesAgo} minutes ago, after 4 of 4 attempts. */
    private UUID jobIn(String status, int minutesAgo) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, last_error, updated_at)
                VALUES ('send-email', '{}', ?, 4, 'java.io.IOException: SMTP refused', now() - ? * interval '1 minute')
                RETURNING id""", UUID.class, status, minutesAgo);
    }

    @Test
    void deadListShowsOnlyDeadJobsNewestFirst() {
        UUID older = jobIn("dead", 10);
        UUID newer = jobIn("dead", 1);
        jobIn("queued", 0);
        jobIn("completed", 0);

        MvcTestResult result = mvc.get().uri("/jobs/dead").exchange();

        assertThat(result).hasStatus(HttpStatus.OK);
        assertThat(result).bodyJson().extractingPath("$[*].id").asArray()
                .containsExactly(newer.toString(), older.toString());
        assertThat(result).bodyJson().extractingPath("$[0].lastError").isEqualTo("java.io.IOException: SMTP refused");
        assertThat(result).bodyJson().extractingPath("$[0].attempts").isEqualTo(4);
    }

    @Test
    void deadListHonoursAndValidatesTheLimit() {
        jobIn("dead", 2);
        jobIn("dead", 1);

        assertThat(mvc.get().uri("/jobs/dead?limit=1").exchange()).bodyJson().extractingPath("$.length()").isEqualTo(1);
        assertThat(mvc.get().uri("/jobs/dead?limit=0").exchange()).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(mvc.get().uri("/jobs/dead?limit=501").exchange()).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void replayPutsADeadJobBackInTheQueueWithItsAttemptsReset() {
        UUID id = jobIn("dead", 1);

        MvcTestResult result = mvc.post().uri("/jobs/" + id + "/replay").exchange();

        assertThat(result).hasStatus(HttpStatus.OK);
        assertThat(result).bodyJson().extractingPath("$.status").isEqualTo("queued");
        assertThat(result).bodyJson().extractingPath("$.attempts").isEqualTo(0);
        assertThat(result).bodyJson().extractingPath("$.lastError").isEqualTo("java.io.IOException: SMTP refused");
        assertThat(jdbc.queryForObject("SELECT run_at <= now() FROM jobs WHERE id = ?", Boolean.class, id))
                .as("due now").isTrue();
        assertThat(mvc.get().uri("/jobs/dead").exchange()).bodyJson().extractingPath("$.length()").isEqualTo(0);
    }

    @Test
    void replayOfAJobThatIsNotDeadReturns409AndChangesNothing() {
        UUID id = jobIn("completed", 1);

        assertThat(mvc.post().uri("/jobs/" + id + "/replay").exchange()).hasStatus(HttpStatus.CONFLICT);
        assertThat(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id)).isEqualTo("completed");
    }

    @Test
    void replayOfAnUnknownJobReturns404() {
        assertThat(mvc.post().uri("/jobs/" + UUID.randomUUID() + "/replay").exchange()).hasStatus(HttpStatus.NOT_FOUND);
    }

    @Test
    void repeatedKeyReturnsTheExistingJobAndCreatesOneRow() {
        String body = """
                {"type": "send-email", "payload": {"to": "a@example.com", "order": 42}}""";
        MvcTestResult first = post("order-42", body);
        MvcTestResult second = post("order-42", body);

        assertThat(first).hasStatus(HttpStatus.CREATED);
        assertThat(second).hasStatus(HttpStatus.OK);
        assertThat(second.getResponse().getHeader("Location")).isEqualTo(first.getResponse().getHeader("Location"));
        assertThat(jobCount()).isEqualTo(1);
    }

    @Test
    void repeatWithKeysInAnotherOrderCountsAsTheSamePayload() {
        post("order-42", """
                {"type": "send-email", "payload": {"to": "a@example.com", "order": 42}}""");
        assertThat(post("order-42", """
                {"type": "send-email", "payload": {"order": 42,   "to": "a@example.com"}}"""))
                .hasStatus(HttpStatus.OK);
        assertThat(jobCount()).isEqualTo(1);
    }

    @Test
    void sameKeyWithADifferentPayloadReturns409AndKeepsTheOriginal() {
        post("order-42", """
                {"type": "send-email", "payload": {"to": "a@example.com"}}""");
        assertThat(post("order-42", """
                {"type": "send-email", "payload": {"to": "b@example.com"}}"""))
                .hasStatus(HttpStatus.CONFLICT);
        assertThat(jdbc.queryForObject("SELECT payload->>'to' FROM jobs", String.class)).isEqualTo("a@example.com");
    }

    @Test
    void requestsWithoutAKeyAlwaysCreateNewJobs() {
        String body = """
                {"type": "send-email", "payload": {}}""";
        assertThat(post(body)).hasStatus(HttpStatus.CREATED);
        assertThat(post(body)).hasStatus(HttpStatus.CREATED);
        assertThat(jobCount()).isEqualTo(2);
    }

    @Test
    void emptyOrOverlongKeyReturns400() {
        String body = """
                {"type": "send-email", "payload": {}}""";
        assertThat(post("", body)).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(post("k".repeat(201), body)).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(jobCount()).isZero();
    }

    @Test
    void validRequestReturns201WithJobIdAndStoresAQueuedJob() {
        MvcTestResult result = post("""
                {"type": "send-email", "payload": {"to": "a@example.com"}}""");

        assertThat(result).hasStatus(HttpStatus.CREATED);
        String id = result.getResponse().getHeader("Location").substring("/jobs/".length());
        assertThat(result).bodyJson().extractingPath("$.id").isEqualTo(id);
        assertThat(result).bodyJson().extractingPath("$.status").isEqualTo("queued");

        Map<String, Object> row = jdbc.queryForMap(
                "SELECT type, payload::text AS payload, status, attempts FROM jobs WHERE id = ?", UUID.fromString(id));
        assertThat(row).containsEntry("type", "send-email")
                .containsEntry("payload", "{\"to\": \"a@example.com\"}")
                .containsEntry("status", "queued")
                .containsEntry("attempts", 0);
    }

    @Test
    void missingTypeReturns400() {
        assertThat(post("""
                {"payload": {}}""")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void blankTypeReturns400() {
        assertThat(post("""
                {"type": "  ", "payload": {}}""")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void missingOrNullPayloadReturns400() {
        assertThat(post("""
                {"type": "send-email"}""")).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(post("""
                {"type": "send-email", "payload": null}""")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void payloadThatIsNotAnObjectReturns400() {
        assertThat(post("""
                {"type": "send-email", "payload": [1, 2]}""")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void malformedJsonReturns400() {
        assertThat(post("{\"type\": \"send-email\", ")).hasStatus(HttpStatus.BAD_REQUEST);
    }

    @Test
    void payloadOver2MbReturns413AndStoresNothing() {
        String big = "x".repeat(JobQueue.MAX_PAYLOAD_BYTES);
        assertThat(post("{\"type\": \"send-email\", \"payload\": {\"data\": \"" + big + "\"}}"))
                .hasStatus(HttpStatus.CONTENT_TOO_LARGE);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isZero();
    }

    @Test
    void rejectedRequestStoresNothing() {
        post("""
                {"type": "", "payload": {}}""");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isZero();
    }
}
