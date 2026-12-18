package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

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
