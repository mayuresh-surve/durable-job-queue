package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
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

/** JQ-15: a short lease (2 s) and a job that runs 5 s, so without heartbeats the lease would expire mid-run. */
@SpringBootTest(properties = {
        "jobqueue.lease=2s",
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms",
        "jobqueue.worker.heartbeat-interval=500ms"})
@Import({TestcontainersConfiguration.class, HeartbeatTest.Handlers.class})
class HeartbeatTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static volatile CountDownLatch started = new CountDownLatch(1);

        @Bean
        JobHandler slowHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-slow";
                }

                public void handle(UUID jobId, JsonNode payload) throws InterruptedException {
                    started.countDown();
                    Thread.sleep(5_000);
                }
            };
        }
    }

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void cleanUp() {
        Handlers.started = new CountDownLatch(1);
        jdbc.update("DELETE FROM jobs");
    }

    private Map<String, Object> row(UUID id) {
        return jdbc.queryForMap("SELECT status, lease_expires_at, lease_expires_at > now() AS lease_live FROM jobs WHERE id = ?", id);
    }

    @Test
    void aLongJobKeepsItsLeasePastTheOriginalExpiry() throws Exception {
        UUID id = jobQueue.enqueue("test-slow", new JsonMapper().readTree("{}"), null).id();
        assertThat(Handlers.started.await(5, SECONDS)).as("handler started").isTrue();
        Timestamp originalExpiry = (Timestamp) row(id).get("lease_expires_at");

        Thread.sleep(3_000); // 1 s past the original 2 s lease

        Map<String, Object> mid = row(id);
        assertThat(mid).containsEntry("status", "running").containsEntry("lease_live", true);
        assertThat((Timestamp) mid.get("lease_expires_at")).isAfter(originalExpiry);
        assertThat(jdbc.queryForObject("SELECT now() > ?", Boolean.class, originalExpiry))
                .as("we are past the original expiry").isTrue();

        for (int i = 0; i < 100 && !"completed".equals(row(id).get("status")); i++) {
            Thread.sleep(100);
        }
        assertThat(row(id)).containsEntry("status", "completed");
    }

    @Test
    void heartbeatOnAJobThatIsNoLongerRunningChangesNothing() {
        UUID id = jdbc.queryForObject(
                "INSERT INTO jobs (type, payload, status) VALUES ('other', '{}', 'completed') RETURNING id", UUID.class);
        assertThat(jobQueue.heartbeat(id, UUID.randomUUID())).isFalse();
        assertThat(row(id).get("lease_expires_at")).isNull();
    }
}
