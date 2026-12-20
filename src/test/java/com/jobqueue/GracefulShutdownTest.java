package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * JQ-20: Worker.stop() is what Spring calls on SIGTERM. Grace is 1 s here.
 * Each test stops the worker, so each gets a fresh context.
 */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms",
        "jobqueue.worker.shutdown-grace=1s"})
@Import({TestcontainersConfiguration.class, GracefulShutdownTest.Handlers.class})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class GracefulShutdownTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        @Bean
        JobHandler waitingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-wait";
                }

                public void handle(UUID jobId, JsonNode payload) throws InterruptedException {
                    Thread.sleep(payload.get("millis").asLong());
                }
            };
        }
    }

    @Autowired
    Worker worker;

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    private UUID startJob(long millis) throws InterruptedException {
        UUID id = jobQueue.enqueue("test-wait", new JsonMapper().readTree("{\"millis\": " + millis + "}"), null).id();
        for (int i = 0; i < 100 && !"running".equals(status(id)); i++) {
            Thread.sleep(20);
        }
        assertThat(status(id)).as("job started").isEqualTo("running");
        return id;
    }

    private String status(UUID id) {
        return jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id);
    }

    private Duration timeStop() {
        long start = System.nanoTime();
        worker.stop();
        return Duration.ofNanos(System.nanoTime() - start);
    }

    @Test
    void aJobThatEndsWithinTheGraceFinishesAndCompletes() throws Exception {
        UUID id = startJob(300);

        timeStop();

        assertThat(status(id)).isEqualTo("completed");
    }

    @Test
    void aJobStillRunningAfterTheGraceIsReleasedNotLeftRunningOrFailed() throws Exception {
        UUID id = startJob(10_000);

        Duration took = timeStop();

        Map<String, Object> row = jdbc.queryForMap("SELECT status, attempts, last_error, run_at <= now() AS due FROM jobs WHERE id = ?", id);
        assertThat(row).containsEntry("status", "queued")
                .containsEntry("attempts", 1)       // the attempt stays counted (design.md §14)
                .containsEntry("last_error", null)  // the interrupt we caused is not recorded as a failure
                .containsEntry("due", true);
        assertThat(took).as("stop waited for the grace, not for the 10 s job")
                .isGreaterThanOrEqualTo(Duration.ofSeconds(1)).isLessThan(Duration.ofSeconds(4));
    }

    @Test
    void anIdleWorkerStopsAtOnce() {
        assertThat(timeStop()).isLessThan(Duration.ofMillis(500));
    }
}
