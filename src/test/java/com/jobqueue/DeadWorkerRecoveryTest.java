package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;

/**
 * JQ-16: a job claimed by a worker that then died (no heartbeats, never completes) is picked up again by a live worker.
 * Short lease (1 s) and reaper interval (300 ms); the 5 s poll proves the live worker is woken by the reaper's NOTIFY.
 */
@SpringBootTest(properties = {
        "jobqueue.lease=1s",
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=5s",
        "jobqueue.worker.heartbeat-interval=300ms",
        "jobqueue.reaper.enabled=true",
        "jobqueue.reaper.interval=300ms"})
@Import({TestcontainersConfiguration.class, DeadWorkerRecoveryTest.Handlers.class})
class DeadWorkerRecoveryTest {

    static final Duration LEASE = Duration.ofSeconds(1), REAPER_INTERVAL = Duration.ofMillis(300);

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final BlockingQueue<UUID> ran = new LinkedBlockingQueue<>();

        @Bean
        JobHandler recordingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-recover";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    ran.add(jobId);
                }
            };
        }
    }

    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void cleanUp() {
        Handlers.ran.clear();
        jdbc.update("DELETE FROM jobs");
    }

    @Test
    void aJobWhoseWorkerDiedMidRunIsPickedUpAgain() throws Exception {
        // What a claim leaves behind: running, attempt 1, a token, an owner and a fresh lease. Then that worker dies.
        long start = System.nanoTime();
        UUID id = jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, claim_token, locked_by, lease_expires_at)
                VALUES ('test-recover', '{}', 'running', 1, gen_random_uuid(), 'worker-killed-1-0', now() + ? * interval '1 millisecond')
                RETURNING id""", UUID.class, LEASE.toMillis());

        UUID ran = Handlers.ran.poll(5, SECONDS);
        Duration took = Duration.ofNanos(System.nanoTime() - start);
        System.out.println("job " + id + " picked up again after " + took.toMillis() + " ms (lease " + LEASE.toMillis() + " ms)");

        assertThat(ran).as("picked up by the live worker").isEqualTo(id);
        // The lease must run out first, then the reaper's next pass; allow one more interval for scheduling.
        assertThat(took).isGreaterThanOrEqualTo(LEASE).isLessThan(LEASE.plus(REAPER_INTERVAL.multipliedBy(3)));

        for (int i = 0; i < 50 && !"completed".equals(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id)); i++) {
            Thread.sleep(100);
        }
        Map<String, Object> row = jdbc.queryForMap("SELECT status, attempts, locked_by, last_error FROM jobs WHERE id = ?", id);
        assertThat(row).containsEntry("status", "completed").containsEntry("attempts", 2);
        assertThat((String) row.get("locked_by")).isNotEqualTo("worker-killed-1-0");
        assertThat((String) row.get("last_error")).contains("worker-killed-1-0");
    }
}
