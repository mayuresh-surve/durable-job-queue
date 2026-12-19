package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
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
 * JQ-13: the real Worker (claim → handler → complete) with 20 threads over 10,000 jobs.
 * Every job must reach its handler exactly once and end completed after one attempt.
 * Timings from this test are not benchmarks: they include test setup and a shared laptop or CI runner.
 */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=20",
        "jobqueue.worker.poll-interval=50ms"})
@Import({TestcontainersConfiguration.class, WorkerConcurrencyTest.Counting.class})
class WorkerConcurrencyTest {

    static final int JOBS = 10_000;

    @TestConfiguration(proxyBeanMethods = false)
    static class Counting {
        static final Map<UUID, AtomicInteger> runs = new ConcurrentHashMap<>();

        @Bean
        JobHandler countingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-count";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    runs.computeIfAbsent(jobId, id -> new AtomicInteger()).incrementAndGet();
                }
            };
        }
    }

    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void cleanUp() {
        Counting.runs.clear();
        jdbc.update("DELETE FROM jobs");
    }

    private int completed() {
        return jdbc.queryForObject("SELECT count(*) FROM jobs WHERE status = 'completed'", Integer.class);
    }

    @Test
    void twentyWorkersRunTenThousandJobsEachExactlyOnce() throws InterruptedException {
        jdbc.update("INSERT INTO jobs (type, payload) SELECT 'test-count', '{}' FROM generate_series(1, ?)", JOBS);

        long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
        while (completed() < JOBS && System.nanoTime() < deadline) {
            Thread.sleep(200);
        }

        assertThat(completed()).as("jobs completed").isEqualTo(JOBS);
        assertThat(Counting.runs).as("distinct jobs that reached the handler").hasSize(JOBS);
        assertThat(Counting.runs.values()).as("handler runs per job").allSatisfy(n -> assertThat(n.get()).isEqualTo(1));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE attempts <> 1", Integer.class))
                .as("jobs claimed more than once").isZero();
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT locked_by) FROM jobs", Integer.class))
                .as("workers that took part").isGreaterThan(1);
    }
}
