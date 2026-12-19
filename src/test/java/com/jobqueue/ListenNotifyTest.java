package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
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
import tools.jackson.databind.json.JsonMapper;

/** JQ-45: the real 5 s poll interval, so a job that starts much sooner was woken by NOTIFY. */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=2",
        "jobqueue.worker.poll-interval=5s"})
@Import({TestcontainersConfiguration.class, ListenNotifyTest.Handlers.class})
class ListenNotifyTest {

    static final Duration WELL_BEFORE_POLL = Duration.ofSeconds(2);

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final BlockingQueue<UUID> ran = new LinkedBlockingQueue<>();

        @Bean
        JobHandler recordingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-notify";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    ran.add(jobId);
                }
            };
        }
    }

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void listenerIsConnectedAndWorkersAreIdle() throws InterruptedException {
        awaitListeners(1);
        Thread.sleep(300); // let the workers finish their first empty claim and start waiting
    }

    @AfterEach
    void cleanUp() {
        Handlers.ran.clear();
        jdbc.update("DELETE FROM jobs");
    }

    private int listeners() {
        return jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE application_name = ?",
                Integer.class, Worker.LISTENER_APP_NAME);
    }

    private void awaitListeners(int expected) throws InterruptedException {
        for (int i = 0; i < 200 && listeners() != expected; i++) {
            Thread.sleep(50);
        }
        assertThat(listeners()).as("listener connections").isEqualTo(expected);
    }

    /** Enqueues a job and returns how long it took to reach the handler, or null if it did not within the timeout. */
    private Duration enqueueAndTime(long timeoutSeconds) throws InterruptedException {
        long start = System.nanoTime();
        UUID id = jobQueue.enqueue("test-notify", new JsonMapper().readTree("{}"), null).id();
        UUID ran = Handlers.ran.poll(timeoutSeconds, SECONDS);
        if (ran == null) {
            return null;
        }
        assertThat(ran).isEqualTo(id);
        Duration took = Duration.ofNanos(System.nanoTime() - start);
        System.out.println("job " + id + " reached its handler after " + took.toMillis() + " ms");
        return took;
    }

    @Test
    void aNewJobStartsWellBeforeThePollInterval() throws InterruptedException {
        assertThat(enqueueAndTime(5)).isNotNull().isLessThan(WELL_BEFORE_POLL);
    }

    @Test
    void withTheListenerDroppedJobsStillRunViaThePollAndTheListenerComesBack() throws InterruptedException {
        jdbc.queryForList("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = ?",
                Worker.LISTENER_APP_NAME);
        awaitListeners(0);

        // No listener: nothing wakes the workers, so the job waits for the 5 s poll.
        assertThat(enqueueAndTime(8)).as("ran via the poll").isNotNull();

        // The listener reconnects after one poll interval, and NOTIFY is fast again.
        awaitListeners(1);
        Thread.sleep(300);
        assertThat(enqueueAndTime(5)).isNotNull().isLessThan(WELL_BEFORE_POLL);
    }
}
