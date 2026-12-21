package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * JQ-26: every log line about a job can be found by its id. Captures what Logback receives and checks the MDC,
 * which is what the JSON encoder turns into the top-level jobId, jobType and attempt fields.
 */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms",
        "jobqueue.retry.base=50ms",
        "jobqueue.retry.cap=100ms"})
@Import({TestcontainersConfiguration.class, JobLogTest.Handlers.class})
class JobLogTest {

    static final String HANDLER_LINE = "flaky handler working"; // has no job id in its text: only the MDC can tie it to the job

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final AtomicBoolean failed = new AtomicBoolean();

        @Bean
        JobHandler flakyHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-log-flaky";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    LoggerFactory.getLogger("test.handler").info(HANDLER_LINE);
                    if (failed.compareAndSet(false, true)) {
                        throw new IllegalStateException("first attempt fails");
                    }
                }
            };
        }
    }

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    private final ListAppender<ILoggingEvent> captured = new ListAppender<>();
    private final Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);

    @BeforeEach
    void capture() {
        captured.start();
        root.addAppender(captured);
    }

    @AfterEach
    void cleanUp() {
        root.detachAppender(captured);
        Handlers.failed.set(false);
        jdbc.update("DELETE FROM jobs");
    }

    @Test
    void everyLineOfARetriedJobCarriesItsIdTypeAndAttempt() throws Exception {
        UUID id = jobQueue.enqueue("test-log-flaky", new JsonMapper().readTree("{}"), null).id();

        await(e -> e.getFormattedMessage().startsWith("completed job " + id));

        List<ILoggingEvent> forJob = linesFor(id);
        assertThat(forJob).extracting(ILoggingEvent::getFormattedMessage)
                .anyMatch(m -> m.startsWith("claimed job " + id) && m.endsWith("attempt 1 of 4"))
                .anyMatch(m -> m.startsWith("job " + id + " of type test-log-flaky failed on attempt 1 of 4"))
                .anyMatch(m -> m.startsWith("claimed job " + id) && m.endsWith("attempt 2 of 4"))
                .anyMatch(m -> m.startsWith("completed job " + id));
        assertThat(forJob).filteredOn(e -> e.getFormattedMessage().equals(HANDLER_LINE))
                .extracting(e -> e.getMDCPropertyMap().get(JobLog.ATTEMPT))
                .as("the handler's own lines, one per attempt").containsExactly("1", "2");
        assertThat(forJob).allSatisfy(e -> assertThat(e.getMDCPropertyMap()).containsEntry(JobLog.JOB_TYPE, "test-log-flaky"));
        assertEveryLineNamingTheJobCarriesItsId(id);
    }

    @Test
    void theReapersLineForAJobCarriesItsId() {
        UUID id = jdbc.queryForObject("""
                INSERT INTO jobs (type, payload, status, attempts, max_attempts, claim_token, locked_by, lease_expires_at)
                VALUES ('test-log-flaky', '{}', 'running', 2, 2, gen_random_uuid(), 'worker-gone', now() - interval '1 second')
                RETURNING id""", UUID.class);

        new Reaper(jobQueue, new SimpleMeterRegistry()).reap(); // the scheduled reaper is off in tests; no attempts left, so it goes dead and no worker here claims it

        assertThat(linesFor(id)).singleElement().satisfies(e -> {
            assertThat(e.getFormattedMessage()).isEqualTo("reaped job " + id + " of type test-log-flaky: its lease expired on attempt 2; now dead");
            assertThat(e.getMDCPropertyMap()).containsEntry(JobLog.ATTEMPT, "2");
        });
        assertEveryLineNamingTheJobCarriesItsId(id);
    }

    @Test
    void anOutcomeThatCannotBeSavedIsLoggedUnderTheJobsId() throws Exception {
        Handlers.failed.set(true); // the handler succeeds first time; only saving 'completed' fails, as if the database went away
        jdbc.execute("ALTER TABLE jobs ADD CONSTRAINT test_no_completed CHECK (status <> 'completed') NOT VALID");
        try {
            UUID id = jobQueue.enqueue("test-log-flaky", new JsonMapper().readTree("{}"), null).id();

            await(e -> e.getFormattedMessage().startsWith("could not record the outcome of job " + id));

            assertEveryLineNamingTheJobCarriesItsId(id);
            assertThat(events()).extracting(ILoggingEvent::getFormattedMessage).noneMatch(m -> m.contains("failed to claim"));
        } finally {
            jdbc.execute("ALTER TABLE jobs DROP CONSTRAINT test_no_completed");
        }
    }

    /** The other direction: no line that mentions the job in its text is missing the field. */
    private void assertEveryLineNamingTheJobCarriesItsId(UUID id) {
        assertThat(events()).filteredOn(e -> e.getFormattedMessage().contains(id.toString()))
                .isNotEmpty()
                .allSatisfy(e -> assertThat(e.getMDCPropertyMap()).containsEntry(JobLog.JOB_ID, id.toString()));
    }

    private List<ILoggingEvent> linesFor(UUID id) {
        return events().stream().filter(e -> id.toString().equals(e.getMDCPropertyMap().get(JobLog.JOB_ID))).toList();
    }

    private List<ILoggingEvent> events() {
        synchronized (captured) { // AppenderBase appends under this lock
            return List.copyOf(captured.list);
        }
    }

    private void await(Predicate<ILoggingEvent> line) throws InterruptedException {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(10));
        while (events().stream().noneMatch(line)) {
            assertThat(Instant.now()).as("log line within 10 s").isBefore(deadline);
            Thread.sleep(20);
        }
    }
}
