package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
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

/**
 * JQ-23: running the same job twice produces one side effect. The side effect here is a row in a receipts table,
 * written in the same transaction as the marker. Not @Transactional: the concurrency test needs real commits.
 */
@SpringBootTest(properties = {
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=1",
        "jobqueue.worker.poll-interval=50ms"})
@Import({TestcontainersConfiguration.class, SideEffectsTest.Handlers.class})
class SideEffectsTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final AtomicInteger handlerRuns = new AtomicInteger();

        /** What a real handler looks like: the effect goes through SideEffects.once. */
        @Bean
        JobHandler receiptHandler(SideEffects sideEffects, JdbcTemplate jdbc) {
            return new JobHandler() {
                public String type() {
                    return "test-receipt";
                }

                public void handle(UUID jobId, JsonNode payload) throws Exception {
                    handlerRuns.incrementAndGet();
                    sideEffects.once(jobId, "send-receipt",
                            () -> jdbc.update("INSERT INTO test_receipts (job_id) VALUES (?)", jobId));
                }
            };
        }
    }

    @Autowired
    SideEffects sideEffects;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void receiptsTable() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS test_receipts (job_id uuid NOT NULL, sent_at timestamptz NOT NULL DEFAULT now())");
    }

    @AfterEach
    void cleanUp() {
        Handlers.handlerRuns.set(0);
        jdbc.update("DELETE FROM test_receipts");
        jdbc.update("DELETE FROM jobs"); // cascades to job_side_effects
    }

    /** A finished job (the worker ignores it); the markers need a job row to point at. */
    private UUID job() {
        return jdbc.queryForObject("INSERT INTO jobs (type, payload, status) VALUES ('other', '{}', 'completed') RETURNING id", UUID.class);
    }

    private int receipts(UUID jobId) {
        return jdbc.queryForObject("SELECT count(*) FROM test_receipts WHERE job_id = ?", Integer.class, jobId);
    }

    private SideEffects.Effect sendReceipt(UUID jobId) {
        return () -> jdbc.update("INSERT INTO test_receipts (job_id) VALUES (?)", jobId);
    }

    @Test
    void runningTheSameJobTwiceProducesOneSideEffect() throws Exception {
        UUID id = job();

        assertThat(sideEffects.once(id, "send-receipt", sendReceipt(id))).as("first run").isTrue();
        assertThat(sideEffects.once(id, "send-receipt", sendReceipt(id))).as("second run").isFalse();

        assertThat(receipts(id)).isEqualTo(1);
    }

    @Test
    void tenConcurrentRunsOfOneJobProduceOneSideEffect() throws Exception {
        UUID id = job();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> runs = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(10)) {
            for (int i = 0; i < 10; i++) {
                runs.add(pool.submit(() -> {
                    start.await();
                    return sideEffects.once(id, "send-receipt", sendReceipt(id));
                }));
            }
            start.countDown();
            int ran = 0;
            for (Future<Boolean> run : runs) {
                ran += run.get() ? 1 : 0;
            }
            assertThat(ran).as("runs that did the effect").isEqualTo(1);
        }
        assertThat(receipts(id)).isEqualTo(1);
    }

    @Test
    void aFailedEffectRollsBackItsMarkerSoTheRetryDoesIt() throws Exception {
        UUID id = job();

        // The receipt row is written, then the effect fails with a checked exception: both must roll back.
        assertThatThrownBy(() -> sideEffects.once(id, "send-receipt", () -> {
            sendReceipt(id).run();
            throw new IOException("SMTP timeout");
        })).isInstanceOf(IOException.class);
        assertThat(receipts(id)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_side_effects WHERE job_id = ?", Integer.class, id)).isZero();

        assertThat(sideEffects.once(id, "send-receipt", sendReceipt(id))).as("retry").isTrue();
        assertThat(receipts(id)).isEqualTo(1);
    }

    @Test
    void eachNamedEffectOfAJobRunsOnce() throws Exception {
        UUID id = job();
        AtomicInteger charges = new AtomicInteger();

        sideEffects.once(id, "charge-card", charges::incrementAndGet);
        sideEffects.once(id, "send-receipt", sendReceipt(id));
        sideEffects.once(id, "charge-card", charges::incrementAndGet);

        assertThat(charges.get()).isEqualTo(1);
        assertThat(receipts(id)).isEqualTo(1);
    }

    @Test
    void aJobRedeliveredToTheWorkerRunsItsHandlerTwiceButSendsOneReceipt() throws Exception {
        UUID id = jdbc.queryForObject("INSERT INTO jobs (type, payload) VALUES ('test-receipt', '{}') RETURNING id", UUID.class);
        awaitCompleted(id);

        // Redeliver it, as after a crash between the side effect and complete(): the worker runs the handler again.
        jdbc.update("UPDATE jobs SET status = 'queued', run_at = now() WHERE id = ?", id);
        awaitCompleted(id);

        assertThat(Handlers.handlerRuns.get()).as("handler runs").isEqualTo(2);
        assertThat(receipts(id)).as("receipts sent").isEqualTo(1);
    }

    private void awaitCompleted(UUID id) throws InterruptedException {
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (System.nanoTime() < deadline
                && !"completed".equals(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id))) {
            Thread.sleep(50);
        }
        assertThat(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id)).isEqualTo("completed");
    }
}
