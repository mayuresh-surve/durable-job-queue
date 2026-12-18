package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/** Not @Transactional: these tests need real commits and rollbacks, so they clean up after themselves. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class JobQueueTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    private final JsonMapper json = new JsonMapper();

    @AfterEach
    void cleanUp() {
        jdbc.update("DELETE FROM jobs");
    }

    private int count(UUID id) {
        return jdbc.queryForObject("SELECT count(*) FROM jobs WHERE id = ?", Integer.class, id);
    }

    @Test
    void enqueueRollsBackWithTheCallersTransaction() {
        UUID id = tx.execute(status -> {
            UUID jobId = jobQueue.enqueue("send-email", json.readTree("{\"order\": 42}"), null).id();
            status.setRollbackOnly(); // e.g. the caller's order insert failed
            return jobId;
        });
        assertThat(count(id)).isZero();
    }

    @Test
    void enqueueCommitsWithTheCallersTransaction() {
        UUID id = tx.execute(status -> jobQueue.enqueue("send-email", json.readTree("{\"order\": 42}"), null).id());
        assertThat(count(id)).isEqualTo(1);
    }

    @Test
    void concurrentRequestsWithOneKeyCreateOneJob() throws Exception {
        int threads = 10;
        CountDownLatch start = new CountDownLatch(1);
        Callable<UUID> request = () -> {
            start.await(); // release all threads at once to maximise the race
            return jobQueue.enqueue("send-email", json.readTree("{\"order\": 42}"), "order-42").id();
        };

        List<UUID> ids;
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<UUID>> futures = java.util.stream.IntStream.range(0, threads)
                    .mapToObj(i -> pool.submit(request)).toList();
            start.countDown();
            ids = futures.stream().map(f -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }).toList();
        }

        assertThat(ids).hasSize(threads).containsOnly(ids.getFirst());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE idempotency_key = 'order-42'", Integer.class))
                .isEqualTo(1);
    }
}
