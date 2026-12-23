package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/** JQ-36: the doorbell rings after commit, never for a rollback, and many jobs share one NOTIFY. */
@SpringBootTest(properties = "jobqueue.notify.min-interval=100ms")
@Import(TestcontainersConfiguration.class)
class JobNotifierTest {

    @Autowired
    JobQueue jobQueue;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    DataSource dataSource;

    Connection listener;

    @BeforeEach
    void listen() throws Exception {
        listener = dataSource.getConnection();
        try (Statement s = listener.createStatement()) {
            s.execute("LISTEN " + JobQueue.NOTIFY_CHANNEL);
        }
        Thread.sleep(250); // let a NOTIFY rung by an earlier test pass, then drop it
        notifications(10);
    }

    @AfterEach
    void cleanUp() throws SQLException {
        try (Statement s = listener.createStatement()) {
            s.execute("UNLISTEN *");
        }
        listener.close();
        jdbc.update("DELETE FROM jobs");
    }

    /** Collects notifications for {@code millis}. */
    private int notifications(int millis) throws SQLException {
        int count = 0;
        long until = System.currentTimeMillis() + millis;
        for (long left = millis; left > 0; left = until - System.currentTimeMillis()) {
            PGNotification[] got = listener.unwrap(PGConnection.class).getNotifications((int) left);
            count += got == null ? 0 : got.length;
        }
        return count;
    }

    private UUID enqueue() {
        return jobQueue.enqueue("send-email", new JsonMapper().readTree("{}"), null).id();
    }

    @Test
    void manyJobsInQuickSuccessionShareAFewNotifications() throws SQLException {
        long start = System.currentTimeMillis();
        for (int i = 0; i < 200; i++) {
            enqueue();
        }
        long enqueueMillis = System.currentTimeMillis() - start;

        int rung = notifications(400);

        assertThat(rung).as("at least one, so idle workers wake").isPositive();
        assertThat(rung).as("at most one per 100 ms while %d ms of enqueues ran, plus the last", enqueueMillis)
                .isLessThanOrEqualTo((int) (enqueueMillis / 100) + 2);
    }

    @Test
    void aRolledBackEnqueueRingsNothing() throws SQLException {
        tx.executeWithoutResult(status -> {
            enqueue();
            status.setRollbackOnly();
        });

        assertThat(notifications(400)).isZero();
    }

    @Test
    void aTransactionalEnqueueRingsOnlyAfterItsTransactionCommits() throws Exception {
        int[] beforeCommit = new int[1];
        tx.executeWithoutResult(status -> {
            enqueue();
            try {
                beforeCommit[0] = notifications(300); // a worker woken now could not see the job yet
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });

        assertThat(beforeCommit[0]).as("before commit").isZero();
        assertThat(notifications(400)).as("after commit").isEqualTo(1);
    }
}
