package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Transactional // each test's rows are rolled back
class JobsMigrationTest {

    @Autowired
    JdbcTemplate jdbc;

    private void insert(String type, String key) {
        jdbc.update("INSERT INTO jobs (type, payload, idempotency_key, payload_hash) VALUES (?, '{}'::jsonb, ?, ?)",
                type, key, key == null ? null : "hash");
    }

    @Test
    void migrationRanClean() {
        Boolean success = jdbc.queryForObject(
                "SELECT success FROM flyway_schema_history WHERE version = '1'", Boolean.class);
        assertThat(success).isTrue();
    }

    @Test
    void duplicateIdempotencyKeyIsRejectedByTheDatabase() {
        insert("send-email", "order-42");
        assertThatThrownBy(() -> insert("send-email", "order-42"))
                .isInstanceOf(DuplicateKeyException.class)
                .hasMessageContaining("jobs_type_idempotency_key_uq");
    }

    @Test
    void sameKeyUnderAnotherTypeIsAllowed() {
        insert("send-email", "order-42");
        insert("charge-card", "order-42");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isEqualTo(2);
    }

    @Test
    void jobsWithoutAKeyDoNotConflict() {
        insert("send-email", null);
        insert("send-email", null);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isEqualTo(2);
    }

    @Test
    void runningJobWithoutLeaseIsRejected() {
        assertThatThrownBy(() -> jdbc.update(
                "INSERT INTO jobs (type, payload, status) VALUES ('send-email', '{}'::jsonb, 'running')"))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("jobs_running_has_lease");
    }
}
