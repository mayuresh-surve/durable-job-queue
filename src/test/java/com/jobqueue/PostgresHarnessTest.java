package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class PostgresHarnessTest {

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void appTalksToARealPostgres17() {
        Integer version = jdbc.queryForObject("SHOW server_version_num", Integer.class);
        assertThat(version).isBetween(170000, 179999);
    }

    @Test
    @Transactional // one connection for all three statements (a temp table is per connection), rolled back after
    void skipLockedIsSupported() {
        // The claim query depends on this clause; an in-memory stand-in database would reject it.
        jdbc.execute("CREATE TEMP TABLE t (id int)");
        jdbc.update("INSERT INTO t VALUES (1)");
        Integer id = jdbc.queryForObject("SELECT id FROM t FOR UPDATE SKIP LOCKED", Integer.class);
        assertThat(id).isEqualTo(1);
    }
}
