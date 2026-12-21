package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** JQ-31: the chaos job's effect happens once per job however many times the job runs. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Transactional
class ChaosHandlerTest {

    @Autowired
    ChaosHandler handler;

    @Autowired
    JdbcTemplate jdbc;

    private int effects(UUID jobId) {
        return jdbc.queryForObject("SELECT count(*) FROM chaos_effects WHERE job_id = ?", Integer.class, jobId);
    }

    @Test
    void runningTheSameJobAgainLeavesOneEffectRow() throws Exception {
        UUID jobId = jdbc.queryForObject("INSERT INTO jobs (type, payload) VALUES ('chaos', '{}') RETURNING id", UUID.class);
        var payload = new JsonMapper().readTree("{}");

        handler.handle(jobId, payload);
        handler.handle(jobId, payload); // the rerun after a worker died between the effect and complete

        assertThat(effects(jobId)).isEqualTo(1);
    }

    @Test
    void eachJobGetsItsOwnEffect() throws Exception {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        jdbc.update("INSERT INTO jobs (id, type, payload) VALUES (?, 'chaos', '{}'), (?, 'chaos', '{}')", a, b);

        handler.handle(a, new JsonMapper().readTree("{\"workMillis\": 5}"));
        handler.handle(b, new JsonMapper().readTree("{}"));

        assertThat(effects(a)).isEqualTo(1);
        assertThat(effects(b)).isEqualTo(1);
    }
}
