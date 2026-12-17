package com.jobqueue;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Import into any test that needs a real database. Spring starts one throwaway Postgres
 * per test context (reused across test classes with the same context) and points the
 * DataSource at it via @ServiceConnection, so no URL or password is configured anywhere.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
        return new PostgreSQLContainer("postgres:17"); // same major version as compose.yaml
    }
}
