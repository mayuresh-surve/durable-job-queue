package com.jobqueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;

/**
 * JQ-40: the network to Postgres goes silent (no reset, no error) while every worker waits for a reply. The app reaches
 * Postgres through a proxy that can swallow all traffic; the test itself connects directly.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "jobqueue.db.reply-timeout-seconds=2",
        "spring.datasource.hikari.validation-timeout=500", // Hikari's 5 s check of each dead pooled connection only slows the test
        "spring.datasource.hikari.connection-timeout=1000", // how long an enqueue waits for a connection; 30 s by default
        "jobqueue.worker.enabled=true",
        "jobqueue.worker.threads=2",
        "jobqueue.worker.poll-interval=500ms"})
@Import(SilentNetworkCutTest.Handlers.class)
@DirtiesContext // its connections point at a proxy that is gone after this class
class SilentNetworkCutTest {

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17");
    static final SilentProxy proxy;

    static {
        postgres.start();
        try {
            proxy = new SilentProxy(postgres.getHost(), postgres.getFirstMappedPort());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @DynamicPropertySource
    static void connectThroughTheProxy(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:postgresql://localhost:" + proxy.port() + "/" + postgres.getDatabaseName());
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @AfterAll
    static void stop() throws IOException {
        proxy.server.close();
        postgres.stop();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        static final BlockingQueue<UUID> ran = new LinkedBlockingQueue<>();

        @Bean
        JobHandler recordingHandler() {
            return new JobHandler() {
                public String type() {
                    return "test-cut";
                }

                public void handle(UUID jobId, JsonNode payload) {
                    ran.add(jobId);
                }
            };
        }
    }

    @LocalServerPort
    int appPort;

    final JdbcTemplate direct = new JdbcTemplate(
            new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));

    private void await(String what, String countQuery, int atLeast) throws InterruptedException {
        for (int i = 0; i < 200 && direct.queryForObject(countQuery, Integer.class) < atLeast; i++) {
            Thread.sleep(50);
        }
        assertThat(direct.queryForObject(countQuery, Integer.class)).as(what).isGreaterThanOrEqualTo(atLeast);
    }

    @Test
    void workersAndTheListenerRecoverFromACutThatGivesNoError() throws Exception {
        String listeners = "SELECT count(*) FROM pg_stat_activity WHERE application_name = '" + Worker.LISTENER_APP_NAME + "'";
        await("listener", listeners, 1);

        // Hold a table lock so both workers are waiting for the reply to a claim when the network goes silent.
        try (Connection blocker = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement statement = blocker.createStatement()) {
            blocker.setAutoCommit(false);
            statement.execute("LOCK TABLE jobs");
            await("claims in flight", "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%SKIP LOCKED%'", 2);
            proxy.cut();
            blocker.rollback();
        }

        // Postgres answers the claims meanwhile; the answers are lost. An enqueue fails visibly instead of pretending.
        HttpResponse<String> enqueue = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create("http://localhost:" + appPort + "/jobs"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"type\": \"test-cut\", \"payload\": {}}")).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(enqueue.statusCode()).as("enqueue while cut off").isEqualTo(500);
        assertThat(direct.queryForObject("SELECT count(*) FROM jobs", Integer.class)).as("jobs stored while cut off").isZero();

        proxy.heal();      // new connections work again, the old ones stay silent for good

        UUID id = direct.queryForObject("INSERT INTO jobs (type, payload) VALUES ('test-cut', '{}') RETURNING id", UUID.class);
        assertThat(Handlers.ran.poll(15, SECONDS)).as("the job run after the cut").isEqualTo(id);
        // Postgres never heard the old listener go away, so its session is still there: a second one is the reconnect.
        await("listener reconnected", listeners, 2);
    }

    /** Forwards TCP to Postgres. After cut(), every open connection stays open but carries nothing, like a dropped route. */
    static class SilentProxy {
        final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final List<AtomicBoolean> links = new CopyOnWriteArrayList<>(); // true = silent
        volatile boolean down;

        SilentProxy(String host, int port) throws IOException {
            Thread.startVirtualThread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket app = server.accept();
                        Socket db = new Socket(host, port);
                        AtomicBoolean silent = new AtomicBoolean(down);
                        links.add(silent);
                        Thread.startVirtualThread(() -> pump(app, db, silent));
                        Thread.startVirtualThread(() -> pump(db, app, silent));
                    } catch (IOException e) {
                        // the server closed, or Postgres refused: the app sees a failed connection
                    }
                }
            });
        }

        int port() {
            return server.getLocalPort();
        }

        void cut() {
            down = true;
            links.forEach(link -> link.set(true));
        }

        void heal() {
            down = false;
        }

        private static void pump(Socket from, Socket to, AtomicBoolean silent) {
            byte[] buffer = new byte[8192];
            try {
                for (int n; (n = from.getInputStream().read(buffer)) >= 0; ) {
                    if (!silent.get()) {
                        to.getOutputStream().write(buffer, 0, n);
                    }
                }
                if (!silent.get()) {
                    to.close(); // a normal close is passed on; a cut one is not
                }
            } catch (IOException e) {
                // one side closed its socket
            }
        }
    }
}
