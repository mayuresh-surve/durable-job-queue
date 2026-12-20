package com.jobqueue;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs {@code jobqueue.worker.threads} poll loops. Each loop claims one job at a time (design.md §11),
 * runs the handler registered for its type, and waits when the queue is empty: until a NOTIFY on the
 * {@code jobs} channel wakes it, or {@code poll-interval} passes (the fallback, design.md §4).
 * One listener connection per instance, outside the pool, receives the NOTIFYs.
 * Starts and stops with the Spring context.
 */
@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
class Worker implements SmartLifecycle {

    static final String LISTENER_APP_NAME = "jobqueue-listener"; // shows in pg_stat_activity.application_name

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final JobQueue queue;
    private final Map<String, JobHandler> handlers;
    private final JsonMapper json;
    private final JdbcConnectionDetails db;
    private final int threads;
    private final Duration pollInterval;
    // locked_by = worker-<host>-<pid>-<n>. The host matters: in a container the pid is always 1, so pid alone repeats across instances.
    private final String instanceId = "worker-" + hostName() + "-" + ProcessHandle.current().pid();
    private volatile boolean running;
    private volatile Connection listenerConnection;
    private ExecutorService pool;

    private final Object idle = new Object();
    private long wakeups; // guarded by idle; counting wake-ups (not a flag) means one that lands mid-claim is not lost

    Worker(JobQueue queue, List<JobHandler> handlers, JsonMapper json, JdbcConnectionDetails db,
           @Value("${jobqueue.worker.threads}") int threads,
           @Value("${jobqueue.worker.poll-interval}") Duration pollInterval) {
        this.queue = queue;
        // toMap throws on a duplicate key, so two handlers for one type fail at startup, not at run time.
        this.handlers = handlers.stream().collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.json = json;
        this.db = db;
        this.threads = threads;
        this.pollInterval = pollInterval;
    }

    @Override
    public void start() {
        running = true;
        pool = Executors.newFixedThreadPool(threads + 1);
        pool.submit(this::listen);
        for (int i = 0; i < threads; i++) {
            String workerId = instanceId + "-" + i;
            pool.submit(() -> loop(workerId));
        }
        log.info("started {} workers for job types {}", threads, handlers.keySet());
    }

    // shortcut: interrupts handlers mid-job and leaves their jobs running until the lease expires; JQ-20 adds graceful finish-or-release
    @Override
    public void stop() {
        running = false;
        closeQuietly(listenerConnection); // unblocks getNotifications at once
        pool.shutdownNow();
    }

    /** Holds one LISTEN connection and wakes idle workers on every NOTIFY. Reconnects after poll-interval if it drops. */
    private void listen() {
        Properties props = new Properties();
        props.setProperty("user", db.getUsername());
        props.setProperty("password", db.getPassword());
        props.setProperty("ApplicationName", LISTENER_APP_NAME);
        while (running) {
            try (Connection connection = DriverManager.getConnection(db.getJdbcUrl(), props)) {
                listenerConnection = connection;
                try (Statement statement = connection.createStatement()) {
                    statement.execute("LISTEN " + JobQueue.NOTIFY_CHANNEL);
                }
                log.info("listening for new jobs on channel '{}'", JobQueue.NOTIFY_CHANNEL);
                wakeWorkers(); // jobs may have arrived while we were not listening
                PGConnection pg = connection.unwrap(PGConnection.class);
                while (running) {
                    PGNotification[] notifications = pg.getNotifications((int) pollInterval.toMillis());
                    if (notifications != null && notifications.length > 0) {
                        wakeWorkers();
                    }
                }
            } catch (SQLException e) {
                if (!running) {
                    return;
                }
                log.warn("job listener lost its connection; workers poll every {} until it reconnects", pollInterval, e);
                try {
                    Thread.sleep(pollInterval);
                } catch (InterruptedException stopped) {
                    return;
                }
            }
        }
    }

    private void wakeWorkers() {
        synchronized (idle) {
            wakeups++;
            idle.notifyAll(); // every idle worker tries to claim; SKIP LOCKED gives each job to one of them
        }
    }

    private long wakeupsSoFar() {
        synchronized (idle) {
            return wakeups;
        }
    }

    /** Waits for a wake-up after {@code seen}, or poll-interval, whichever comes first. */
    private void awaitWork(long seen) throws InterruptedException {
        synchronized (idle) {
            if (wakeups == seen) {
                idle.wait(pollInterval.toMillis());
            }
        }
    }

    /** Docker sets HOSTNAME to the container id; elsewhere ask the OS. */
    static String hostName() {
        String fromEnv = System.getenv("HOSTNAME");
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // shutting down anyway
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void loop(String workerId) {
        while (running) {
            try {
                long seen = wakeupsSoFar(); // read before claiming, so a NOTIFY during the claim is not missed
                List<JobQueue.ClaimedJob> claimed = queue.claim(workerId, 1);
                if (claimed.isEmpty()) {
                    awaitWork(seen);
                }
                claimed.forEach(this::run);
            } catch (InterruptedException e) {
                return; // stop() was called
            } catch (Exception e) {
                // e.g. the database is down: log, back off, keep the loop alive
                log.error("{} failed to claim", workerId, e);
                try {
                    Thread.sleep(pollInterval);
                } catch (InterruptedException stopped) {
                    return;
                }
            }
        }
    }

    private void run(JobQueue.ClaimedJob job) {
        JobHandler handler = handlers.get(job.type());
        if (handler == null) {
            log.error("no handler for job {} of type {}", job.id(), job.type());
            recordOutcome(job, queue.fail(job.id(), "no handler for type " + job.type()));
            return;
        }
        try {
            handler.handle(job.id(), json.readTree(job.payload()));
        } catch (Exception e) {
            log.error("job {} of type {} failed on attempt {}", job.id(), job.type(), job.attempts(), e);
            recordOutcome(job, queue.fail(job.id(), e.toString()));
            return;
        }
        // Outside the try: if complete() itself throws (database down), the job must not be recorded as a handler failure.
        // It stays running and the lease expiry retries it, which at-least-once allows.
        recordOutcome(job, queue.complete(job.id()));
    }

    private static void recordOutcome(JobQueue.ClaimedJob job, boolean recorded) {
        if (!recorded) {
            log.warn("job {} was no longer running, so its outcome was not recorded", job.id());
        }
    }
}
