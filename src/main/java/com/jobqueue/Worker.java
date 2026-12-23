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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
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
    private final Duration heartbeatInterval;
    private final Duration shutdownGrace;
    private final int dbReplyTimeoutSeconds;
    // locked_by = worker-<host>-<pid>-<n>. The host matters: in a container the pid is always 1, so pid alone repeats across instances.
    private final String instanceId = "worker-" + hostName() + "-" + ProcessHandle.current().pid();
    private volatile boolean running;
    private volatile Connection listenerConnection;
    private ExecutorService pool;
    private ScheduledExecutorService heartbeats; // one thread renews the leases of every running job on this instance
    private final Map<UUID, JobQueue.ClaimedJob> inFlight = new ConcurrentHashMap<>(); // jobs whose handler is running now
    private volatile boolean forcedStop;
    private final MeterRegistry registry;
    private final Counter fenced;
    private final Counter retriedAfterFailure; // a failed attempt that went back to queued; one that went dead is not a retry

    private final Object idle = new Object();
    private long wakeups; // guarded by idle; counting wake-ups (not a flag) means one that lands mid-claim is not lost

    Worker(JobQueue queue, List<JobHandler> handlers, JsonMapper json, JdbcConnectionDetails db, MeterRegistry registry,
           @Value("${jobqueue.worker.threads}") int threads,
           @Value("${jobqueue.worker.poll-interval}") Duration pollInterval,
           @Value("${jobqueue.worker.heartbeat-interval}") Duration heartbeatInterval,
           @Value("${jobqueue.worker.shutdown-grace}") Duration shutdownGrace,
           @Value("${jobqueue.db.reply-timeout-seconds}") int dbReplyTimeoutSeconds) {
        this.queue = queue;
        // toMap throws on a duplicate key, so two handlers for one type fail at startup, not at run time.
        this.handlers = handlers.stream().collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.json = json;
        this.db = db;
        this.threads = threads;
        this.pollInterval = pollInterval;
        this.heartbeatInterval = heartbeatInterval;
        this.shutdownGrace = shutdownGrace;
        this.dbReplyTimeoutSeconds = dbReplyTimeoutSeconds;
        this.registry = registry;
        this.retriedAfterFailure = retries(registry, "handler_failure");
        this.fenced = Counter.builder(QueueMetrics.FENCED)
                .description("Outcomes dropped because the job was no longer this worker's")
                .register(registry);
    }

    static Counter retries(MeterRegistry registry, String reason) {
        return Counter.builder(QueueMetrics.RETRIES)
                .description("Jobs sent back to queued for another attempt")
                .tag("reason", reason)
                .register(registry);
    }

    @Override
    public void start() {
        running = true;
        heartbeats = Executors.newSingleThreadScheduledExecutor();
        pool = Executors.newFixedThreadPool(threads + 1);
        pool.submit(this::listen);
        for (int i = 0; i < threads; i++) {
            String workerId = instanceId + "-" + i;
            pool.submit(() -> loop(workerId));
        }
        log.info("started {} workers for job types {}", threads, handlers.keySet());
    }

    /**
     * Graceful shutdown (SIGTERM): stop claiming, let running handlers finish for up to {@code shutdown-grace},
     * then give back any job still running (release: running → queued) and interrupt its handler.
     * Heartbeats keep running during the grace, so no lease expires while we wait. Leaves no job of ours running.
     */
    @Override
    public void stop() {
        running = false;
        wakeWorkers();                    // idle loops see running == false and exit
        closeQuietly(listenerConnection); // unblocks getNotifications at once
        pool.shutdown();
        try {
            if (!pool.awaitTermination(shutdownGrace.toMillis(), TimeUnit.MILLISECONDS)) {
                forcedStop = true; // from here, a handler failing is the interrupt we cause, not a real failure
                for (JobQueue.ClaimedJob job : inFlight.values()) {
                    releaseQuietly(job);
                }
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pool.shutdownNow();
        } finally {
            heartbeats.shutdownNow();
        }
        log.info("workers stopped");
    }

    private void releaseQuietly(JobQueue.ClaimedJob job) {
        try (JobLog.Scope ignored = JobLog.context(job)) {
            if (queue.release(job.id(), job.claimToken())) {
                log.warn("shutdown: released job {} of type {} unfinished after {}", job.id(), job.type(), shutdownGrace);
            }
        } catch (Exception e) {
            // the database is unreachable: the lease will expire and the reaper requeues the job instead
            log.error("shutdown: could not release job {}; the reaper will requeue it after its lease", job.id(), e);
        }
    }

    /** Holds one LISTEN connection and wakes idle workers on every NOTIFY. Reconnects after poll-interval if it drops. */
    private void listen() {
        Properties props = new Properties();
        props.setProperty("user", db.getUsername());
        props.setProperty("password", db.getPassword());
        props.setProperty("ApplicationName", LISTENER_APP_NAME);
        props.setProperty("socketTimeout", String.valueOf(dbReplyTimeoutSeconds));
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
                    } else if (!connection.isValid(dbReplyTimeoutSeconds)) {
                        // silence looks the same whether the queue is quiet or the network is gone, so ask
                        throw new SQLException("listener connection no longer answers");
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
                List<JobQueue.ClaimedJob> claimed = timedClaim(workerId);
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

    /**
     * How long a claim took as the worker sees it: waiting for a pooled connection plus the query. With 50 workers on a
     * pool of 10, the wait can dominate; hikaricp_connections_acquire_seconds shows that part alone.
     * result is claimed, empty (nothing due) or error (e.g. the database is down).
     */
    private List<JobQueue.ClaimedJob> timedClaim(String workerId) {
        long started = System.nanoTime();
        String result = "error";
        try {
            List<JobQueue.ClaimedJob> claimed = queue.claim(workerId, 1);
            result = claimed.isEmpty() ? "empty" : "claimed";
            return claimed;
        } finally {
            Timer.builder(QueueMetrics.CLAIM_QUERY)
                    .description("How long a claim took, including the wait for a pooled connection")
                    .tag("result", result)
                    .publishPercentileHistogram()
                    .minimumExpectedValue(Duration.ofNanos(100_000)) // an index lookup on an idle queue is well under 1 ms
                    .maximumExpectedValue(Duration.ofSeconds(10))
                    .register(registry)
                    .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    private void run(JobQueue.ClaimedJob job) {
        try (JobLog.Scope ignored = JobLog.context(job)) { // the handler's own log lines get the job's id too
            try {
                runInContext(job);
            } catch (Exception e) {
                // Handler failures are dealt with inside; this is a failed write of the outcome, e.g. the database went away.
                log.error("could not record the outcome of job {}; it runs again after its lease expires", job.id(), e);
            }
        }
    }

    private void runInContext(JobQueue.ClaimedJob job) {
        long started = System.nanoTime();
        log.info("claimed job {} of type {}, attempt {} of {}", job.id(), job.type(), job.attempts(), job.maxAttempts());
        latency(QueueMetrics.CLAIM_LATENCY, "From when a job became due until a worker claimed it", job.type(), Duration.ofMinutes(10))
                .register(registry)
                .record(Duration.ofNanos((long) (job.waitedSeconds() * 1e9)));
        JobHandler handler = handlers.get(job.type());
        if (handler == null) {
            log.error("no handler for job {} of type {}", job.id(), job.type());
            recordFailure(job, started, queue.fail(job.id(), job.claimToken(), job.attempts(), "no handler for type " + job.type()));
            return;
        }
        AtomicReference<ScheduledFuture<?>> heartbeat = new AtomicReference<>();
        heartbeat.set(heartbeats.scheduleAtFixedRate(() -> {
            if (!beat(job)) {
                heartbeat.get().cancel(false); // the job is gone for good: renewing again cannot win it back
            }
        }, heartbeatInterval.toMillis(), heartbeatInterval.toMillis(), TimeUnit.MILLISECONDS));
        inFlight.put(job.id(), job);
        long handlerStarted = System.nanoTime();
        String outcome = "failure";
        try {
            handler.handle(job.id(), json.readTree(job.payload()));
            outcome = "success";
        } catch (Exception e) {
            if (forcedStop) {
                // stop() already released this job, then interrupted the handler: not a failure to record
                log.info("job {} interrupted by shutdown after it was released", job.id());
            } else if (e instanceof NonRetryableJobException) {
                log.error("job {} of type {} failed permanently on attempt {}; moving it to dead", job.id(), job.type(), job.attempts(), e);
                recordOutcome(job, started, queue.deadLetter(job.id(), job.claimToken(), e.toString()));
            } else {
                boolean last = job.attempts() >= job.maxAttempts();
                log.error("job {} of type {} failed on attempt {} of {}{}", job.id(), job.type(), job.attempts(), job.maxAttempts(),
                        last ? "; no attempts left, moving it to dead" : "", e);
                recordFailure(job, started, queue.fail(job.id(), job.claimToken(), job.attempts(), e.toString()));
            }
            return;
        } finally {
            heartbeat.get().cancel(false);
            inFlight.remove(job.id());
            if (!forcedStop) { // a handler cut off by shutdown says nothing about how long the work takes
                latency(QueueMetrics.PROCESSING_LATENCY, "How long a handler ran", job.type(), Duration.ofMinutes(30))
                        .tag("outcome", outcome)
                        .register(registry)
                        .record(System.nanoTime() - handlerStarted, TimeUnit.NANOSECONDS);
            }
        }
        // Outside the try: if complete() itself throws (database down), the job must not be recorded as a handler failure.
        // It stays running and the lease expiry retries it, which at-least-once allows.
        if (recordOutcome(job, started, queue.complete(job.id(), job.claimToken()))) {
            log.info("completed job {} in {} ms", job.id(), millisSince(started));
        }
    }

    /**
     * Renews the lease. Returns false only when the job is no longer ours (reaped or claimed by someone else);
     * the handler keeps running and fencing rejects its final write. A database error is logged and retried.
     */
    // A worker whose heartbeats keep failing goes on running its handler, by decision: design.md §5
    private boolean beat(JobQueue.ClaimedJob job) {
        try (JobLog.Scope ignored = JobLog.context(job)) { // runs on the heartbeat thread, which has no context of its own
            if (!queue.heartbeat(job.id(), job.claimToken())) {
                log.warn("job {} (claim token {}) is no longer ours: reaped or claimed by another worker; "
                        + "stopping its heartbeat, the handler keeps running and its result will be dropped", job.id(), job.claimToken());
                return false;
            }
        } catch (Exception e) {
            // must not throw: scheduleAtFixedRate silently stops a task that throws
            log.warn("heartbeat for job {} failed; retrying in {}", job.id(), heartbeatInterval, e);
        }
        return true;
    }

    /** design.md §6: a fenced write means this job ran more than once; drop the outcome and say so. */
    private boolean recordOutcome(JobQueue.ClaimedJob job, long startedNanos, boolean recorded) {
        if (!recorded) {
            fenced.increment();
            long ranMillis = millisSince(startedNanos);
            log.warn("fenced: job {} (claim token {}) is no longer ours after its handler ran {} ms; outcome dropped. "
                    + "It was reaped or claimed by another worker, so it ran more than once.", job.id(), job.claimToken(), ranMillis);
        }
        return recorded;
    }

    /**
     * Buckets (not client-side percentiles), so Prometheus computes p50/p99 with histogram_quantile and can add up instances.
     * The type tag is any type a client sent; only registered handler types become a label, so a flood of made-up
     * types cannot create unbounded time series.
     */
    private Timer.Builder latency(String name, String description, String type, Duration max) {
        return Timer.builder(name)
                .description(description)
                .tag("type", handlers.containsKey(type) ? type : "unknown")
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(max);
    }

    /** fail() requeues the job unless it used its last attempt; only a requeue counts as a retry. */
    private void recordFailure(JobQueue.ClaimedJob job, long startedNanos, boolean recorded) {
        if (recordOutcome(job, startedNanos, recorded) && job.attempts() < job.maxAttempts()) {
            retriedAfterFailure.increment();
        }
    }

    private static long millisSince(long startedNanos) {
        return (System.nanoTime() - startedNanos) / 1_000_000;
    }
}
