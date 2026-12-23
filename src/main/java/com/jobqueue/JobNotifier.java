package com.jobqueue;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Rings the doorbell for idle workers (design.md §4): NOTIFY on the jobs channel, at most once per
 * {@code jobqueue.notify.min-interval}, however many jobs became claimable in between.
 *
 * <p>It used to be one NOTIFY inside every enqueue transaction. Postgres lets only one transaction that sent a
 * NOTIFY commit at a time, so that capped enqueue at about 6,000 jobs/s on one core (JQ-36). Here the NOTIFY is
 * its own short statement on this thread, sent after the jobs' transaction committed, so enqueue commits never
 * wait on it. A NOTIFY that is late or lost only delays a job until the workers' fallback poll; it never loses one.
 */
@Component
class JobNotifier implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobNotifier.class);

    private final JdbcClient jdbc;
    private final Duration minInterval;
    private final Object lock = new Object();
    private boolean pending; // guarded by lock: jobs became claimable since the last NOTIFY
    private volatile boolean running;
    private Thread thread;

    JobNotifier(JdbcClient jdbc, @Value("${jobqueue.notify.min-interval}") Duration minInterval) {
        this.jdbc = jdbc;
        this.minInterval = minInterval;
    }

    /** Call after making jobs claimable. Inside a transaction it waits for the commit, so a rollback rings nothing. */
    void jobsAdded() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    ring();
                }
            });
        } else {
            ring();
        }
    }

    private void ring() {
        synchronized (lock) {
            pending = true;
            lock.notifyAll();
        }
    }

    private void loop() {
        while (true) {
            synchronized (lock) {
                while (!pending && running) {
                    try {
                        lock.wait();
                    } catch (InterruptedException e) {
                        return;
                    }
                }
                if (!pending) {
                    return; // stopped with nothing left to send
                }
                pending = false;
            }
            try {
                jdbc.sql("NOTIFY " + JobQueue.NOTIFY_CHANNEL).update();
            } catch (Exception e) {
                log.warn("could not notify workers of new jobs; they find them at their next poll", e);
            }
            try {
                Thread.sleep(minInterval); // jobs added meanwhile set pending and go out in the next NOTIFY
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().name("job-notifier").daemon().start(this::loop);
    }

    /** Sends what is still pending, then stops. Runs after the workers stop, so jobs they release still ring. */
    @Override
    public void stop() {
        synchronized (lock) {
            running = false;
            lock.notifyAll();
        }
        try {
            thread.join(Math.max(1000, 2 * minInterval.toMillis()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return DEFAULT_PHASE - 1; // a lower phase stops later: after the Worker (DEFAULT_PHASE)
    }
}
