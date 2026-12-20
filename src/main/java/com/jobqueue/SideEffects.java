package com.jobqueue;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Lets a handler do a side effect at most once per job, even though the job itself may run more than once
 * (at-least-once, design.md §1). Inject it into a handler:
 *
 * <pre>
 * sideEffects.once(jobId, "charge-card", () -&gt; payments.insertCharge(order));
 * </pre>
 *
 * How: one transaction inserts a marker row keyed by (job id, effect name), then runs the effect. The primary key
 * makes the insert a no-op for a repeat, which then skips the effect. Two concurrent runs are safe too: the second
 * insert waits on the first's uncommitted row, then sees the conflict once it commits (or goes ahead if it rolled
 * back). If the effect throws, the marker rolls back with it, so a retry does the effect again.
 *
 * <p>This is exactly-once only for effects written to <em>this</em> database inside the transaction. For an
 * external call (email, payment API) pass a key built from the job id to the provider as its idempotency key:
 * a crash between the call and the commit loses the marker, and only the provider can then spot the repeat.
 */
@Component
public class SideEffects {

    @FunctionalInterface
    public interface Effect {
        void run() throws Exception;
    }

    private final JdbcClient jdbc;

    SideEffects(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Runs {@code effect} unless this job already did it. True if it ran now, false if it was done before. */
    @Transactional(rollbackFor = Exception.class) // by default Spring only rolls back on unchecked exceptions
    public boolean once(UUID jobId, String effectName, Effect effect) throws Exception {
        int inserted = jdbc.sql("""
                        INSERT INTO job_side_effects (job_id, effect) VALUES (:jobId, :effect)
                        ON CONFLICT (job_id, effect) DO NOTHING""")
                .param("jobId", jobId)
                .param("effect", effectName)
                .update();
        if (inserted == 0) {
            return false;
        }
        effect.run();
        return true;
    }
}
