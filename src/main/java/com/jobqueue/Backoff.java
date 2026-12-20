package com.jobqueue;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * How long a failed job waits before its next attempt (design.md §7, D-004):
 * {@code delay = min(cap, base × 2^(attempts − 1))}, then equal jitter: {@code delay/2 + random(0, delay/2)}.
 * Equal jitter keeps at least half the delay (no near-instant retry) while spreading out jobs that failed together.
 */
@Component
class Backoff {

    private final long baseMillis;
    private final long capMillis;
    private final DoubleSupplier random; // uniform in [0, 1)

    @Autowired
    Backoff(@Value("${jobqueue.retry.base}") Duration base, @Value("${jobqueue.retry.cap}") Duration cap) {
        this(base, cap, () -> ThreadLocalRandom.current().nextDouble());
    }

    Backoff(Duration base, Duration cap, DoubleSupplier random) {
        if (base.isNegative() || base.isZero() || cap.compareTo(base) < 0) {
            throw new IllegalArgumentException("need 0 < base <= cap, got base " + base + ", cap " + cap);
        }
        this.baseMillis = base.toMillis();
        this.capMillis = cap.toMillis();
        this.random = random;
    }

    /** @param attempts attempts used so far, counted at claim (1 after the first failure) */
    Duration delay(int attempts) {
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts starts at 1, got " + attempts);
        }
        int doublings = Math.min(attempts - 1, 30); // 2^30 × any sane base is already past the cap; avoids overflow
        long exponential = Math.min(capMillis, baseMillis << doublings);
        if (exponential < 0) { // shift overflowed: only possible for absurd bases
            exponential = capMillis;
        }
        long half = exponential / 2;
        return Duration.ofMillis(half + (long) (random.getAsDouble() * (exponential - half)));
    }
}
