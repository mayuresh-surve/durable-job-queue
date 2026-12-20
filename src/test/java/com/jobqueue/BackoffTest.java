package com.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** JQ-17: plain unit tests, no Spring or database. Defaults from design.md §7: base 5 s, cap 60 s. */
class BackoffTest {

    static final Duration BASE = Duration.ofSeconds(5), CAP = Duration.ofSeconds(60);

    private static Backoff withRandom(double r) {
        return new Backoff(BASE, CAP, () -> r);
    }

    private static long seconds(Backoff b, int attempts) {
        return b.delay(attempts).toSeconds();
    }

    @Test
    void delayDoublesWithEachAttemptUntilTheCap() {
        Backoff top = withRandom(0.999_999); // jitter at its top: the full exponential delay
        assertThat(IntStream.rangeClosed(1, 6).mapToLong(a -> seconds(top, a)).toArray())
                .containsExactly(4, 9, 19, 39, 59, 59); // 5, 10, 20, 40, then capped at 60 (just under, from the jitter)
    }

    @Test
    void equalJitterKeepsAtLeastHalfTheDelay() {
        Backoff bottom = withRandom(0.0);
        assertThat(IntStream.rangeClosed(1, 5).mapToLong(a -> bottom.delay(a).toMillis()).toArray())
                .containsExactly(2_500, 5_000, 10_000, 20_000, 30_000);
    }

    @Test
    void neverExceedsTheCapEvenForHugeAttemptCounts() {
        Backoff real = new Backoff(BASE, CAP, Math::random);
        for (int attempts : new int[] {1, 2, 10, 31, 32, 63, 64, 1_000, Integer.MAX_VALUE}) {
            assertThat(real.delay(attempts)).as("attempts " + attempts)
                    .isPositive()
                    .isLessThanOrEqualTo(CAP);
        }
    }

    @Test
    void delaysAreJitteredWithinTheirBand() {
        Backoff real = new Backoff(BASE, CAP, Math::random);
        Set<Long> seen = new HashSet<>();
        for (int i = 0; i < 1_000; i++) {
            long ms = real.delay(3).toMillis(); // 20 s before jitter
            assertThat(ms).isBetween(10_000L, 20_000L);
            seen.add(ms);
        }
        assertThat(seen).as("distinct delays for the same attempt").hasSizeGreaterThan(900);
    }

    @Test
    void rejectsNonsense() {
        assertThatThrownBy(() -> withRandom(0.5).delay(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(Duration.ZERO, CAP, () -> 0.5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(CAP, BASE, () -> 0.5)).isInstanceOf(IllegalArgumentException.class);
    }
}
