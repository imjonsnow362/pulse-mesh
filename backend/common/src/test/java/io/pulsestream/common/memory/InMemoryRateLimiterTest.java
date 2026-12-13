package io.pulsestream.common.memory;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulsestream.common.testing.MutableClock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class InMemoryRateLimiterTest {

    private static final Duration WINDOW = Duration.ofSeconds(10);

    private final MutableClock clock = new MutableClock();
    private final InMemoryRateLimiter limiter = new InMemoryRateLimiter(clock);

    @Test
    void rejectsOverTheLimitUntilTheOldestHitLeavesTheWindow() {
        assertThat(limiter.tryAcquire("a", 2, WINDOW).allowed()).isTrue();
        clock.advance(Duration.ofSeconds(4));
        assertThat(limiter.tryAcquire("a", 2, WINDOW).allowed()).isTrue();

        var rejected = limiter.tryAcquire("a", 2, WINDOW);
        assertThat(rejected.allowed()).isFalse();
        assertThat(rejected.retryAfter()).isEqualTo(Duration.ofSeconds(6));

        clock.advance(Duration.ofSeconds(6));
        assertThat(limiter.tryAcquire("a", 2, WINDOW).allowed()).isTrue();
    }

    @Test
    void clientsAreCountedSeparately() {
        limiter.tryAcquire("a", 1, WINDOW);

        assertThat(limiter.tryAcquire("b", 1, WINDOW).allowed()).isTrue();
    }
}
