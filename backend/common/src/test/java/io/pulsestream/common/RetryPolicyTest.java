package io.pulsestream.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(Duration.ofMillis(500), 2, 3);

    @Test
    void transientFailuresAreRetriedWithExponentialBackoff() {
        assertThat(policy.attemptsFor(new IllegalStateException())).isEqualTo(4);
        assertThat(policy.delayBefore(1)).isEqualTo(Duration.ofMillis(500));
        assertThat(policy.delayBefore(2)).isEqualTo(Duration.ofSeconds(1));
        assertThat(policy.delayBefore(3)).isEqualTo(Duration.ofSeconds(2));
    }

    @Test
    void invalidPayloadsAreNotRetriedEvenWhenWrapped() {
        var wrapped = new RuntimeException(new InvalidOrderException("bad"));

        assertThat(policy.isRetryable(wrapped)).isFalse();
        assertThat(policy.attemptsFor(wrapped)).isEqualTo(1);
    }
}
