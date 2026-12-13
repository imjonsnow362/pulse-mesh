package io.pulsestream.common.memory;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulsestream.common.testing.MutableClock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class InMemoryIdempotencyStoreTest {

    private static final Duration TTL = Duration.ofMinutes(1);

    private final MutableClock clock = new MutableClock();
    private final InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(clock);

    @Test
    void secondClaimReturnsTheFirstValue() {
        assertThat(store.claim("k", "first", TTL)).isEmpty();
        assertThat(store.claim("k", "second", TTL)).contains("first");
        assertThat(store.exists("k")).isTrue();
    }

    @Test
    void releasedAndExpiredKeysCanBeClaimedAgain() {
        store.claim("released", "v", TTL);
        store.release("released");
        store.claim("expired", "v", TTL);
        clock.advance(TTL);

        assertThat(store.exists("expired")).isFalse();
        assertThat(store.claim("released", "w", TTL)).isEmpty();
        assertThat(store.claim("expired", "w", TTL)).isEmpty();
    }
}
