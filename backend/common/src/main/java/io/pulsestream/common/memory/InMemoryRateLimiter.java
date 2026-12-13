package io.pulsestream.common.memory;

import io.pulsestream.common.port.RateLimiter;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("standalone")
public class InMemoryRateLimiter implements RateLimiter {

    private final Map<String, Deque<Long>> windows = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryRateLimiter(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Decision tryAcquire(String key, int limit, Duration window) {
        long now = clock.millis();
        long[] retryAfter = {0};
        windows.compute(key, (k, existing) -> {
            Deque<Long> hits = existing == null ? new ArrayDeque<>() : existing;
            while (!hits.isEmpty() && hits.peekFirst() <= now - window.toMillis()) {
                hits.pollFirst();
            }
            if (hits.size() < limit) {
                hits.addLast(now);
            } else {
                retryAfter[0] = hits.peekFirst() + window.toMillis() - now;
            }
            return hits;
        });
        return retryAfter[0] == 0 ? Decision.ALLOWED : new Decision(false, Duration.ofMillis(retryAfter[0]));
    }

    /** Drops idle clients so the map cannot grow without bound. */
    @Scheduled(fixedDelay = 60_000)
    void evictIdle() {
        long cutoff = clock.millis() - Duration.ofMinutes(5).toMillis();
        windows.values().removeIf(hits -> hits.isEmpty() || hits.peekLast() < cutoff);
    }
}
