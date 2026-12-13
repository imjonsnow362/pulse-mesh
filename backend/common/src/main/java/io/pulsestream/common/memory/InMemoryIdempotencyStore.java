package io.pulsestream.common.memory;

import io.pulsestream.common.port.IdempotencyStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("standalone")
public class InMemoryIdempotencyStore implements IdempotencyStore {

    private record Entry(String value, Instant expiresAt) {
    }

    private final Map<String, Entry> entries = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryIdempotencyStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Optional<String> claim(String key, String value, Duration ttl) {
        Instant now = clock.instant();
        Entry mine = new Entry(value, now.plus(ttl));
        Entry current = entries.compute(key,
                (k, existing) -> existing == null || !existing.expiresAt().isAfter(now) ? mine : existing);
        return current == mine ? Optional.empty() : Optional.of(current.value());
    }

    @Override
    public void release(String key) {
        entries.remove(key);
    }

    @Override
    public boolean exists(String key) {
        Entry entry = entries.get(key);
        return entry != null && entry.expiresAt().isAfter(clock.instant());
    }

    @Scheduled(fixedDelay = 60_000)
    void evictExpired() {
        Instant now = clock.instant();
        entries.values().removeIf(entry -> !entry.expiresAt().isAfter(now));
    }
}
