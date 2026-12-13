package io.pulsestream.common.redis;

import io.pulsestream.common.port.IdempotencyStore;
import java.time.Duration;
import java.util.Optional;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
@Profile("!standalone")
public class RedisIdempotencyStore implements IdempotencyStore {

    private static final String PREFIX = "ps:idem:";

    private final StringRedisTemplate redis;

    public RedisIdempotencyStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public Optional<String> claim(String key, String value, Duration ttl) {
        if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(PREFIX + key, value, ttl))) {
            return Optional.empty();
        }
        return Optional.ofNullable(redis.opsForValue().get(PREFIX + key));
    }

    @Override
    public void release(String key) {
        redis.delete(PREFIX + key);
    }

    @Override
    public boolean exists(String key) {
        return Boolean.TRUE.equals(redis.hasKey(PREFIX + key));
    }
}
