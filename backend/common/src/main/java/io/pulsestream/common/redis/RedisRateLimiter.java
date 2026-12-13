package io.pulsestream.common.redis;

import io.pulsestream.common.port.RateLimiter;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/** Sliding window on a sorted set, evaluated atomically against the Redis clock so pods agree. */
@Component
@Profile("!standalone")
public class RedisRateLimiter implements RateLimiter {

    /** Returns 0 when admitted, otherwise the milliseconds until a slot frees up. */
    private static final RedisScript<Long> SCRIPT = new DefaultRedisScript<>("""
            local t = redis.call('TIME')
            local now = t[1] * 1000 + math.floor(t[2] / 1000)
            local window = tonumber(ARGV[1])
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
            if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[2]) then
              redis.call('ZADD', KEYS[1], now, ARGV[3])
              redis.call('PEXPIRE', KEYS[1], window)
              return 0
            end
            local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
            return math.max(1, tonumber(oldest[2]) + window - now)
            """, Long.class);

    private final StringRedisTemplate redis;

    public RedisRateLimiter(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public Decision tryAcquire(String key, int limit, Duration window) {
        Long retryAfter = redis.execute(SCRIPT, List.of("ps:rate:" + key),
                String.valueOf(window.toMillis()), String.valueOf(limit), UUID.randomUUID().toString());
        return retryAfter == null || retryAfter == 0
                ? Decision.ALLOWED
                : new Decision(false, Duration.ofMillis(retryAfter));
    }
}
