package io.pulsestream.common.redis;

import io.pulsestream.common.port.LatencySwitch;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
@Profile("!standalone")
public class RedisLatencySwitch implements LatencySwitch {

    private static final String KEY = "ps:latency-injection";

    private final StringRedisTemplate redis;

    public RedisLatencySwitch(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public void set(Duration delay, Duration duration) {
        if (duration.isZero() || delay.isZero()) {
            redis.delete(KEY);
        } else {
            redis.opsForValue().set(KEY, String.valueOf(delay.toMillis()), duration);
        }
    }

    @Override
    public Optional<Injection> current() {
        String delay = redis.opsForValue().get(KEY);
        if (delay == null) {
            return Optional.empty();
        }
        Long ttl = redis.getExpire(KEY, TimeUnit.MILLISECONDS);
        return ttl == null || ttl <= 0
                ? Optional.empty()
                : Optional.of(new Injection(Duration.ofMillis(Long.parseLong(delay)), Duration.ofMillis(ttl)));
    }
}
