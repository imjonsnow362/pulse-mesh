package io.pulsestream.common.port;

import java.time.Duration;

/** Sliding-window limiter. */
public interface RateLimiter {

    Decision tryAcquire(String key, int limit, Duration window);

    record Decision(boolean allowed, Duration retryAfter) {
        public static final Decision ALLOWED = new Decision(true, Duration.ZERO);
    }
}
