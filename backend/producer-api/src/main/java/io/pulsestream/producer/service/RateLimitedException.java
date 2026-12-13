package io.pulsestream.producer.service;

import java.time.Duration;

public class RateLimitedException extends RuntimeException {

    private final transient Duration retryAfter;

    public RateLimitedException(Duration retryAfter) {
        super("Rate limit exceeded");
        this.retryAfter = retryAfter;
    }

    public Duration retryAfter() {
        return retryAfter;
    }
}
