package io.pulsestream.common;

import java.time.Duration;

/** Exponential backoff shared by the Kafka error handler and the in-memory broker. */
public record RetryPolicy(Duration initialInterval, double multiplier, int maxRetries) {

    public boolean isRetryable(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof InvalidOrderException) {
                return false;
            }
        }
        return true;
    }

    /** Delay before retry number {@code retry}, counting from 1. */
    public Duration delayBefore(int retry) {
        return Duration.ofMillis((long) (initialInterval.toMillis() * Math.pow(multiplier, retry - 1)));
    }

    /** Total deliveries a failing message gets before it is dead-lettered. */
    public int attemptsFor(Throwable failure) {
        return isRetryable(failure) ? maxRetries + 1 : 1;
    }
}
