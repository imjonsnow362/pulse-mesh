package io.pulsestream.common.telemetry;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * One SSE frame. This is the contract with the frontend: change it together with
 * {@code contract/telemetry.sample.json} and the TypeScript model, and bump {@link #SCHEMA_VERSION}
 * for breaking changes.
 */
public record TelemetrySnapshot(
        int schemaVersion,
        Instant timestamp,
        String mode,
        Map<String, Long> totals,
        Rates ratesPerSecond,
        Latency latencyMs,
        RateLimit rateLimiter,
        LatencyInjection latencyInjection,
        List<Partition> partitions,
        List<ConsumerStatus> consumers,
        long dlqSize,
        List<SpanRecord> recentSpans) {

    public static final int SCHEMA_VERSION = 1;

    public record Rates(double accepted, double processed, double rateLimited, double deadLettered) {
    }

    public record Latency(long p50, long p95) {
    }

    public record RateLimit(int limit, long windowSeconds) {
    }

    public record LatencyInjection(boolean active, long delayMs, long remainingSeconds) {
    }

    /** {@code consumerId} is null while no consumer owns the partition. */
    public record Partition(int partition, long lag, long processed, String consumerId) {
    }
}
