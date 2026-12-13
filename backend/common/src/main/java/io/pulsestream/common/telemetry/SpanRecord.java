package io.pulsestream.common.telemetry;

import java.time.Instant;

public record SpanRecord(
        String traceId,
        String spanId,
        String parentSpanId,
        String name,
        String service,
        Instant startTime,
        double durationMs,
        String status) {
}
