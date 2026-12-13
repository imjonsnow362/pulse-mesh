package io.pulsestream.common.port;

import io.pulsestream.common.telemetry.ConsumerStatus;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.SpanRecord;
import java.util.List;
import java.util.Map;

/** Telemetry written by every pod and read by the SSE stream. */
public interface TelemetryStore {

    void increment(Counter counter, long amount);

    void partitionProcessed(int partition);

    void recordLatency(long millis);

    /** Replaces this consumer's status; it disappears unless refreshed within a few seconds. */
    void heartbeat(ConsumerStatus status);

    void addSpans(List<SpanRecord> spans);

    Map<Counter, Long> counters();

    Map<Integer, Long> partitionCounts();

    /** Processing latencies from the last minute. */
    List<Long> latencies();

    List<ConsumerStatus> consumers();

    /** Most recent first. */
    List<SpanRecord> spans();
}
