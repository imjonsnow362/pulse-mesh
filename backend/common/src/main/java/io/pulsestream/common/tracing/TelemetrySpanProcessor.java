package io.pulsestream.common.tracing;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.SpanRecord;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps recent spans for the dashboard's trace panel, so it works without Jaeger. Spans are buffered
 * and written in batches; when the buffer is full they are dropped rather than slowing processing.
 */
@Component
public class TelemetrySpanProcessor implements SpanProcessor {

    private final BlockingQueue<SpanRecord> buffer = new ArrayBlockingQueue<>(500);
    // Looked up lazily: the tracer is built very early, before the store is wired.
    private final ObjectProvider<TelemetryStore> store;

    public TelemetrySpanProcessor(ObjectProvider<TelemetryStore> store) {
        this.store = store;
    }

    @Override
    public void onStart(Context parentContext, ReadWriteSpan span) {
        // Nothing to do until the span ends.
    }

    @Override
    public boolean isStartRequired() {
        return false;
    }

    @Override
    public void onEnd(ReadableSpan span) {
        SpanData data = span.toSpanData();
        buffer.offer(new SpanRecord(
                data.getTraceId(),
                data.getSpanId(),
                SpanId.isValid(data.getParentSpanId()) ? data.getParentSpanId() : null,
                data.getName(),
                data.getResource().getAttribute(AttributeKey.stringKey("service.name")),
                Instant.ofEpochSecond(0, data.getStartEpochNanos()),
                (data.getEndEpochNanos() - data.getStartEpochNanos()) / 1_000_000.0,
                data.getStatus().getStatusCode() == StatusCode.ERROR ? "ERROR" : "OK"));
    }

    @Override
    public boolean isEndRequired() {
        return true;
    }

    @Scheduled(fixedDelay = 500)
    void flush() {
        List<SpanRecord> batch = new ArrayList<>(100);
        buffer.drainTo(batch, 100);
        if (!batch.isEmpty()) {
            store.getObject().addSpans(batch);
        }
    }
}
