package io.pulsestream.common.telemetry;

import io.micrometer.core.instrument.MeterRegistry;
import io.pulsestream.common.port.TelemetryStore;
import org.springframework.stereotype.Component;

/** Counts an outcome both in Prometheus and in the shared store behind the live stream. */
@Component
public class Telemetry {

    private final TelemetryStore store;
    private final MeterRegistry registry;

    public Telemetry(TelemetryStore store, MeterRegistry registry) {
        this.store = store;
        this.registry = registry;
        for (Counter counter : Counter.values()) {
            meter(counter);
        }
    }

    public void count(Counter counter) {
        count(counter, 1);
    }

    public void count(Counter counter, long amount) {
        meter(counter).increment(amount);
        store.increment(counter, amount);
    }

    private io.micrometer.core.instrument.Counter meter(Counter counter) {
        return registry.counter("pulsestream.orders", "outcome", counter.key());
    }
}
