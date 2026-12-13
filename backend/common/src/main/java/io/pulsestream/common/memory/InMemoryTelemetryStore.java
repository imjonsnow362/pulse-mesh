package io.pulsestream.common.memory;

import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.ConsumerStatus;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.SpanRecord;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("standalone")
public class InMemoryTelemetryStore implements TelemetryStore {

    private record Sample(long at, long millis) {
    }

    private record Beat(ConsumerStatus status, Instant at) {
    }

    private final Map<Counter, LongAdder> counters = new ConcurrentHashMap<>();
    private final Map<Integer, LongAdder> partitions = new ConcurrentHashMap<>();
    private final Map<String, Beat> consumers = new ConcurrentHashMap<>();
    private final Deque<Sample> latencies = new ArrayDeque<>();
    private final Deque<SpanRecord> spans = new ArrayDeque<>();
    private final Clock clock;

    public InMemoryTelemetryStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public void increment(Counter counter, long amount) {
        counters.computeIfAbsent(counter, c -> new LongAdder()).add(amount);
    }

    @Override
    public void partitionProcessed(int partition) {
        partitions.computeIfAbsent(partition, p -> new LongAdder()).increment();
    }

    @Override
    public void recordLatency(long millis) {
        synchronized (latencies) {
            latencies.addFirst(new Sample(clock.millis(), millis));
            while (latencies.size() > 200) {
                latencies.removeLast();
            }
        }
    }

    @Override
    public void heartbeat(ConsumerStatus status) {
        consumers.put(status.id(), new Beat(status, clock.instant()));
    }

    @Override
    public void addSpans(List<SpanRecord> added) {
        synchronized (spans) {
            added.forEach(spans::addFirst);
            while (spans.size() > 100) {
                spans.removeLast();
            }
        }
    }

    @Override
    public Map<Counter, Long> counters() {
        return counters.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().sum()));
    }

    @Override
    public Map<Integer, Long> partitionCounts() {
        return partitions.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().sum()));
    }

    @Override
    public List<Long> latencies() {
        long cutoff = clock.millis() - 60_000;
        synchronized (latencies) {
            return latencies.stream().filter(s -> s.at() >= cutoff).map(Sample::millis).toList();
        }
    }

    @Override
    public List<ConsumerStatus> consumers() {
        Instant cutoff = clock.instant().minus(Duration.ofSeconds(5));
        consumers.values().removeIf(beat -> beat.at().isBefore(cutoff));
        return consumers.values().stream().map(Beat::status)
                .sorted(Comparator.comparing(ConsumerStatus::id)).toList();
    }

    @Override
    public List<SpanRecord> spans() {
        synchronized (spans) {
            return new ArrayList<>(spans);
        }
    }
}
