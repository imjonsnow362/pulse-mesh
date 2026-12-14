package io.pulsestream.producer.telemetry;

import io.pulsestream.common.db.DeadLetterRepository;
import io.pulsestream.common.port.BacklogProbe;
import io.pulsestream.common.port.LatencySwitch;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.ConsumerStatus;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.TelemetrySnapshot;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;

@Component
public class TelemetrySnapshots {

    private final TelemetryStore store;
    private final LatencySwitch latency;
    private final BacklogProbe backlog;
    private final DeadLetterRepository deadLetters;
    private final Clock clock;
    private final int partitionCount;
    private final String mode;
    private final TelemetrySnapshot.RateLimit rateLimit;

    public TelemetrySnapshots(TelemetryStore store, LatencySwitch latency, BacklogProbe backlog,
            DeadLetterRepository deadLetters, Clock clock, Environment environment,
            @Value("${pulsestream.rate-limit.orders}") int limit,
            @Value("${pulsestream.rate-limit.window}") Duration window,
            @Value("${pulsestream.partitions}") int partitionCount) {
        this.store = store;
        this.latency = latency;
        this.backlog = backlog;
        this.deadLetters = deadLetters;
        this.clock = clock;
        this.partitionCount = partitionCount;
        this.mode = environment.acceptsProfiles(Profiles.of("standalone")) ? "standalone" : "distributed";
        this.rateLimit = new TelemetrySnapshot.RateLimit(limit, window.toSeconds());
    }

    /** Rates are measured against {@code previous}, and are zero for a first snapshot. */
    public TelemetrySnapshot take(TelemetrySnapshot previous) {
        Instant now = clock.instant();
        Map<Counter, Long> counters = store.counters();
        Map<String, Long> totals = new LinkedHashMap<>();
        for (Counter counter : Counter.values()) {
            totals.put(counter.key(), counters.getOrDefault(counter, 0L));
        }
        List<ConsumerStatus> consumers = store.consumers();
        Map<Integer, Long> lag = backlog.backlog();
        Map<Integer, Long> processed = store.partitionCounts();
        List<TelemetrySnapshot.Partition> partitions = IntStream.range(0, partitionCount)
                .mapToObj(p -> new TelemetrySnapshot.Partition(p, lag.getOrDefault(p, 0L),
                        processed.getOrDefault(p, 0L), owner(consumers, p)))
                .toList();
        var injection = latency.current()
                .map(i -> new TelemetrySnapshot.LatencyInjection(true, i.delay().toMillis(),
                        (i.remaining().toMillis() + 999) / 1000))
                .orElseGet(() -> new TelemetrySnapshot.LatencyInjection(false, 0, 0));
        List<Long> samples = store.latencies().stream().sorted().toList();

        return new TelemetrySnapshot(TelemetrySnapshot.SCHEMA_VERSION, now, mode, totals,
                rates(previous, totals, now),
                new TelemetrySnapshot.Latency(percentile(samples, 50), percentile(samples, 95)),
                rateLimit, injection, partitions, consumers, deadLetters.count(), store.spans());
    }

    private static TelemetrySnapshot.Rates rates(TelemetrySnapshot previous, Map<String, Long> totals, Instant now) {
        double seconds = previous == null ? 0 : Duration.between(previous.timestamp(), now).toMillis() / 1000.0;
        return new TelemetrySnapshot.Rates(
                rate(previous, totals, Counter.ACCEPTED, seconds),
                rate(previous, totals, Counter.PROCESSED, seconds),
                rate(previous, totals, Counter.RATE_LIMITED, seconds),
                rate(previous, totals, Counter.DEAD_LETTERED, seconds));
    }

    private static double rate(TelemetrySnapshot previous, Map<String, Long> totals, Counter counter, double seconds) {
        if (seconds <= 0) {
            return 0;
        }
        long delta = totals.get(counter.key()) - previous.totals().get(counter.key());
        return Math.round(Math.max(0, delta) / seconds * 10) / 10.0;
    }

    /** Nearest-rank percentile of sorted samples. */
    static long percentile(List<Long> sorted, int percentile) {
        return sorted.isEmpty() ? 0 : sorted.get((int) Math.ceil(percentile / 100.0 * sorted.size()) - 1);
    }

    private static String owner(List<ConsumerStatus> consumers, int partition) {
        return consumers.stream().filter(c -> c.partitions().contains(partition))
                .map(ConsumerStatus::id).findFirst().orElse(null);
    }
}
