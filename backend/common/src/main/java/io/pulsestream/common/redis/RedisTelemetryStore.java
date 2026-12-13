package io.pulsestream.common.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.ConsumerStatus;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.SpanRecord;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** Telemetry shared by all pods. A failed write is logged and dropped: it must never fail an order. */
@Component
@Profile("!standalone")
public class RedisTelemetryStore implements TelemetryStore {

    private static final Logger log = LoggerFactory.getLogger(RedisTelemetryStore.class);

    private static final String COUNTERS = "ps:counters";
    private static final String PARTITIONS = "ps:partitions";
    private static final String LATENCIES = "ps:latencies";
    private static final String CONSUMERS = "ps:consumers";
    private static final String CONSUMER = "ps:consumer:";
    private static final String SPANS = "ps:spans";

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Clock clock;

    public RedisTelemetryStore(StringRedisTemplate redis, ObjectMapper mapper, Clock clock) {
        this.redis = redis;
        this.mapper = mapper;
        this.clock = clock;
    }

    @Override
    public void increment(Counter counter, long amount) {
        quietly(() -> redis.opsForHash().increment(COUNTERS, counter.key(), amount));
    }

    @Override
    public void partitionProcessed(int partition) {
        quietly(() -> redis.opsForHash().increment(PARTITIONS, String.valueOf(partition), 1));
    }

    @Override
    public void recordLatency(long millis) {
        quietly(() -> {
            redis.opsForList().leftPush(LATENCIES, clock.millis() + ":" + millis);
            redis.opsForList().trim(LATENCIES, 0, 199);
        });
    }

    @Override
    public void heartbeat(ConsumerStatus status) {
        quietly(() -> {
            redis.opsForValue().set(CONSUMER + status.id(), write(status), Duration.ofSeconds(5));
            redis.opsForSet().add(CONSUMERS, status.id());
        });
    }

    @Override
    public void addSpans(List<SpanRecord> spans) {
        if (spans.isEmpty()) {
            return;
        }
        quietly(() -> {
            redis.opsForList().leftPushAll(SPANS, spans.stream().map(this::write).toList());
            redis.opsForList().trim(SPANS, 0, 99);
        });
    }

    @Override
    public Map<Counter, Long> counters() {
        Map<Object, Object> raw = redis.opsForHash().entries(COUNTERS);
        return Arrays.stream(Counter.values())
                .filter(c -> raw.containsKey(c.key()))
                .collect(Collectors.toMap(Function.identity(), c -> Long.parseLong((String) raw.get(c.key()))));
    }

    @Override
    public Map<Integer, Long> partitionCounts() {
        return redis.opsForHash().entries(PARTITIONS).entrySet().stream().collect(Collectors.toMap(
                e -> Integer.parseInt((String) e.getKey()), e -> Long.parseLong((String) e.getValue())));
    }

    @Override
    public List<Long> latencies() {
        long cutoff = clock.millis() - 60_000;
        List<String> raw = redis.opsForList().range(LATENCIES, 0, -1);
        return raw == null ? List.of() : raw.stream()
                .map(s -> s.split(":"))
                .filter(parts -> Long.parseLong(parts[0]) >= cutoff)
                .map(parts -> Long.parseLong(parts[1]))
                .toList();
    }

    @Override
    public List<ConsumerStatus> consumers() {
        Set<String> ids = redis.opsForSet().members(CONSUMERS);
        if (ids == null) {
            return List.of();
        }
        List<ConsumerStatus> alive = new ArrayList<>();
        for (String id : ids) {
            String json = redis.opsForValue().get(CONSUMER + id);
            if (json == null) {
                redis.opsForSet().remove(CONSUMERS, id);
            } else {
                ConsumerStatus status = read(json, ConsumerStatus.class);
                if (status != null) {
                    alive.add(status);
                }
            }
        }
        alive.sort(Comparator.comparing(ConsumerStatus::id));
        return alive;
    }

    @Override
    public List<SpanRecord> spans() {
        List<String> raw = redis.opsForList().range(SPANS, 0, -1);
        return raw == null ? List.of()
                : raw.stream().map(json -> read(json, SpanRecord.class)).filter(Objects::nonNull).toList();
    }

    private void quietly(Runnable write) {
        try {
            write.run();
        } catch (DataAccessException e) {
            log.debug("Telemetry write dropped", e);
        }
    }

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private <T> T read(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            log.warn("Ignoring unreadable telemetry entry", e);
            return null;
        }
    }
}
