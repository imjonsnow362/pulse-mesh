package io.pulsestream.producer.service;

import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.port.EventPublisher;
import io.pulsestream.common.port.LatencySwitch;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Service;

/** Server-side load and failure triggers. Publishing here bypasses the per-order rate limit. */
@Service
public class ScenarioService {

    /** Every n-th burst order is sent twice, so consumer-side deduplication has something to do. */
    private static final int DUPLICATE_EVERY = 20;

    private final EventPublisher publisher;
    private final LatencySwitch latency;
    private final OrderCodec codec;
    private final Telemetry telemetry;
    private final Clock clock;

    public ScenarioService(EventPublisher publisher, LatencySwitch latency, OrderCodec codec,
            Telemetry telemetry, Clock clock) {
        this.publisher = publisher;
        this.latency = latency;
        this.codec = codec;
        this.telemetry = telemetry;
        this.clock = clock;
    }

    public record Burst(int published, int duplicates) {
    }

    public Burst burst(int count) {
        List<CompletableFuture<Void>> sends = new ArrayList<>();
        int duplicates = 0;
        for (int i = 1; i <= count; i++) {
            OrderEvent order = order("burst-" + i % 50, false);
            String payload = codec.encode(order);
            sends.add(publisher.publish(order.orderId(), payload));
            if (i % DUPLICATE_EVERY == 0) {
                sends.add(publisher.publish(order.orderId(), payload));
                duplicates++;
            }
        }
        await(sends);
        telemetry.count(Counter.ACCEPTED, count);
        return new Burst(count, duplicates);
    }

    /** {@code malformed} messages cannot be parsed; the others parse but fail on every attempt. */
    public void poison(boolean malformed, int count) {
        List<CompletableFuture<Void>> sends = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            OrderEvent order = order("poison", true);
            String payload = malformed ? "{\"orderId\": \"" + order.orderId() + "\", not-json" : codec.encode(order);
            sends.add(publisher.publish(order.orderId(), payload));
        }
        await(sends);
        telemetry.count(Counter.ACCEPTED, count);
    }

    public void latency(Duration delay, Duration duration) {
        latency.set(delay, duration);
    }

    private OrderEvent order(String customerId, boolean poison) {
        return new OrderEvent(UUID.randomUUID().toString(), customerId, new BigDecimal("19.99"), "USD",
                clock.instant(), poison);
    }

    private void await(List<CompletableFuture<Void>> sends) {
        try {
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PublishFailedException(e);
        } catch (ExecutionException | TimeoutException e) {
            throw new PublishFailedException(e);
        }
    }
}
