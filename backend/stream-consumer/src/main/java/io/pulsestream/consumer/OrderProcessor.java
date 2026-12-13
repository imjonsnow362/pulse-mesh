package io.pulsestream.consumer;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.db.OrderRepository;
import io.pulsestream.common.port.IdempotencyStore;
import io.pulsestream.common.port.OrderHandler;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.stereotype.Component;

@Component
public class OrderProcessor implements OrderHandler {

    private static final Duration PROCESSED_TTL = Duration.ofMinutes(10);

    private final OrderCodec codec;
    private final IdempotencyStore idempotency;
    private final PaymentGateway payments;
    private final CircuitBreaker breaker;
    private final OrderRepository orders;
    private final Telemetry telemetry;
    private final TelemetryStore store;
    private final Clock clock;
    private final LongAdder handled = new LongAdder();

    public OrderProcessor(OrderCodec codec, IdempotencyStore idempotency, PaymentGateway payments,
            CircuitBreaker paymentBreaker, OrderRepository orders, Telemetry telemetry, TelemetryStore store,
            Clock clock) {
        this.codec = codec;
        this.idempotency = idempotency;
        this.payments = payments;
        this.breaker = paymentBreaker;
        this.orders = orders;
        this.telemetry = telemetry;
        this.store = store;
        this.clock = clock;
    }

    @Override
    public void handle(String payload, int partition) {
        OrderEvent order = codec.decode(payload);
        String processedKey = "processed:" + order.orderId();
        // Fast path only. The key is written after the insert, so a retry is never mistaken for a repeat.
        if (idempotency.exists(processedKey)) {
            finish(partition, Counter.CONSUMER_DUPLICATES);
            return;
        }
        if (order.poison()) {
            throw new PoisonOrderException(order.orderId());
        }

        String status = "COMPLETED";
        try {
            breaker.executeRunnable(payments::charge);
        } catch (CallNotPermittedException e) {
            status = "DEFERRED";
        }

        Instant now = clock.instant();
        boolean inserted = orders.insert(order, status, partition, now);
        idempotency.claim(processedKey, status, PROCESSED_TTL);
        if (!inserted) {
            finish(partition, Counter.CONSUMER_DUPLICATES);
            return;
        }
        if (order.createdAt() != null) {
            store.recordLatency(Math.max(0, Duration.between(order.createdAt(), now).toMillis()));
        }
        finish(partition, status.equals("DEFERRED") ? Counter.DEFERRED : Counter.PROCESSED);
    }

    /** Messages this pod has finished with. */
    public long handled() {
        return handled.sum();
    }

    private void finish(int partition, Counter outcome) {
        handled.increment();
        telemetry.count(outcome);
        store.partitionProcessed(partition);
    }
}
