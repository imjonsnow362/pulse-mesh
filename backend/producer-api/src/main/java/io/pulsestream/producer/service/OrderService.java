package io.pulsestream.producer.service;

import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.port.EventPublisher;
import io.pulsestream.common.port.IdempotencyStore;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Service;

@Service
public class OrderService {

    private static final Duration IDEMPOTENCY_TTL = Duration.ofMinutes(10);

    private final EventPublisher publisher;
    private final IdempotencyStore idempotency;
    private final OrderCodec codec;
    private final Telemetry telemetry;
    private final Clock clock;

    public OrderService(EventPublisher publisher, IdempotencyStore idempotency, OrderCodec codec,
            Telemetry telemetry, Clock clock) {
        this.publisher = publisher;
        this.idempotency = idempotency;
        this.codec = codec;
        this.telemetry = telemetry;
        this.clock = clock;
    }

    public record Placed(String orderId, boolean duplicate) {
    }

    public Placed place(String customerId, BigDecimal amount, String currency, String idempotencyKey) {
        String orderId = UUID.randomUUID().toString();
        String key = idempotencyKey == null || idempotencyKey.isBlank() ? null : "api:" + idempotencyKey;
        if (key != null) {
            Optional<String> existing = idempotency.claim(key, orderId, IDEMPOTENCY_TTL);
            if (existing.isPresent()) {
                telemetry.count(Counter.API_DUPLICATES);
                return new Placed(existing.get(), true);
            }
        }
        OrderEvent order = new OrderEvent(orderId, customerId, amount, currency, clock.instant(), false);
        try {
            publisher.publish(orderId, codec.encode(order)).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failed(key, e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw failed(key, e);
        }
        telemetry.count(Counter.ACCEPTED);
        return new Placed(orderId, false);
    }

    /** Releases the key so the client's retry is not mistaken for a duplicate. */
    private PublishFailedException failed(String key, Exception cause) {
        if (key != null) {
            idempotency.release(key);
        }
        return new PublishFailedException(cause);
    }
}
