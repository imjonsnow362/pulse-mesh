package io.pulsestream.common;

import java.math.BigDecimal;
import java.time.Instant;

/** The message on the {@code orders} topic. {@code poison} marks an order that always fails processing. */
public record OrderEvent(
        String orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        Instant createdAt,
        boolean poison) {
}
