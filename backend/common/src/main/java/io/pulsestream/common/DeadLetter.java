package io.pulsestream.common;

import java.time.Instant;

/** A message that was given up on. {@code id} is null until stored. */
public record DeadLetter(
        Long id,
        String orderId,
        int partition,
        String reason,
        String error,
        int attempts,
        String payload,
        Instant failedAt) {
}
