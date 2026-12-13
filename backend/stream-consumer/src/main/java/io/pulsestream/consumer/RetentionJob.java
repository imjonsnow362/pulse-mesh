package io.pulsestream.consumer;

import io.pulsestream.common.db.DeadLetterRepository;
import io.pulsestream.common.db.OrderRepository;
import java.time.Clock;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Bounds what a public demo can accumulate. */
@Component
public class RetentionJob {

    private final OrderRepository orders;
    private final DeadLetterRepository deadLetters;
    private final Clock clock;
    private final Duration retention;

    public RetentionJob(OrderRepository orders, DeadLetterRepository deadLetters, Clock clock,
            @Value("${pulsestream.retention}") Duration retention) {
        this.orders = orders;
        this.deadLetters = deadLetters;
        this.clock = clock;
        this.retention = retention;
    }

    @Scheduled(fixedDelay = 60_000, initialDelay = 60_000)
    void purge() {
        orders.deleteOlderThan(clock.instant().minus(retention));
        deadLetters.keepNewest(500);
    }
}
