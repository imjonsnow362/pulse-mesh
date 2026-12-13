package io.pulsestream.producer.service;

import io.pulsestream.common.port.RateLimiter;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Per-client limits: one for placing orders, a separate one for the scenario triggers. */
@Component
public class ClientLimits {

    private final RateLimiter limiter;
    private final Telemetry telemetry;
    private final Duration window;
    private final int orders;
    private final int scenarios;

    public ClientLimits(RateLimiter limiter, Telemetry telemetry,
            @Value("${pulsestream.rate-limit.window}") Duration window,
            @Value("${pulsestream.rate-limit.orders}") int orders,
            @Value("${pulsestream.rate-limit.scenarios}") int scenarios) {
        this.limiter = limiter;
        this.telemetry = telemetry;
        this.window = window;
        this.orders = orders;
        this.scenarios = scenarios;
    }

    public void checkOrder(String client) {
        check("orders:" + client, orders);
    }

    public void checkScenario(String client) {
        check("scenarios:" + client, scenarios);
    }

    private void check(String key, int limit) {
        RateLimiter.Decision decision = limiter.tryAcquire(key, limit, window);
        if (!decision.allowed()) {
            telemetry.count(Counter.RATE_LIMITED);
            throw new RateLimitedException(decision.retryAfter());
        }
    }
}
