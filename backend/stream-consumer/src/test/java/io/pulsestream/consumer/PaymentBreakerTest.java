package io.pulsestream.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.pulsestream.common.memory.InMemoryLatencySwitch;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class PaymentBreakerTest {

    private final InMemoryLatencySwitch latency = new InMemoryLatencySwitch(Clock.systemUTC());
    private final PaymentGateway gateway = new PaymentGateway(latency, Duration.ofMillis(1));
    private final CircuitBreaker breaker = new BreakerConfig().paymentBreaker(
            new BreakerConfig().circuitBreakerRegistry(Duration.ofMillis(50), Duration.ofMillis(200)));

    @Test
    void slowPaymentsOpenTheBreakerAndFastOnesCloseIt() {
        latency.set(Duration.ofMillis(80), Duration.ofMinutes(1));
        for (int i = 0; i < 5; i++) {
            breaker.executeRunnable(gateway::charge);
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        latency.set(Duration.ZERO, Duration.ZERO);
        await().until(() -> breaker.getState() == CircuitBreaker.State.HALF_OPEN);
        for (int i = 0; i < 3; i++) {
            breaker.executeRunnable(gateway::charge);
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
