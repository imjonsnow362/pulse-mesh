package io.pulsestream.consumer;

import io.pulsestream.common.port.LatencySwitch;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Stands in for a remote payment service; its response time is what the latency scenario changes. */
@Component
public class PaymentGateway {

    private final LatencySwitch latency;
    private final Duration baseDelay;

    public PaymentGateway(LatencySwitch latency, @Value("${pulsestream.payment.base-delay}") Duration baseDelay) {
        this.latency = latency;
        this.baseDelay = baseDelay;
    }

    public void charge() {
        Duration delay = latency.current().map(LatencySwitch.Injection::delay).orElse(baseDelay);
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while charging", e);
        }
    }
}
