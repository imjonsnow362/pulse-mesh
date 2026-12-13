package io.pulsestream.consumer;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.pulsestream.common.port.AssignmentSource;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.ConsumerStatus;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Publishes this pod's breaker state and partitions, so any API pod can report on all consumers. */
@Component
public class ConsumerHeartbeat {

    private final String id;
    private final TelemetryStore store;
    private final CircuitBreaker breaker;
    private final AssignmentSource assignments;
    private final OrderProcessor processor;

    public ConsumerHeartbeat(TelemetryStore store, CircuitBreaker paymentBreaker, AssignmentSource assignments,
            OrderProcessor processor, @Value("${HOSTNAME:}") String hostname) {
        this.id = "consumer-" + (hostname.isBlank() ? UUID.randomUUID().toString().substring(0, 8) : hostname);
        this.store = store;
        this.breaker = paymentBreaker;
        this.assignments = assignments;
        this.processor = processor;
    }

    @Scheduled(fixedRate = 1000)
    void beat() {
        store.heartbeat(new ConsumerStatus(id, breaker.getState().name(), assignments.assignedPartitions(),
                processor.handled()));
    }
}
