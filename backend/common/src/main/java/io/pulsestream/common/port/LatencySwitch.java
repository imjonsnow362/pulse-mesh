package io.pulsestream.common.port;

import java.time.Duration;
import java.util.Optional;

/** Cluster-wide, self-expiring latency injection for the simulated payment service. */
public interface LatencySwitch {

    /** A zero delay or duration turns injection off. */
    void set(Duration delay, Duration duration);

    Optional<Injection> current();

    record Injection(Duration delay, Duration remaining) {
    }
}
