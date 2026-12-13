package io.pulsestream.common.tracing;

import io.micrometer.observation.ObservationPredicate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;

@Configuration
public class TracingConfig {

    /** Keeps probes, scrapes, the telemetry stream and timers out of traces and request metrics. */
    @Bean
    ObservationPredicate noiseFilter() {
        return (name, context) -> {
            if (name.startsWith("tasks.scheduled")) {
                return false;
            }
            if (context instanceof ServerRequestObservationContext server) {
                String path = server.getCarrier().getRequestURI();
                return !path.startsWith("/actuator") && !path.startsWith("/api/stream");
            }
            return true;
        };
    }
}
