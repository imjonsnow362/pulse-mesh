package io.pulsestream.common.memory;

import io.pulsestream.common.port.LatencySwitch;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("standalone")
public class InMemoryLatencySwitch implements LatencySwitch {

    private record State(Duration delay, Instant until) {
    }

    private final Clock clock;
    private volatile State state;

    public InMemoryLatencySwitch(Clock clock) {
        this.clock = clock;
    }

    @Override
    public void set(Duration delay, Duration duration) {
        state = duration.isZero() || delay.isZero() ? null : new State(delay, clock.instant().plus(duration));
    }

    @Override
    public Optional<Injection> current() {
        State snapshot = state;
        if (snapshot == null) {
            return Optional.empty();
        }
        Duration remaining = Duration.between(clock.instant(), snapshot.until());
        return remaining.isPositive() ? Optional.of(new Injection(snapshot.delay(), remaining)) : Optional.empty();
    }
}
