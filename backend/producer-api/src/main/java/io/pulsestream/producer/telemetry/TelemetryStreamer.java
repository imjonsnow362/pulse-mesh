package io.pulsestream.producer.telemetry;

import io.pulsestream.common.telemetry.TelemetrySnapshot;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** Builds one snapshot per second and sends it to every subscriber. */
@Component
public class TelemetryStreamer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(TelemetryStreamer.class);
    private static final int MAX_SUBSCRIBERS = 100;

    private final Set<SseEmitter> subscribers = ConcurrentHashMap.newKeySet();
    private final TelemetrySnapshots snapshots;
    private volatile TelemetrySnapshot latest;
    private volatile boolean running;

    public TelemetryStreamer(TelemetrySnapshots snapshots) {
        this.snapshots = snapshots;
    }

    /** Empty when the public demo already has as many subscribers as it accepts. */
    public Optional<SseEmitter> subscribe() {
        if (subscribers.size() >= MAX_SUBSCRIBERS) {
            return Optional.empty();
        }
        SseEmitter emitter = new SseEmitter(Duration.ofMinutes(30).toMillis());
        emitter.onCompletion(() -> subscribers.remove(emitter));
        emitter.onTimeout(emitter::complete);
        emitter.onError(e -> subscribers.remove(emitter));
        TelemetrySnapshot current = latest;
        send(emitter, current != null ? current : snapshots.take(null));
        subscribers.add(emitter);
        return Optional.of(emitter);
    }

    @Scheduled(fixedRate = 1000)
    void publish() {
        if (subscribers.isEmpty()) {
            latest = null;
            return;
        }
        TelemetrySnapshot snapshot = snapshots.take(latest);
        latest = snapshot;
        subscribers.forEach(emitter -> send(emitter, snapshot));
    }

    private void send(SseEmitter emitter, TelemetrySnapshot snapshot) {
        try {
            emitter.send(SseEmitter.event().name("telemetry").data(snapshot, MediaType.APPLICATION_JSON));
        } catch (IOException | IllegalStateException e) {
            log.debug("Dropping a telemetry subscriber", e);
            subscribers.remove(emitter);
        }
    }

    @Override
    public void start() {
        running = true;
    }

    /** Ends open streams first, so graceful shutdown does not wait for them. */
    @Override
    public void stop() {
        running = false;
        subscribers.forEach(SseEmitter::complete);
        subscribers.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
