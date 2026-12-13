package io.pulsestream.producer.web;

import io.pulsestream.producer.telemetry.TelemetryStreamer;
import java.io.IOException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
public class TelemetryController {

    private final TelemetryStreamer streamer;

    public TelemetryController(TelemetryStreamer streamer) {
        this.streamer = streamer;
    }

    @GetMapping(path = "/api/stream/telemetry", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    ResponseEntity<SseEmitter> stream() {
        return streamer.subscribe()
                // Tells reverse proxies not to buffer the stream.
                .map(emitter -> ResponseEntity.ok().header("X-Accel-Buffering", "no").body(emitter))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build());
    }

    /** A subscriber closing its tab is routine, not an error worth logging. */
    @ExceptionHandler(IOException.class)
    void subscriberGone() {
        // The response is already unusable, so there is nothing to send.
    }
}
