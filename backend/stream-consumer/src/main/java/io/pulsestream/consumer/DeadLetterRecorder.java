package io.pulsestream.consumer;

import io.pulsestream.common.DeadLetter;
import io.pulsestream.common.db.DeadLetterRepository;
import io.pulsestream.common.port.DeadLetterHandler;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class DeadLetterRecorder implements DeadLetterHandler {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterRecorder.class);

    private final DeadLetterRepository deadLetters;
    private final Telemetry telemetry;

    public DeadLetterRecorder(DeadLetterRepository deadLetters, Telemetry telemetry) {
        this.deadLetters = deadLetters;
        this.telemetry = telemetry;
    }

    @Override
    public void handle(DeadLetter letter) {
        deadLetters.save(letter);
        telemetry.count(Counter.DEAD_LETTERED);
        log.warn("Dead-lettered order {} after {} attempt(s): {}", letter.orderId(), letter.attempts(),
                letter.reason());
    }
}
