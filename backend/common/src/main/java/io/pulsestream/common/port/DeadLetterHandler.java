package io.pulsestream.common.port;

import io.pulsestream.common.DeadLetter;

public interface DeadLetterHandler {

    void handle(DeadLetter deadLetter);
}
