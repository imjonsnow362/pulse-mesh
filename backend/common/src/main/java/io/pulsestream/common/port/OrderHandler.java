package io.pulsestream.common.port;

/** Processes one message. Throwing asks the broker to retry according to the retry policy. */
public interface OrderHandler {

    void handle(String payload, int partition);
}
