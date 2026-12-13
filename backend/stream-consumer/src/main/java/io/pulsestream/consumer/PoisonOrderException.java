package io.pulsestream.consumer;

/** Raised for the poison-pill scenario: a well-formed order that fails on every attempt. */
public class PoisonOrderException extends RuntimeException {

    public PoisonOrderException(String orderId) {
        super("Poison order " + orderId);
    }
}
