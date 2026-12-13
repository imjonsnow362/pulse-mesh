package io.pulsestream.common;

/** A message that can never be processed, so retrying it is pointless. */
public class InvalidOrderException extends RuntimeException {

    public InvalidOrderException(String message, Throwable cause) {
        super(message, cause);
    }

    public InvalidOrderException(String message) {
        super(message);
    }
}
