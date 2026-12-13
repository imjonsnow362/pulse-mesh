package io.pulsestream.producer.service;

public class PublishFailedException extends RuntimeException {

    public PublishFailedException(Throwable cause) {
        super("The order could not be published", cause);
    }
}
