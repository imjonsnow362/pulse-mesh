package io.pulsestream.common.port;

import java.util.concurrent.CompletableFuture;

/** Publishes to the {@code orders} topic. */
public interface EventPublisher {

    CompletableFuture<Void> publish(String key, String payload);
}
