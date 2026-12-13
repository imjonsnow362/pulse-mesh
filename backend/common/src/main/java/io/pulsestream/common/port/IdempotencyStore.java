package io.pulsestream.common.port;

import java.time.Duration;
import java.util.Optional;

/** Short-lived keys used to spot repeats. */
public interface IdempotencyStore {

    /** Stores {@code value} under {@code key} if absent. Returns the existing value when the key is taken. */
    Optional<String> claim(String key, String value, Duration ttl);

    void release(String key);

    boolean exists(String key);
}
