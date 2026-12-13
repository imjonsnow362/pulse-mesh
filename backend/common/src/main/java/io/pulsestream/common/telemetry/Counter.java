package io.pulsestream.common.telemetry;

/** Monotonic totals. {@link #key()} is the name used in JSON and storage. */
public enum Counter {
    ACCEPTED("accepted"),
    RATE_LIMITED("rateLimited"),
    API_DUPLICATES("apiDuplicates"),
    PROCESSED("processed"),
    CONSUMER_DUPLICATES("consumerDuplicates"),
    RETRIED("retried"),
    DEAD_LETTERED("deadLettered"),
    DEFERRED("deferred");

    private final String key;

    Counter(String key) {
        this.key = key;
    }

    public String key() {
        return key;
    }
}
