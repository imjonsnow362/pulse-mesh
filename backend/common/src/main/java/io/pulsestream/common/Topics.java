package io.pulsestream.common;

/** Kafka topic names shared by every service and by the in-memory broker. */
public final class Topics {

    public static final String ORDERS = "orders";
    public static final String ORDERS_DLQ = "orders.dlq";

    private Topics() {
    }
}
