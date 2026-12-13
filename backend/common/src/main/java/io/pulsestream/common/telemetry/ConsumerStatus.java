package io.pulsestream.common.telemetry;

import java.util.List;

public record ConsumerStatus(String id, String circuitBreaker, List<Integer> partitions, long processed) {
}
