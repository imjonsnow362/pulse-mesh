package io.pulsestream.producer.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class PercentileTest {

    @Test
    void usesTheNearestRank() {
        List<Long> samples = LongStream.rangeClosed(1, 100).boxed().toList();

        assertThat(TelemetrySnapshots.percentile(samples, 50)).isEqualTo(50);
        assertThat(TelemetrySnapshots.percentile(samples, 95)).isEqualTo(95);
        assertThat(TelemetrySnapshots.percentile(List.of(7L), 95)).isEqualTo(7);
        assertThat(TelemetrySnapshots.percentile(List.of(), 95)).isZero();
    }
}
