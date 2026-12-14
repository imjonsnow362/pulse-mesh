package io.pulsestream.standalone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.port.EventPublisher;
import io.pulsestream.common.telemetry.TelemetrySnapshot;
import io.pulsestream.producer.telemetry.TelemetrySnapshots;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "pulsestream.partitions=2")
class PartitionCountTest {

    @Autowired
    private EventPublisher publisher;
    @Autowired
    private TelemetrySnapshots snapshots;
    @Autowired
    private OrderCodec codec;

    @Test
    void theConfiguredPartitionsAreTheOnlyOnesUsedAndReported() {
        for (int i = 0; i < 20; i++) {
            String id = UUID.randomUUID().toString();
            publisher.publish(id, codec.encode(
                    new OrderEvent(id, "c-1", BigDecimal.ONE, "USD", Instant.now(), false))).join();
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var partitions = snapshots.take(null).partitions();
            assertThat(partitions).extracting(TelemetrySnapshot.Partition::partition).containsExactly(0, 1);
            assertThat(partitions).allSatisfy(p -> assertThat(p.lag()).isZero());
            assertThat(partitions.stream().mapToLong(TelemetrySnapshot.Partition::processed).sum()).isEqualTo(20);
        });
    }
}
