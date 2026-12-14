package io.pulsestream.producer.kafka;

import io.pulsestream.common.Topics;
import io.pulsestream.common.port.BacklogProbe;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/** Consumer-group lag, read from the broker. Keeps the last reading if the broker is slow to answer. */
@Component
@Profile("!standalone")
public class KafkaBacklogProbe implements BacklogProbe {

    private static final Logger log = LoggerFactory.getLogger(KafkaBacklogProbe.class);

    private final Admin admin;
    private final String groupId;
    private final int partitions;
    private volatile Map<Integer, Long> last = Map.of();

    public KafkaBacklogProbe(KafkaAdmin kafkaAdmin, @Value("${spring.kafka.consumer.group-id}") String groupId,
            @Value("${pulsestream.partitions}") int partitions) {
        this.admin = Admin.create(kafkaAdmin.getConfigurationProperties());
        this.groupId = groupId;
        this.partitions = partitions;
    }

    @Override
    public Map<Integer, Long> backlog() {
        try {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS);
            Map<TopicPartition, Long> ends = offsets(OffsetSpec.latest());
            Map<TopicPartition, Long> starts = offsets(OffsetSpec.earliest());
            Map<Integer, Long> lag = new HashMap<>();
            ends.forEach((partition, end) -> {
                OffsetAndMetadata offset = committed.get(partition);
                long from = offset == null ? starts.get(partition) : offset.offset();
                lag.put(partition.partition(), Math.max(0, end - from));
            });
            last = lag;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            log.debug("Could not read consumer lag", e);
        }
        return last;
    }

    private Map<TopicPartition, Long> offsets(OffsetSpec spec)
            throws InterruptedException, ExecutionException, TimeoutException {
        Map<TopicPartition, OffsetSpec> request = IntStream.range(0, partitions)
                .mapToObj(p -> new TopicPartition(Topics.ORDERS, p))
                .collect(Collectors.toMap(Function.identity(), p -> spec));
        return admin.listOffsets(request).all().get(2, TimeUnit.SECONDS).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    @PreDestroy
    void close() {
        admin.close(Duration.ofSeconds(2));
    }
}
