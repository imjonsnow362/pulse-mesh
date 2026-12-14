package io.pulsestream.consumer.kafka;

import io.pulsestream.common.Topics;
import io.pulsestream.common.port.AssignmentSource;
import io.pulsestream.common.port.OrderHandler;
import java.util.Collection;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

@Component
@Profile("!standalone")
public class KafkaOrderListener implements AssignmentSource {

    private static final String LISTENER_ID = "orders";

    private final OrderHandler handler;
    private final KafkaListenerEndpointRegistry registry;

    public KafkaOrderListener(OrderHandler handler, KafkaListenerEndpointRegistry registry) {
        this.handler = handler;
        this.registry = registry;
    }

    @KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = Topics.ORDERS, concurrency = "#{T(java.lang.Math).min(3, ${pulsestream.partitions})}")
    void onOrder(ConsumerRecord<String, String> record) {
        handler.handle(record.value(), record.partition());
    }

    @Override
    public List<Integer> assignedPartitions() {
        MessageListenerContainer container = registry.getListenerContainer(LISTENER_ID);
        Collection<TopicPartition> assigned = container == null ? null : container.getAssignedPartitions();
        return assigned == null ? List.of() : assigned.stream().map(TopicPartition::partition).sorted().toList();
    }
}
