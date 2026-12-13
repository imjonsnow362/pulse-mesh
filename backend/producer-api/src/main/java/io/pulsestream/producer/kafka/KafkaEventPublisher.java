package io.pulsestream.producer.kafka;

import io.pulsestream.common.Topics;
import io.pulsestream.common.port.EventPublisher;
import java.util.concurrent.CompletableFuture;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@Profile("!standalone")
public class KafkaEventPublisher implements EventPublisher {

    private final KafkaTemplate<String, String> kafka;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Override
    public CompletableFuture<Void> publish(String key, String payload) {
        return kafka.send(Topics.ORDERS, key, payload).thenApply(result -> null);
    }
}
