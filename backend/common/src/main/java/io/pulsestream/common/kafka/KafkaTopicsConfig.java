package io.pulsestream.common.kafka;

import io.pulsestream.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;

/** Creates the topics when they are missing; Compose and Helm normally create them first. */
@Configuration
@Profile("!standalone")
public class KafkaTopicsConfig {

    private final int partitions;
    private final int replicas;

    public KafkaTopicsConfig(@Value("${pulsestream.partitions}") int partitions,
            @Value("${pulsestream.replicas}") int replicas) {
        this.partitions = partitions;
        this.replicas = replicas;
    }

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(Topics.ORDERS).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    NewTopic ordersDlqTopic() {
        return TopicBuilder.name(Topics.ORDERS_DLQ).partitions(partitions).replicas(replicas).build();
    }
}
