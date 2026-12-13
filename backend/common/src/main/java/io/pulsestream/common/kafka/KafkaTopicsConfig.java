package io.pulsestream.common.kafka;

import io.pulsestream.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;

/** Creates the topics when they are missing; Compose and Helm normally create them first. */
@Configuration
@Profile("!standalone")
public class KafkaTopicsConfig {

    public static final int PARTITIONS = 6;

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(Topics.ORDERS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic ordersDlqTopic() {
        return TopicBuilder.name(Topics.ORDERS_DLQ).partitions(PARTITIONS).replicas(1).build();
    }
}
