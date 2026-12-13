package io.pulsestream.consumer.kafka;

import io.pulsestream.common.InvalidOrderException;
import io.pulsestream.common.RetryPolicy;
import io.pulsestream.common.Topics;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@Profile("!standalone")
public class KafkaConsumerConfig {

    static final String ATTEMPTS_HEADER = "ps-attempts";
    static final String REASON_HEADER = "ps-reason";
    static final String ERROR_HEADER = "ps-error";

    /** Used by the auto-configured listener factory: retry in place, then publish to the DLQ. */
    @Bean
    DefaultErrorHandler orderErrorHandler(KafkaTemplate<String, String> kafka, RetryPolicy policy,
            Telemetry telemetry) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, failure) -> new TopicPartition(Topics.ORDERS_DLQ, record.partition()));
        recoverer.setHeadersFunction((record, failure) -> failureHeaders(failure, policy));

        var backOff = new ExponentialBackOffWithMaxRetries(policy.maxRetries());
        backOff.setInitialInterval(policy.initialInterval().toMillis());
        backOff.setMultiplier(policy.multiplier());

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidOrderException.class);
        handler.setRetryListeners((record, failure, attempt) -> {
            if (attempt < policy.attemptsFor(failure)) {
                telemetry.count(Counter.RETRIED);
            }
        });
        return handler;
    }

    /** The DLQ reader must not dead-letter into its own topic, so it only retries and logs. */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> dlqListenerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumers) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumers);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(2000, 5)));
        return factory;
    }

    private static Headers failureHeaders(Exception failure, RetryPolicy policy) {
        // Report our own exception rather than the parser or listener wrappers around it.
        Throwable reason = failure;
        while (reason.getCause() != null && !(reason instanceof InvalidOrderException)) {
            reason = reason.getCause();
        }
        Headers headers = new RecordHeaders();
        headers.add(ATTEMPTS_HEADER, bytes(String.valueOf(policy.attemptsFor(failure))));
        headers.add(REASON_HEADER, bytes(reason.getClass().getSimpleName()));
        headers.add(ERROR_HEADER, bytes(String.valueOf(reason.getMessage())));
        return headers;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
