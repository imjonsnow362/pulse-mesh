package io.pulsestream.consumer.kafka;

import io.pulsestream.common.DeadLetter;
import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.Topics;
import io.pulsestream.common.port.DeadLetterHandler;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Profile("!standalone")
public class KafkaDeadLetterListener {

    private final DeadLetterHandler handler;
    private final OrderCodec codec;
    private final Clock clock;

    public KafkaDeadLetterListener(DeadLetterHandler handler, OrderCodec codec, Clock clock) {
        this.handler = handler;
        this.codec = codec;
        this.clock = clock;
    }

    @KafkaListener(topics = Topics.ORDERS_DLQ, groupId = "pulsestream-dlq", containerFactory = "dlqListenerFactory")
    void onDeadLetter(ConsumerRecord<String, String> record) {
        String orderId;
        try {
            orderId = codec.decode(record.value()).orderId();
        } catch (RuntimeException e) {
            orderId = null;
        }
        String attempts = header(record, KafkaConsumerConfig.ATTEMPTS_HEADER);
        handler.handle(new DeadLetter(null, orderId, record.partition(),
                header(record, KafkaConsumerConfig.REASON_HEADER),
                header(record, KafkaConsumerConfig.ERROR_HEADER),
                attempts == null ? 1 : Integer.parseInt(attempts),
                record.value(), clock.instant()));
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
