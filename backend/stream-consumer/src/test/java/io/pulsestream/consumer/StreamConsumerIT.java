package io.pulsestream.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.pulsestream.common.DeadLetter;
import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.Topics;
import io.pulsestream.common.db.DeadLetterRepository;
import io.pulsestream.common.db.OrderRepository;
import io.pulsestream.common.port.TelemetryStore;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.testing.Containers;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "pulsestream.retry.initial-interval=50ms")
@Import(Containers.class)
class StreamConsumerIT {

    @Autowired
    private TestRestTemplate rest;
    @Autowired
    private KafkaTemplate<String, String> kafka;
    @Autowired
    private OrderCodec codec;
    @Autowired
    private OrderRepository orders;
    @Autowired
    private DeadLetterRepository deadLetters;
    @Autowired
    private TelemetryStore telemetry;

    @Test
    void storesAnOrderOnceHoweverOftenItIsDelivered() {
        OrderEvent order = order(false);
        kafka.send(Topics.ORDERS, order.orderId(), codec.encode(order));
        kafka.send(Topics.ORDERS, order.orderId(), codec.encode(order));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(orders.statusOf(order.orderId())).contains("COMPLETED");
            assertThat(telemetry.counters()).containsEntry(Counter.CONSUMER_DUPLICATES, 1L);
        });
    }

    @Test
    void retriesAPoisonOrderThenDeadLettersIt() {
        OrderEvent order = order(true);
        kafka.send(Topics.ORDERS, order.orderId(), codec.encode(order));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(deadLetters.latest(50))
                .filteredOn(letter -> order.orderId().equals(letter.orderId()))
                .singleElement()
                .satisfies(letter -> {
                    assertThat(letter.attempts()).isEqualTo(4);
                    assertThat(letter.reason()).isEqualTo("PoisonOrderException");
                }));
        assertThat(telemetry.counters().get(Counter.RETRIED)).isGreaterThanOrEqualTo(3);
        assertThat(orders.statusOf(order.orderId())).isEmpty();
    }

    @Test
    void deadLettersAMalformedMessageWithoutRetrying() {
        kafka.send(Topics.ORDERS, "junk", "{junk");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(deadLetters.latest(50))
                .filteredOn(letter -> "{junk".equals(letter.payload()))
                .extracting(DeadLetter::attempts, DeadLetter::reason)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(1, "InvalidOrderException")));
    }

    @Test
    void reportsItselfAndItsProbes() {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(telemetry.consumers())
                .singleElement()
                .satisfies(c -> assertThat(c.partitions()).containsExactly(0, 1, 2, 3, 4, 5)));
        for (String probe : new String[] {"liveness", "readiness"}) {
            assertThat(rest.getForEntity("/actuator/health/" + probe, String.class).getStatusCode())
                    .isEqualTo(HttpStatus.OK);
        }
    }

    private static OrderEvent order(boolean poison) {
        return new OrderEvent(UUID.randomUUID().toString(), "c", BigDecimal.TEN, "USD", Instant.now(), poison);
    }
}
