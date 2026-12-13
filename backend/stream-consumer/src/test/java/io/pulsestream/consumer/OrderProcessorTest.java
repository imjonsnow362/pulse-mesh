package io.pulsestream.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.pulsestream.common.InvalidOrderException;
import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.OrderEvent;
import io.pulsestream.common.db.OrderRepository;
import io.pulsestream.common.memory.InMemoryIdempotencyStore;
import io.pulsestream.common.memory.InMemoryTelemetryStore;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.math.BigDecimal;
import java.time.Clock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderProcessorTest {

    private final OrderCodec codec = new OrderCodec(new ObjectMapper().registerModule(new JavaTimeModule()));
    private final Clock clock = Clock.systemUTC();
    private final InMemoryTelemetryStore store = new InMemoryTelemetryStore(clock);
    private final OrderRepository orders = mock(OrderRepository.class);
    private final CircuitBreaker breaker = CircuitBreaker.ofDefaults("payment");
    private OrderProcessor processor;

    @BeforeEach
    void setUp() {
        when(orders.insert(any(), any(), anyInt(), any())).thenReturn(true);
        processor = new OrderProcessor(codec, new InMemoryIdempotencyStore(clock), mock(PaymentGateway.class),
                breaker, orders, new Telemetry(store, new SimpleMeterRegistry()), store, clock);
    }

    @Test
    void storesTheOrderOnceAndCountsTheRepeat() {
        String payload = payload(false);

        processor.handle(payload, 2);
        processor.handle(payload, 2);

        verify(orders).insert(any(), eq("COMPLETED"), eq(2), any());
        assertThat(store.counters()).containsEntry(Counter.PROCESSED, 1L)
                .containsEntry(Counter.CONSUMER_DUPLICATES, 1L);
        assertThat(store.partitionCounts()).containsEntry(2, 2L);
    }

    @Test
    void aRowThatAlreadyExistsIsADuplicate() {
        when(orders.insert(any(), any(), anyInt(), any())).thenReturn(false);

        processor.handle(payload(false), 0);

        assertThat(store.counters()).containsEntry(Counter.CONSUMER_DUPLICATES, 1L)
                .doesNotContainKey(Counter.PROCESSED);
    }

    @Test
    void anOpenBreakerDefersInsteadOfFailing() {
        breaker.transitionToOpenState();

        processor.handle(payload(false), 0);

        verify(orders).insert(any(), eq("DEFERRED"), eq(0), any());
        assertThat(store.counters()).containsEntry(Counter.DEFERRED, 1L);
    }

    @Test
    void poisonAndMalformedOrdersThrow() {
        assertThatThrownBy(() -> processor.handle(payload(true), 0)).isInstanceOf(PoisonOrderException.class);
        assertThatThrownBy(() -> processor.handle("not json", 0)).isInstanceOf(InvalidOrderException.class);
    }

    private String payload(boolean poison) {
        return codec.encode(new OrderEvent("order-1", "c", BigDecimal.TEN, "USD", clock.instant(), poison));
    }
}
