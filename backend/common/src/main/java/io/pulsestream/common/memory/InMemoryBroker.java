package io.pulsestream.common.memory;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import io.pulsestream.common.DeadLetter;
import io.pulsestream.common.OrderCodec;
import io.pulsestream.common.RetryPolicy;
import io.pulsestream.common.port.AssignmentSource;
import io.pulsestream.common.port.BacklogProbe;
import io.pulsestream.common.port.DeadLetterHandler;
import io.pulsestream.common.port.EventPublisher;
import io.pulsestream.common.port.OrderHandler;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.Telemetry;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Partitioned in-process stand-in for the {@code orders} and {@code orders.dlq} topics. One thread per
 * partition keeps per-key order, and retries block the partition just as Kafka's error handler does.
 */
@Component
@Profile("standalone")
public class InMemoryBroker implements EventPublisher, BacklogProbe, AssignmentSource, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(InMemoryBroker.class);

    private record Message(String payload, Map<String, String> headers) {
    }

    private final int partitions;
    private final List<BlockingQueue<Message>> queues;
    private final AtomicInteger[] backlog;
    private final List<Thread> workers = new ArrayList<>();

    private final ObjectProvider<OrderHandler> handler;
    private final ObjectProvider<DeadLetterHandler> deadLetters;
    private final RetryPolicy retryPolicy;
    private final OrderCodec codec;
    private final Telemetry telemetry;
    private final Tracer tracer;
    private final Propagator propagator;
    private final Clock clock;
    private volatile boolean running;

    public InMemoryBroker(ObjectProvider<OrderHandler> handler, ObjectProvider<DeadLetterHandler> deadLetters,
            RetryPolicy retryPolicy, OrderCodec codec, Telemetry telemetry, Tracer tracer, Propagator propagator,
            Clock clock, @Value("${pulsestream.partitions}") int partitions) {
        this.partitions = partitions;
        this.queues = IntStream.range(0, partitions)
                .<BlockingQueue<Message>>mapToObj(i -> new LinkedBlockingQueue<>(10_000))
                .toList();
        this.backlog = IntStream.range(0, partitions).mapToObj(i -> new AtomicInteger()).toArray(AtomicInteger[]::new);
        this.handler = handler;
        this.deadLetters = deadLetters;
        this.retryPolicy = retryPolicy;
        this.codec = codec;
        this.telemetry = telemetry;
        this.tracer = tracer;
        this.propagator = propagator;
        this.clock = clock;
    }

    @Override
    public CompletableFuture<Void> publish(String key, String payload) {
        int partition = Math.floorMod(key.hashCode(), partitions);
        Map<String, String> headers = new HashMap<>();
        Span span = tracer.nextSpan().name("orders send").start();
        try {
            propagator.inject(span.context(), headers, Map::put);
            backlog[partition].incrementAndGet();
            if (!queues.get(partition).offer(new Message(payload, headers))) {
                backlog[partition].decrementAndGet();
                return CompletableFuture.failedFuture(new IllegalStateException("Partition " + partition + " is full"));
            }
            return CompletableFuture.completedFuture(null);
        } finally {
            span.end();
        }
    }

    @Override
    public Map<Integer, Long> backlog() {
        Map<Integer, Long> result = new HashMap<>();
        for (int p = 0; p < partitions; p++) {
            result.put(p, (long) backlog[p].get());
        }
        return result;
    }

    @Override
    public List<Integer> assignedPartitions() {
        return IntStream.range(0, partitions).boxed().toList();
    }

    @Override
    public void start() {
        running = true;
        for (int p = 0; p < partitions; p++) {
            int partition = p;
            workers.add(Thread.ofPlatform().name("broker-" + p).daemon().start(() -> consume(partition)));
        }
    }

    @Override
    public void stop() {
        running = false;
        workers.forEach(Thread::interrupt);
        workers.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void consume(int partition) {
        while (running) {
            try {
                Message message = queues.get(partition).take();
                try {
                    deliver(message, partition);
                } finally {
                    backlog[partition].decrementAndGet();
                }
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                log.error("Lost a message on partition {}", partition, e);
            }
        }
    }

    private void deliver(Message message, int partition) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            Span span = propagator.extract(message.headers(), Map::get).name("orders receive").start();
            RuntimeException failure;
            try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
                OrderHandler target = handler.getIfAvailable();
                if (target != null) {
                    target.handle(message.payload(), partition);
                }
                return;
            } catch (RuntimeException e) {
                failure = e;
                span.error(e);
            } finally {
                span.end();
            }
            if (attempt >= retryPolicy.attemptsFor(failure)) {
                deadLetter(message.payload(), partition, failure, attempt);
                return;
            }
            telemetry.count(Counter.RETRIED);
            Thread.sleep(retryPolicy.delayBefore(attempt));
        }
    }

    private void deadLetter(String payload, int partition, RuntimeException failure, int attempts) {
        String orderId;
        try {
            orderId = codec.decode(payload).orderId();
        } catch (RuntimeException e) {
            orderId = null;
        }
        DeadLetterHandler target = deadLetters.getIfAvailable();
        if (target != null) {
            target.handle(new DeadLetter(null, orderId, partition, failure.getClass().getSimpleName(),
                    failure.getMessage(), attempts, payload, clock.instant()));
        }
    }
}
