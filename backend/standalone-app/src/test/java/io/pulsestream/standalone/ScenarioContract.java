package io.pulsestream.standalone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.pulsestream.common.db.OrderRepository;
import io.pulsestream.common.telemetry.ConsumerStatus;
import io.pulsestream.common.telemetry.Counter;
import io.pulsestream.common.telemetry.TelemetrySnapshot;
import io.pulsestream.producer.telemetry.TelemetrySnapshots;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/** The behaviour both modes must show, with timings shortened so the suite stays quick. */
@AutoConfigureObservability
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = {
        "pulsestream.retry.initial-interval=50ms",
        "pulsestream.breaker.slow-call-threshold=200ms",
        "pulsestream.breaker.open-duration=3s",
        "pulsestream.rate-limit.scenarios=1000"})
abstract class ScenarioContract {

    private static final Duration PATIENCE = Duration.ofSeconds(60);
    private static final Map<String, Object> ORDER = Map.of("customerId", "c-1", "amount", 12.5, "currency", "USD");

    @Autowired
    private TestRestTemplate rest;
    @Autowired
    private TelemetrySnapshots snapshots;
    @Autowired
    private OrderRepository orders;
    @LocalServerPort
    private int port;

    abstract String mode();

    @Test
    void anOrderIsProcessedAndARepeatedKeyIsNot() {
        String key = UUID.randomUUID().toString();

        var first = order("10.1.0.1", key);
        var second = order("10.1.0.1", key);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        String orderId = (String) first.getBody().get("orderId");
        await().atMost(PATIENCE).untilAsserted(() -> assertThat(orders.statusOf(orderId)).isPresent());
    }

    @Test
    void ordersOverTheLimitAreRejected() {
        long before = total(Counter.RATE_LIMITED);

        List<HttpStatus> statuses = IntStream.range(0, 40)
                .mapToObj(i -> (HttpStatus) order("10.1.0.2", null).getStatusCode()).toList();

        assertThat(statuses).filteredOn(HttpStatus.TOO_MANY_REQUESTS::equals).hasSize(15);
        assertThat(total(Counter.RATE_LIMITED)).isEqualTo(before + 15);
    }

    @Test
    void aBurstIsProcessedAndItsDuplicatesDropped() {
        long processed = total(Counter.PROCESSED) + total(Counter.DEFERRED);
        long duplicates = total(Counter.CONSUMER_DUPLICATES);

        post("/api/scenarios/burst", Map.of("count", 500));

        await().atMost(PATIENCE).untilAsserted(() -> {
            assertThat(total(Counter.PROCESSED) + total(Counter.DEFERRED)).isGreaterThanOrEqualTo(processed + 500);
            assertThat(total(Counter.CONSUMER_DUPLICATES)).isGreaterThanOrEqualTo(duplicates + 25);
            assertThat(snapshot().partitions()).allSatisfy(p -> assertThat(p.lag()).isZero());
        });
    }

    @Test
    void poisonOrdersEndUpInTheDlq() {
        long retried = total(Counter.RETRIED);
        long dead = total(Counter.DEAD_LETTERED);

        post("/api/scenarios/poison", Map.of("type", "failing"));
        post("/api/scenarios/poison", Map.of("type", "malformed"));

        await().atMost(PATIENCE).untilAsserted(
                () -> assertThat(total(Counter.DEAD_LETTERED)).isEqualTo(dead + 2));
        assertThat(total(Counter.RETRIED)).isEqualTo(retried + 3);
        assertThat(rest.getForObject("/api/dlq", String.class))
                .contains("PoisonOrderException", "InvalidOrderException", "\"attempts\":4", "\"attempts\":1");
    }

    @Test
    void latencyOpensTheBreakerWhichClosesAgain() {
        long deferred = total(Counter.DEFERRED);

        post("/api/scenarios/latency", Map.of("delayMs", 400, "durationSeconds", 6));
        post("/api/scenarios/burst", Map.of("count", 60));

        await().atMost(PATIENCE).untilAsserted(() -> assertThat(total(Counter.DEFERRED)).isGreaterThan(deferred));
        await().atMost(PATIENCE).until(() -> !snapshot().latencyInjection().active());
        // The breaker needs traffic to close again.
        await().atMost(PATIENCE).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            post("/api/scenarios/burst", Map.of("count", 5));
            assertThat(snapshot().consumers()).isNotEmpty()
                    .extracting(ConsumerStatus::circuitBreaker).containsOnly("CLOSED");
        });
    }

    @Test
    void telemetryIsStreamedWithSpans() throws Exception {
        order("10.1.0.3", null);
        await().atMost(PATIENCE).untilAsserted(() -> assertThat(snapshot().recentSpans()).isNotEmpty());

        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/stream/telemetry"))
                .timeout(Duration.ofSeconds(10)).build();
        try (var client = HttpClient.newHttpClient();
                var lines = client.send(request, BodyHandlers.ofLines()).body()) {
            assertThat(lines.filter(line -> line.startsWith("data:")).limit(2).toList())
                    .hasSize(2)
                    .allSatisfy(data -> assertThat(data).contains("\"mode\":\"" + mode() + "\""));
        }
    }

    @Test
    void exposesProbesAndMetrics() {
        for (String probe : new String[] {"liveness", "readiness"}) {
            assertThat(rest.getForEntity("/actuator/health/" + probe, String.class).getStatusCode())
                    .isEqualTo(HttpStatus.OK);
        }
        assertThat(rest.getForObject("/actuator/prometheus", String.class))
                .contains("pulsestream_orders_total", "resilience4j_circuitbreaker_state");
    }

    private TelemetrySnapshot snapshot() {
        return snapshots.take(null);
    }

    private long total(Counter counter) {
        return snapshot().totals().get(counter.key());
    }

    private void post(String path, Object body) {
        assertThat(rest.postForEntity(path, body, String.class).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    }

    private ResponseEntity<Map> order(String clientIp, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Forwarded-For", clientIp);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(ORDER, headers), Map.class);
    }
}
