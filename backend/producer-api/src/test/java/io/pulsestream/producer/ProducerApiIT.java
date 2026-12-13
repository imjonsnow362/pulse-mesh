package io.pulsestream.producer;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulsestream.common.Topics;
import io.pulsestream.common.port.LatencySwitch;
import io.pulsestream.common.testing.Containers;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.ConsumerFactory;

@AutoConfigureObservability
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(Containers.class)
class ProducerApiIT {

    private static final Map<String, Object> ORDER = Map.of("customerId", "c-1", "amount", 12.5, "currency", "USD");

    @Autowired
    private TestRestTemplate rest;
    @Autowired
    private ConsumerFactory<String, String> consumers;
    @Autowired
    private LatencySwitch latency;
    @LocalServerPort
    private int port;

    @Test
    void publishesAnOrderOncePerIdempotencyKey() {
        String key = UUID.randomUUID().toString();

        var first = order(ORDER, "10.0.0.1", key);
        var second = order(ORDER, "10.0.0.1", key);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getBody()).containsEntry("duplicate", true)
                .containsEntry("orderId", first.getBody().get("orderId"));
        assertThat(publishedPayloads())
                .filteredOn(p -> p.contains((String) first.getBody().get("orderId"))).hasSize(1);
    }

    @Test
    void limitsEachClientSeparately() {
        List<HttpStatus> statuses = IntStream.range(0, 30)
                .mapToObj(i -> (HttpStatus) order(ORDER, "10.0.0.2", null).getStatusCode()).toList();

        assertThat(statuses.subList(0, 25)).containsOnly(HttpStatus.ACCEPTED);
        assertThat(statuses.subList(25, 30)).containsOnly(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(order(ORDER, "10.0.0.2", null).getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNotNull();
        assertThat(order(ORDER, "10.0.0.3", null).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    }

    @Test
    void rejectsInvalidRequests() {
        var response = order(Map.of("customerId", "", "amount", -1, "currency", "usd"), "10.0.0.4", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(post("/api/scenarios/burst", Map.of("count", 501)).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void latencyScenarioSetsAndClearsTheSharedSwitch() {
        post("/api/scenarios/latency", Map.of("delayMs", 300, "durationSeconds", 20));
        assertThat(latency.current()).hasValueSatisfying(
                i -> assertThat(i.delay()).isEqualTo(Duration.ofMillis(300)));

        post("/api/scenarios/latency", Map.of("durationSeconds", 0));
        assertThat(latency.current()).isEmpty();
    }

    @Test
    void allowsOnlyTheFrontendOrigins() {
        assertThat(preflight("http://localhost:3000")).isEqualTo(HttpStatus.OK);
        assertThat(preflight("https://pulse-mesh-abc123.vercel.app")).isEqualTo(HttpStatus.OK);
        assertThat(preflight("https://evil.example")).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    void streamsTelemetryAndServesTheDlqAndMetrics() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/stream/telemetry"))
                .timeout(Duration.ofSeconds(10)).build();
        try (var client = HttpClient.newHttpClient();
                var lines = client.send(request, BodyHandlers.ofLines()).body()) {
            assertThat(lines.filter(line -> line.startsWith("data:")).findFirst())
                    .hasValueSatisfying(data -> assertThat(data).contains("\"schemaVersion\":1",
                            "\"mode\":\"distributed\""));
        }
        assertThat(rest.getForObject("/api/dlq", String.class)).contains("\"total\":");
        assertThat(rest.getForObject("/actuator/prometheus", String.class)).contains("pulsestream_orders_total");
        for (String probe : new String[] {"liveness", "readiness"}) {
            assertThat(rest.getForEntity("/actuator/health/" + probe, String.class).getStatusCode())
                    .isEqualTo(HttpStatus.OK);
        }
    }

    /** The test client connects from localhost, a trusted proxy, so X-Forwarded-For names the client. */
    private ResponseEntity<Map> order(Object body, String clientIp, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Forwarded-For", clientIp);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(body, headers), Map.class);
    }

    private ResponseEntity<String> post(String path, Object body) {
        return rest.postForEntity(path, body, String.class);
    }

    private HttpStatus preflight(String origin) {
        HttpHeaders headers = new HttpHeaders();
        headers.setOrigin(origin);
        headers.setAccessControlRequestMethod(HttpMethod.POST);
        return (HttpStatus) rest.exchange("/api/orders", HttpMethod.OPTIONS, new HttpEntity<>(headers), String.class)
                .getStatusCode();
    }

    private List<String> publishedPayloads() {
        try (var consumer = consumers.createConsumer("producer-it", UUID.randomUUID().toString())) {
            var partitions = IntStream.range(0, 6).mapToObj(p -> new TopicPartition(Topics.ORDERS, p)).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var payloads = new java.util.ArrayList<String>();
            var records = consumer.poll(Duration.ofSeconds(5));
            while (!records.isEmpty()) {
                records.forEach(record -> payloads.add(record.value()));
                records = consumer.poll(Duration.ofSeconds(1));
            }
            return payloads;
        }
    }
}
