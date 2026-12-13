package io.pulsestream.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class StreamConsumerApplicationTest {

    @Autowired
    private TestRestTemplate rest;

    @Test
    void livenessAndReadinessProbesAreUp() {
        for (String probe : new String[] {"liveness", "readiness"}) {
            var response = rest.getForEntity("/actuator/health/" + probe, String.class);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(response.getBody()).contains("UP");
        }
    }
}
