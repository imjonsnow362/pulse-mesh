package io.pulsestream.standalone;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/** What the cloud profile resolves to. Only the configuration is loaded, so nothing is contacted. */
class CloudProfileConfigTest {

    @Configuration(proxyBeanMethods = false)
    static class NoBeans {
    }

    private static final Map<String, String> REQUIRED = Map.of(
            "SPRING_DATASOURCE_URL", "jdbc:postgresql://db.example.test/pulse?sslmode=require",
            "SPRING_DATASOURCE_USERNAME", "db-user",
            "SPRING_DATASOURCE_PASSWORD", "db-pass",
            "REDIS_URL", "rediss://default:redis-pass@redis.example.test:6379",
            "KAFKA_BOOTSTRAP_SERVERS", "kafka.example.test:12345",
            "KAFKA_SASL_USERNAME", "kafka-user",
            "KAFKA_SASL_PASSWORD", "kafka-pass");

    @Test
    void connectsToTheManagedServices() {
        Environment env = load(Map.of("KAFKA_CA_CERT", "ca-pem"));

        assertThat(env.getProperty("spring.datasource.url")).isEqualTo(REQUIRED.get("SPRING_DATASOURCE_URL"));
        assertThat(env.getProperty("spring.datasource.username")).isEqualTo("db-user");
        assertThat(env.getProperty("spring.data.redis.url")).isEqualTo(REQUIRED.get("REDIS_URL"));
        assertThat(env.getProperty("spring.autoconfigure.exclude[0]")).isNull();
        assertThat(env.getProperty("pulsestream.partitions")).isEqualTo("2");
        assertThat(env.getProperty("pulsestream.replicas")).isEqualTo("-1");
    }

    @Test
    void usesSaslOverTlsByDefault() {
        Map<String, Object> kafka = kafka(Map.of("KAFKA_CA_CERT", "ca-pem"));

        assertThat(kafka)
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-256")
                .containsEntry("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule "
                        + "required username=\"kafka-user\" password=\"kafka-pass\";")
                .containsEntry("ssl.truststore.type", "PEM")
                .doesNotContainKey("ssl.keystore.type");
        assertThat(kafka.get("ssl.truststore.certificates")).isEqualTo("ca-pem");
    }

    @Test
    void supportsAClientCertificateInstead() {
        Map<String, Object> kafka = kafka(Map.of("KAFKA_SECURITY_PROTOCOL", "SSL", "KAFKA_CA_CERT", "ca-pem",
                "KAFKA_CLIENT_CERT", "cert-pem", "KAFKA_CLIENT_KEY", "key-pem"));

        assertThat(kafka).containsEntry("security.protocol", "SSL").containsEntry("ssl.keystore.type", "PEM");
        assertThat(kafka.get("ssl.keystore.certificate.chain")).isEqualTo("cert-pem");
        assertThat(kafka.get("ssl.keystore.key")).isEqualTo("key-pem");
    }

    @Test
    void addsNoCertificateSettingsWhenNoneAreGiven() {
        // Unset and blank variables both count as absent.
        assertThat(kafka(Map.of("KAFKA_CA_CERT", "", "KAFKA_CLIENT_CERT", " "))).doesNotContainKeys("ssl.truststore.type", "ssl.truststore.certificates",
                "ssl.keystore.type", "ssl.keystore.key");
    }

    @Test
    void anUnsetCertificateLeavesNoSettingBehind() {
        assertThat(kafka(Map.of())).doesNotContainKeys("ssl.truststore.type", "ssl.truststore.certificates",
                "ssl.keystore.type", "ssl.keystore.certificate.chain", "ssl.keystore.key");
    }

    @Test
    void thePartitionCountCanBeOverridden() {
        assertThat(load(Map.of("PULSESTREAM_PARTITIONS", "4")).getProperty("pulsestream.partitions")).isEqualTo("4");
    }

    private static Map<String, Object> kafka(Map<String, String> extra) {
        return Binder.get(load(extra)).bind("spring.kafka", Bindable.of(KafkaProperties.class)).get()
                .buildProducerProperties(null);
    }

    private static Environment load(Map<String, String> extra) {
        Map<String, String> variables = new HashMap<>(REQUIRED);
        variables.putAll(extra);
        String[] args = Stream.concat(Stream.of("--spring.profiles.active=cloud"),
                        variables.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue()))
                .toArray(String[]::new);
        try (var context = new SpringApplicationBuilder(NoBeans.class).web(WebApplicationType.NONE).run(args)) {
            return context.getEnvironment();
        }
    }
}
