package io.pulsestream.standalone;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.Profiles;
import org.springframework.util.StringUtils;

/**
 * In the {@code cloud} profile, turns the PEM variables into Kafka SSL properties. This is code rather than
 * YAML because a property must be absent, not empty, when its variable is: the client rejects an empty
 * certificate. Registered in {@code META-INF/spring.factories}.
 */
public class CloudKafkaCertificates implements EnvironmentPostProcessor {

    private static final String SSL = "spring.kafka.ssl.";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (!environment.acceptsProfiles(Profiles.of("cloud"))) {
            return;
        }
        Map<String, Object> properties = new HashMap<>();
        String ca = environment.getProperty("KAFKA_CA_CERT");
        if (StringUtils.hasText(ca)) {
            properties.put(SSL + "trust-store-type", "PEM");
            properties.put(SSL + "trust-store-certificates", ca);
        }
        String certificate = environment.getProperty("KAFKA_CLIENT_CERT");
        if (StringUtils.hasText(certificate)) {
            properties.put(SSL + "key-store-type", "PEM");
            properties.put(SSL + "key-store-certificate-chain", certificate);
            properties.put(SSL + "key-store-key", environment.getProperty("KAFKA_CLIENT_KEY"));
        }
        environment.getPropertySources().addLast(new MapPropertySource("cloudKafkaCertificates", properties));
    }
}
