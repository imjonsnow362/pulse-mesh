package io.pulsestream.common.config;

import io.pulsestream.common.RetryPolicy;
import java.time.Clock;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class CommonConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    RetryPolicy retryPolicy(
            @Value("${pulsestream.retry.initial-interval}") Duration initialInterval,
            @Value("${pulsestream.retry.multiplier}") double multiplier,
            @Value("${pulsestream.retry.max-retries}") int maxRetries) {
        return new RetryPolicy(initialInterval, multiplier, maxRetries);
    }
}
