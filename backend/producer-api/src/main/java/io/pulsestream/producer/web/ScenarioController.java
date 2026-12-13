package io.pulsestream.producer.web;

import io.pulsestream.producer.service.ClientLimits;
import io.pulsestream.producer.service.ScenarioService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import java.time.Duration;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Every body is optional; omitted fields take the defaults below. */
@RestController
@RequestMapping("/api/scenarios")
public class ScenarioController {

    private final ScenarioService scenarios;
    private final ClientLimits limits;

    public ScenarioController(ScenarioService scenarios, ClientLimits limits) {
        this.scenarios = scenarios;
        this.limits = limits;
    }

    public record BurstRequest(@Min(1) @Max(500) Integer count) {
    }

    public record PoisonRequest(@Pattern(regexp = "failing|malformed") String type, @Min(1) @Max(10) Integer count) {
    }

    public record LatencyRequest(@Min(0) @Max(5000) Integer delayMs, @Min(0) @Max(120) Integer durationSeconds) {
    }

    @PostMapping("/burst")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ScenarioService.Burst burst(@Valid @RequestBody(required = false) BurstRequest body, HttpServletRequest request) {
        limits.checkScenario(request.getRemoteAddr());
        return scenarios.burst(body == null || body.count() == null ? 500 : body.count());
    }

    @PostMapping("/poison")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Map<String, Object> poison(@Valid @RequestBody(required = false) PoisonRequest body, HttpServletRequest request) {
        limits.checkScenario(request.getRemoteAddr());
        String type = body == null || body.type() == null ? "failing" : body.type();
        int count = body == null || body.count() == null ? 1 : body.count();
        scenarios.poison(type.equals("malformed"), count);
        return Map.of("type", type, "published", count);
    }

    @PostMapping("/latency")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Map<String, Object> latency(@Valid @RequestBody(required = false) LatencyRequest body, HttpServletRequest request) {
        limits.checkScenario(request.getRemoteAddr());
        int delayMs = body == null || body.delayMs() == null ? 2000 : body.delayMs();
        int seconds = body == null || body.durationSeconds() == null ? 30 : body.durationSeconds();
        scenarios.latency(Duration.ofMillis(delayMs), Duration.ofSeconds(seconds));
        return Map.of("delayMs", delayMs, "durationSeconds", seconds);
    }
}
