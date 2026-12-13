package io.pulsestream.producer.web;

import io.pulsestream.common.DeadLetter;
import io.pulsestream.common.db.DeadLetterRepository;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DlqController {

    private final DeadLetterRepository deadLetters;

    public DlqController(DeadLetterRepository deadLetters) {
        this.deadLetters = deadLetters;
    }

    public record DlqPage(long total, List<DeadLetter> items) {
    }

    @GetMapping("/api/dlq")
    DlqPage list(@RequestParam(defaultValue = "50") int limit) {
        return new DlqPage(deadLetters.count(), deadLetters.latest(Math.clamp(limit, 1, 200)));
    }
}
