package io.pulsestream.common.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** The checked-in sample is what the frontend is built against, so it must match the records exactly. */
class TelemetryContractTest {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    @Test
    void sampleRoundTripsThroughTheSnapshotModel() throws Exception {
        try (var sample = getClass().getResourceAsStream("/contract/telemetry.sample.json")) {
            var json = mapper.readTree(sample);
            var snapshot = mapper.treeToValue(json, TelemetrySnapshot.class);

            assertThat(mapper.readTree(mapper.writeValueAsString(snapshot))).isEqualTo(json);
            assertThat(snapshot.schemaVersion()).isEqualTo(TelemetrySnapshot.SCHEMA_VERSION);
            assertThat(snapshot.totals().keySet())
                    .containsExactlyElementsOf(Arrays.stream(Counter.values()).map(Counter::key).toList());
        }
    }
}
