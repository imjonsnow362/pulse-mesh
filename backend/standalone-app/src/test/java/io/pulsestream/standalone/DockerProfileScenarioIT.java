package io.pulsestream.standalone;

import io.pulsestream.common.testing.Containers;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

/** The same behaviour against real Kafka, Redis and PostgreSQL. */
@ActiveProfiles("docker")
@Import(Containers.class)
class DockerProfileScenarioIT extends ScenarioContract {

    @Override
    String mode() {
        return "distributed";
    }
}
