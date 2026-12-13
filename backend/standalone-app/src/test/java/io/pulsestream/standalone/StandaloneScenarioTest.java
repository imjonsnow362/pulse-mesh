package io.pulsestream.standalone;

/** No Kafka, Redis or PostgreSQL: the default profile of this module. */
class StandaloneScenarioTest extends ScenarioContract {

    @Override
    String mode() {
        return "standalone";
    }
}
