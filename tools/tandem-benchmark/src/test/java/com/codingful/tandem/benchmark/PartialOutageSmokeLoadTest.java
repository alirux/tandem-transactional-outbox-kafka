package com.codingful.tandem.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.benchmark.scenario.S13PartialOutage;
import com.codingful.tandem.benchmark.scenario.ScenarioContext;
import com.codingful.tandem.benchmark.scenario.ScenarioResult;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * CI smoke check of the partial broker outage (LLD-benchmark §8.6), apart from {@link SmokeLoadTest} because it needs
 * three brokers. Correctness only, plus one thing a full run merely reports: that the fault was observed. Without it a
 * relay that never put a row off would pass here, and that behaviour is what the scenario exists for.
 */
@Tag("integration")
class PartialOutageSmokeLoadTest {

    /** Enough for every partition to have rows waiting, with the two workers of the smoke sizing. */
    private static final double RATE_PER_SECOND = 200;

    @Test
    void s13PartialOutageSmoke() throws Exception {
        BenchmarkConfig config = BenchmarkConfig.defaults().toSmoke().toBuilder()
                .broker(Broker.KAFKA_CLUSTER)
                .offeredRate(RATE_PER_SECOND)
                .build();
        try (BenchmarkEnvironment env = new BenchmarkEnvironment(config).start()) {
            ScenarioResult result = new S13PartialOutage().run(new ScenarioContext(env, config));

            assertThat(result.passed()).as("%s: %s", result.scenarioId(), result.summary()).isTrue();
            assertThat(result.metrics())
                    .containsEntry("silent." + S13PartialOutage.FAULT_OBSERVED, true)
                    .containsEntry("flapping." + S13PartialOutage.FAULT_OBSERVED, true);
            // The relay's own gauge must see the fault too: 7 partitions of 8 in the first cell, at least 4 in the second.
            assertThat((int) result.metrics().get("silent." + S13PartialOutage.STOPPED_DESTINATIONS)).isEqualTo(7);
            assertThat((int) result.metrics().get("flapping." + S13PartialOutage.STOPPED_DESTINATIONS))
                    .isBetween(4, 7);
        }
    }
}
