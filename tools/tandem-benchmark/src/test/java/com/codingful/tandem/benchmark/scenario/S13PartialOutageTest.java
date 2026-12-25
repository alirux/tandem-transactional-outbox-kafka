package com.codingful.tandem.benchmark.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.benchmark.BenchmarkConfig;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class S13PartialOutageTest {

    @Test
    void GIVEN_a_full_run_WHEN_the_outages_are_sized_THEN_the_silent_one_is_capped_and_the_other_lasts_the_whole_run() {
        assertThat(outages(BenchmarkConfig.defaults()))
                .containsExactly(Duration.ofSeconds(40), BenchmarkConfig.defaults().duration());
    }

    @Test
    void GIVEN_a_very_short_run_WHEN_the_outages_are_sized_THEN_both_stay_long_enough_for_a_partition_to_count_as_stopped() {
        assertThat(outages(BenchmarkConfig.defaults().toSmoke()))
                .containsExactly(Duration.ofSeconds(5), Duration.ofSeconds(10));
    }

    @Test
    void GIVEN_two_outages_asked_for_WHEN_they_are_sized_THEN_each_cell_takes_its_own_as_given() {
        List<Duration> asked = List.of(Duration.ofSeconds(3), Duration.ofSeconds(90));

        assertThat(outages(BenchmarkConfig.builder().outages(asked).build())).isEqualTo(asked);
    }

    @Test
    void GIVEN_a_ladder_meant_for_another_scenario_WHEN_the_outages_are_sized_THEN_it_is_not_taken() {
        List<Duration> ladder = List.of(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(3));

        assertThat(outages(BenchmarkConfig.builder().outages(ladder).build()))
                .isEqualTo(outages(BenchmarkConfig.defaults()));
    }

    @Test
    void GIVEN_outages_of_any_length_WHEN_they_are_sampled_THEN_at_least_two_windows_fit_in_each() {
        for (BenchmarkConfig cfg : List.of(BenchmarkConfig.defaults(), BenchmarkConfig.defaults().toSmoke())) {
            assertThat(S13PartialOutage.cellsFor(cfg)).allSatisfy(cell ->
                    assertThat(cell.window().multipliedBy(2)).isLessThanOrEqualTo(cell.outage()));
        }
    }

    private static List<Duration> outages(BenchmarkConfig cfg) {
        return S13PartialOutage.cellsFor(cfg).stream().map(S13PartialOutage.Cell::outage).toList();
    }
}
