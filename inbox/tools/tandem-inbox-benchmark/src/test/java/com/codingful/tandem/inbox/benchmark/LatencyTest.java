package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class LatencyTest {

    @Test
    void GIVEN_durations_WHEN_recorded_THEN_the_percentiles_are_in_milliseconds() {
        Latency latency = new Latency();
        for (int i = 1; i <= 1000; i++) {
            latency.record(i * 1_000_000L);
        }

        assertThat(latency.count()).isEqualTo(1000);
        assertThat(latency.p50Ms()).isBetween(499.0, 501.0);
        assertThat(latency.p99Ms()).isBetween(989.0, 991.0);
    }

    @Test
    void GIVEN_a_warm_up_WHEN_discarded_THEN_only_what_follows_is_kept() {
        Latency latency = new Latency();
        latency.record(5_000_000_000L);
        latency.discard();
        latency.record(1_000_000L);

        assertThat(latency.count()).isEqualTo(1);
        assertThat(latency.p99Ms()).isBetween(0.99, 1.01);
    }

    @Test
    void GIVEN_a_duration_above_the_ceiling_WHEN_recorded_THEN_it_is_clamped_to_ten_seconds() {
        Latency latency = new Latency();
        latency.record(60_000_000_000L);

        assertThat(latency.histogram().getMaxValue()).isBetween(9_900_000_000L, 10_100_000_000L);
    }

    @Test
    void GIVEN_recorded_durations_WHEN_turned_into_rows_THEN_the_percentiles_are_named() {
        Latency latency = new Latency();
        latency.record(2_000_000L);

        assertThat(latency.rows("v", "latency")).extracting(Row::metric)
                .containsExactly("latency.count", "latency.p50", "latency.p99", "latency.p99.9", "latency.max");
    }
}
