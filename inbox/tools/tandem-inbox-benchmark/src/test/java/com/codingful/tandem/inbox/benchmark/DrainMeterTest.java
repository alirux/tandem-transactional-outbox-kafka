package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DrainMeterTest {

    @Test
    void GIVEN_a_drain_shorter_than_the_warm_up_WHEN_measured_THEN_the_first_half_is_discarded_and_the_rest_counted() throws Exception {
        DrainMeter meter = new DrainMeter(100, 3600);

        for (int i = 0; i < 100; i++) {
            long start = meter.begin();
            Thread.sleep(0, 200_000);
            meter.end(start);
        }

        DrainMeter.Result result = meter.result();
        assertThat(result.processed()).isEqualTo(100);
        assertThat(result.measured()).isBetween(49L, 51L);
        assertThat(result.throughput()).isPositive();
        assertThat(meter.await(Duration.ofMillis(10))).isTrue();
        assertThat(meter.latency().count()).isEqualTo(result.measured());
    }

    @Test
    void GIVEN_a_failure_WHEN_counted_THEN_it_is_handled_but_not_measured() throws Exception {
        DrainMeter meter = new DrainMeter(2, 0);

        meter.end(meter.begin());
        meter.begin();
        meter.fail();

        assertThat(meter.result().failures()).isEqualTo(1);
        assertThat(meter.result().processed()).isEqualTo(2);
        assertThat(meter.await(Duration.ofMillis(10))).isTrue();
    }

    @Test
    void GIVEN_records_missing_WHEN_awaited_THEN_it_times_out() throws Exception {
        assertThat(new DrainMeter(5, 0).await(Duration.ofMillis(20))).isFalse();
    }
}
