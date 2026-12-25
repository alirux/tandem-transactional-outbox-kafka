package com.codingful.tandem.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.assertj.core.data.Percentage;
import org.junit.jupiter.api.Test;

class LatencyRecorderTest {

    /** The histogram keeps three significant digits. */
    private static final Percentage PRECISION = Percentage.withPercentage(0.1);

    @Test
    void GIVEN_one_delay_far_above_the_others_WHEN_a_window_closes_THEN_it_is_the_longest_and_the_next_window_forgets_it() {
        LatencyRecorder recorder = new LatencyRecorder(Duration.ofMinutes(10));
        Duration outlier = Duration.ofSeconds(90);
        for (int i = 0; i < 10_000; i++) {
            recorder.record(Duration.ofMillis(5));
        }
        recorder.record(outlier);

        LatencySnapshot window = recorder.snapshot();
        LatencySnapshot next = recorder.snapshot();

        assertThat(window.max().toNanos()).isCloseTo(outlier.toNanos(), PRECISION);
        assertThat(window.p999()).isLessThan(Duration.ofSeconds(1));
        assertThat(next.max()).isZero();
    }
}
