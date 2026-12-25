package com.codingful.tandem.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What S13 prints of the relay's meters: each window on its own, from meters that only ever add up. */
class RelayReadingsTest {

    private final MetricsExporter exporter = new MetricsExporter("test");
    private final RelayReadings readings = exporter.readings();

    @AfterEach
    void closeExporter() {
        exporter.close();
    }

    private void publish(int events, Duration latency) {
        exporter.metrics().incrementPublished(events);
        for (int i = 0; i < events; i++) {
            exporter.metrics().recordPublishLatency(latency);
        }
    }

    @Test
    void GIVEN_a_fast_window_and_then_a_slow_one_WHEN_each_is_read_THEN_neither_shows_the_other() {
        publish(1_000, Duration.ofMillis(20));
        RelayReadings.Reading fast = readings.next(10);
        publish(50, Duration.ofSeconds(40));
        RelayReadings.Reading slow = readings.next(10);

        assertThat(fast.publishedPerSecond()).isEqualTo(100);
        assertThat(fast.latencySeconds()).isBetween(0.02, 0.05);
        assertThat(slow.publishedPerSecond()).isEqualTo(5);
        assertThat(slow.latencySeconds()).isBetween(40.0, 60.0);
    }

    @Test
    void GIVEN_few_slow_events_among_many_fast_ones_WHEN_read_THEN_they_count_only_past_one_in_twenty() {
        publish(96, Duration.ofMillis(20));
        publish(4, Duration.ofSeconds(40));
        assertThat(readings.next(1).latencySeconds()).isLessThan(1);

        publish(94, Duration.ofMillis(20));
        publish(6, Duration.ofSeconds(40));
        assertThat(readings.next(1).latencySeconds()).isGreaterThanOrEqualTo(40);
    }

    @Test
    void GIVEN_nothing_published_since_WHEN_read_again_THEN_there_is_no_latency_and_the_rate_is_zero() {
        publish(10, Duration.ofMillis(20));
        readings.next(1);

        RelayReadings.Reading idle = readings.next(1);

        assertThat(idle.publishedPerSecond()).isZero();
        assertThat(idle.latencySeconds()).isNaN();
    }

    @Test
    void GIVEN_a_wait_beyond_the_histogram_WHEN_read_THEN_it_is_told_from_one_that_fits() {
        publish(10, Duration.ofMinutes(20));

        assertThat(readings.next(1).latencySeconds()).isInfinite();
    }
}
