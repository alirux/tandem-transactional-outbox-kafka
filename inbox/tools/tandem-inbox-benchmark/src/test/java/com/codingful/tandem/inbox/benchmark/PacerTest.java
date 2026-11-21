package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PacerTest {

    @Test
    void GIVEN_a_rate_WHEN_the_intended_times_are_computed_THEN_they_are_spaced_by_the_period_from_the_start() {
        Pacer pacer = new Pacer(1_000_000_000L, 100);

        assertThat(pacer.intendedNanos(0)).isEqualTo(1_000_000_000L);
        assertThat(pacer.intendedNanos(1)).isEqualTo(1_010_000_000L);
        assertThat(pacer.intendedNanos(100)).isEqualTo(2_000_000_000L);
    }

    @Test
    void GIVEN_a_rate_that_does_not_divide_a_second_WHEN_computed_THEN_the_error_does_not_accumulate() {
        Pacer pacer = new Pacer(0, 3);

        assertThat(pacer.intendedNanos(3)).isEqualTo(1_000_000_000L);
        assertThat(pacer.intendedNanos(3_000_000)).isEqualTo(1_000_000_000_000_000L);
    }

    @Test
    void GIVEN_an_event_long_overdue_WHEN_awaited_THEN_it_returns_at_once_with_the_intended_time_not_the_current_one() {
        long start = System.nanoTime() - 10_000_000_000L;
        Pacer pacer = new Pacer(start, 10);
        long before = System.nanoTime();

        long intended = pacer.awaitIntended(5);

        assertThat(intended).isEqualTo(start + 500_000_000L);
        assertThat(System.nanoTime() - before).isLessThan(100_000_000L);
        assertThat(before - intended).as("the delay stays in the latency").isGreaterThan(9_000_000_000L);
    }

    @Test
    void GIVEN_an_event_in_the_future_WHEN_awaited_THEN_it_waits_for_it() {
        Pacer pacer = new Pacer(System.nanoTime(), 20);

        long intended = pacer.awaitIntended(2);

        assertThat(System.nanoTime()).isGreaterThanOrEqualTo(intended);
    }

    @Test
    void GIVEN_a_duration_WHEN_counted_THEN_the_schedule_holds_rate_times_seconds() {
        assertThat(new Pacer(0, 250).eventsIn(4_000_000_000L)).isEqualTo(1000);
    }

    @Test
    void GIVEN_a_rate_below_one_WHEN_created_THEN_it_is_refused() {
        assertThatThrownBy(() -> new Pacer(0, 0)).isInstanceOf(IllegalArgumentException.class);
    }
}
