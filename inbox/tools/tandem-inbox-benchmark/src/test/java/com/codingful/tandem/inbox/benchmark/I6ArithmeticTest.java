package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.benchmark.scenario.I6Arithmetic;
import org.junit.jupiter.api.Test;

class I6ArithmeticTest {

    private static final long ORDERS = 20_000;

    @Test
    void GIVEN_orders_each_day_WHEN_the_marks_are_counted_THEN_there_is_one_per_order_ever_seen() {
        assertThat(I6Arithmetic.markRows(1, ORDERS)).isEqualTo(20_000);
        assertThat(I6Arithmetic.markRows(7, ORDERS)).isEqualTo(140_000);
        assertThat(I6Arithmetic.markRows(56, ORDERS)).isEqualTo(1_120_000);
    }

    @Test
    void GIVEN_a_7_day_retention_WHEN_processed_is_counted_THEN_it_grows_for_a_week_then_stays() {
        assertThat(I6Arithmetic.processedRows(1, ORDERS, 4, 7)).isEqualTo(80_000);
        assertThat(I6Arithmetic.processedRows(7, ORDERS, 4, 7)).isEqualTo(560_000);
        assertThat(I6Arithmetic.processedRows(8, ORDERS, 4, 7)).isEqualTo(560_000);
        assertThat(I6Arithmetic.processedRows(56, ORDERS, 4, 7)).isEqualTo(560_000);
    }

    @Test
    void GIVEN_orders_of_4_events_and_a_7_day_retention_WHEN_the_overtake_is_computed_THEN_it_is_day_29_in_week_5() {
        int day = I6Arithmetic.overtakeDay(4, 7);

        assertThat(day).isEqualTo(29);
        assertThat(I6Arithmetic.markRows(day, ORDERS)).isGreaterThan(I6Arithmetic.processedRows(day, ORDERS, 4, 7));
        assertThat(I6Arithmetic.markRows(day - 1, ORDERS))
                .isLessThanOrEqualTo(I6Arithmetic.processedRows(day - 1, ORDERS, 4, 7));
        assertThat(I6Arithmetic.weekOf(day)).isEqualTo(5);
    }

    @Test
    void GIVEN_days_WHEN_the_week_is_taken_THEN_days_1_to_7_are_week_1() {
        assertThat(I6Arithmetic.weekOf(1)).isEqualTo(1);
        assertThat(I6Arithmetic.weekOf(7)).isEqualTo(1);
        assertThat(I6Arithmetic.weekOf(8)).isEqualTo(2);
        assertThat(I6Arithmetic.weekOf(56)).isEqualTo(8);
    }
}
