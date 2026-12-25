package com.codingful.tandem.core.port;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class StoppedDestinationTest {

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t"})
    void GIVEN_a_destination_without_a_name_WHEN_it_is_reported_as_stopped_THEN_it_is_refused(String blank) {
        assertThatThrownBy(() -> StoppedDestination.of(blank, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void GIVEN_a_stop_of_a_negative_length_WHEN_it_is_reported_THEN_it_is_refused_and_one_that_has_just_begun_is_not() {
        assertThatThrownBy(() -> StoppedDestination.of("orders-1", Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(StoppedDestination.of("orders-1", Duration.ZERO).duration()).isZero();
    }

    @Test
    void GIVEN_a_name_or_a_length_missing_WHEN_a_stop_is_reported_THEN_it_is_refused() {
        assertThatThrownBy(() -> StoppedDestination.of(null, Duration.ZERO)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> StoppedDestination.of("orders-1", null)).isInstanceOf(NullPointerException.class);
    }
}
