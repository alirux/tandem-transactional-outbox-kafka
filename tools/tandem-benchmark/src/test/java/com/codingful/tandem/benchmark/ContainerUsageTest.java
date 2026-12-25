package com.codingful.tandem.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ContainerUsageTest {

    @Test
    void GIVEN_the_figures_of_a_container_WHEN_they_are_read_THEN_the_file_cache_it_can_drop_is_not_counted() {
        assertThat(ContainerUsage.parse("""
                usage_usec 1500000
                user_usec 1000000
                anon 100
                inactive_file 3000
                active_file 500
                current 10000
                """)).contains(new ContainerUsage(1_500_000, 7_000));
    }

    @Test
    void GIVEN_a_host_that_does_not_give_every_figure_WHEN_they_are_read_THEN_there_is_no_usage_to_report() {
        assertThat(ContainerUsage.parse("usage_usec 1500000\ncurrent 10000\n")).isEmpty();
        assertThat(ContainerUsage.parse("")).isEmpty();
    }
}
