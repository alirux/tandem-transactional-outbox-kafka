package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.util.List;
import org.junit.jupiter.api.Test;

class CpuUsageTest {

    private static final long S = 1_000_000_000L;

    @Test
    void GIVEN_two_readings_WHEN_the_window_is_computed_THEN_it_holds_the_deltas() {
        var from = new CpuUsage.Snapshot(10 * S, 5 * S, 100 * S, 50 * S, 1_000);
        var to = new CpuUsage.Snapshot(30 * S, 15 * S, 130 * S, 60 * S, 21_000);

        CpuUsage.Window window = CpuUsage.between(from, to);

        assertThat(window.seconds()).isEqualTo(20.0);
        assertThat(window.harnessSeconds()).isEqualTo(10.0);
        assertThat(window.databaseSeconds()).isEqualTo(30.0);
        assertThat(window.kafkaSeconds()).isEqualTo(10.0);
        assertThat(window.events()).isEqualTo(20_000);
        assertThat(window.totalSeconds()).isEqualTo(50.0);
    }

    @Test
    void GIVEN_a_counter_that_went_backwards_WHEN_the_window_is_computed_THEN_it_counts_as_zero() {
        var from = new CpuUsage.Snapshot(0, 10 * S, 10 * S, 10 * S, 10);
        var to = new CpuUsage.Snapshot(S, 5 * S, 5 * S, 5 * S, 5);

        CpuUsage.Window window = CpuUsage.between(from, to);

        assertThat(window.totalSeconds()).isZero();
        assertThat(window.events()).isZero();
    }

    @Test
    void GIVEN_cpu_seconds_and_events_WHEN_per_thousand_THEN_milliseconds_of_cpu_per_thousand_events() {
        assertThat(CpuUsage.perThousand(10.0, 20_000)).isCloseTo(500.0, within(1e-9));
        assertThat(CpuUsage.perThousand(1.0, 0)).isZero();
    }

    @Test
    void GIVEN_a_window_WHEN_rows_THEN_every_component_has_a_total_and_a_per_thousand_row() {
        var window = new CpuUsage.Window(20, 10, 30, 10, 20_000);

        List<Row> rows = window.rows("inline", Database.POSTGRES);

        assertThat(rows).extracting(Row::metric).contains("cpu.harness", "cpu.postgres", "cpu.kafka",
                "cpu.harness.per_1k", "cpu.postgres.per_1k", "cpu.kafka.per_1k", "cpu.total.per_1k");
        assertThat(rows).filteredOn(row -> row.metric().equals("cpu.total.per_1k")).singleElement()
                .satisfies(row -> {
                    assertThat(row.value()).isEqualTo("2500.000");
                    assertThat(row.unit()).isEqualTo("ms/1k events");
                });
        assertThat(rows).filteredOn(row -> row.metric().equals("cpu.postgres")).singleElement()
                .extracting(Row::unit).isEqualTo("core-s");
    }

    @Test
    void GIVEN_two_samples_WHEN_interpolated_THEN_the_counter_is_linear_between_them_and_held_outside() {
        assertThat(CpuUsage.interpolate(10, 100, 20, 200, 15)).isEqualTo(150);
        assertThat(CpuUsage.interpolate(10, 100, 20, 200, 5)).isEqualTo(100);
        assertThat(CpuUsage.interpolate(10, 100, 20, 200, 25)).isEqualTo(200);
        assertThat(CpuUsage.interpolate(10, 100, 10, 100, 10)).isEqualTo(100);
    }

    @Test
    void GIVEN_two_counters_WHEN_cores_THEN_the_average_cores_used() {
        assertThat(CpuUsage.cores(0, 3 * S, 2 * S)).isEqualTo(1.5);
        assertThat(CpuUsage.cores(0, S, 0)).isZero();
    }

    @Test
    void GIVEN_a_sample_WHEN_formatted_THEN_it_is_a_line_of_the_time_series() {
        assertThat(Timeline.line(3.0, "I1", "inline", 1.25, 0.5, 0.125, 4200, 64L << 20, 128L << 20, 256L << 20))
                .isEqualTo("3.0,I1,inline,1.250,0.500,0.125,4200,64,128,256");
        assertThat(Timeline.header(Database.POSTGRES)).isEqualTo(
                "elapsed_s,scenario,variant,harness_cpu_cores,postgres_cpu_cores,kafka_cpu_cores,records_done,"
                        + "harness_heap_mib,postgres_memory_mib,kafka_memory_mib");
    }
}
