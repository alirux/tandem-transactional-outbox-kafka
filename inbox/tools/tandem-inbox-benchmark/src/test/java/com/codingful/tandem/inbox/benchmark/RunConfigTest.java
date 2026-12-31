package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

class RunConfigTest {

    private static final List<String> KNOWN = List.of("I1", "I2", "I3", "E1");

    @Test
    void GIVEN_no_arguments_WHEN_parsed_THEN_the_defaults_apply_and_every_scenario_runs() {
        RunConfig config = RunConfig.parse(new String[0], KNOWN);

        assertThat(config.smoke()).isFalse();
        assertThat(config.duration()).isEqualTo(60);
        assertThat(config.warmup()).isEqualTo(20);
        assertThat(config.rate()).isEqualTo(500);
        assertThat(config.aggregates()).isEqualTo(20_000);
        assertThat(config.connections()).isEqualTo(16);
        assertThat(config.ids()).containsExactlyElementsOf(KNOWN);
        assertThat(config.out().toString()).startsWith("build/benchmark/");
    }

    @Test
    void GIVEN_smoke_WHEN_parsed_THEN_the_smoke_sizes_apply_unless_an_option_overrides_them() {
        RunConfig config = RunConfig.parse(new String[] {"--smoke", "--rate=50", "I1,I3"}, KNOWN);

        assertThat(config.smoke()).isTrue();
        assertThat(config.duration()).isEqualTo(2);
        assertThat(config.warmup()).isEqualTo(1);
        assertThat(config.rate()).isEqualTo(50);
        assertThat(config.drainRecords()).isEqualTo(3_000);
        assertThat(config.markSizes()).containsExactly(10_000, 100_000);
        assertThat(config.weeks()).isEqualTo(2);
        assertThat(config.ids()).containsExactly("I1", "I3");
        assertThat(config.probe()).isFalse();
        assertThat(config.reverse()).isFalse();
        assertThat(config.ordered(java.util.List.of("a", "b", "c"))).containsExactly("a", "b", "c");
    }

    @Test
    void GIVEN_every_option_WHEN_parsed_THEN_each_is_read() {
        RunConfig config = RunConfig.parse(new String[] {"--duration=10", "--warmup=2", "--rate=100",
                "--aggregates=300", "--connections=8", "--out=/tmp/x", "--probe", "--reverse", "E1"}, KNOWN);

        assertThat(config.probe()).isTrue();
        assertThat(config.reverse()).isTrue();
        assertThat(config.ordered(java.util.List.of("a", "b", "c"))).containsExactly("c", "b", "a");

        assertThat(config.duration()).isEqualTo(10);
        assertThat(config.warmup()).isEqualTo(2);
        assertThat(config.rate()).isEqualTo(100);
        assertThat(config.aggregates()).isEqualTo(300);
        assertThat(config.connections()).isEqualTo(8);
        assertThat(config.out()).isEqualTo(Path.of("/tmp/x"));
        assertThat(config.ids()).containsExactly("E1");
        assertThat(config.drainRecords()).isEqualTo(10_000);
        assertThat(config.drainAggregates()).isEqualTo(300);
    }

    @Test
    void GIVEN_ids_in_another_order_WHEN_parsed_THEN_they_run_in_the_order_of_the_catalogue() {
        assertThat(RunConfig.parse(new String[] {"E1,I1"}, KNOWN).ids()).containsExactly("I1", "E1");
    }

    @Test
    void GIVEN_an_unknown_option_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--fast"}, KNOWN))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unknown option: --fast");
    }

    @Test
    void GIVEN_an_option_with_a_space_instead_of_an_equals_sign_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--duration", "10"}, KNOWN))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void GIVEN_a_malformed_or_out_of_range_value_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--duration=ten"}, KNOWN))
                .hasMessageContaining("not a number");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--rate=0"}, KNOWN))
                .hasMessageContaining("at least 1");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--connections=1"}, KNOWN))
                .hasMessageContaining("at least 2");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--out="}, KNOWN))
                .hasMessageContaining("needs a directory");
    }

    @Test
    void GIVEN_an_unknown_scenario_id_or_two_lists_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"I1,X9"}, KNOWN))
                .hasMessageContaining("unknown scenario id: X9");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"I1", "I3"}, KNOWN))
                .hasMessageContaining("only one list");
    }

    @Test
    void GIVEN_few_aggregates_than_records_WHEN_sized_THEN_the_drain_never_has_more_aggregates_than_records() {
        RunConfig config = RunConfig.parse(new String[] {"--smoke", "--aggregates=100000"}, KNOWN);

        assertThat(config.drainAggregates()).isEqualTo(3_000);
    }

    @Test
    void GIVEN_a_config_WHEN_described_THEN_the_first_line_holds_the_whole_configuration() {
        String line = RunConfig.parse(new String[] {"--smoke", "I1"}, KNOWN).describe();

        assertThat(line).contains("smoke=true", "duration=2s", "warmup=1s", "rate=200/s", "aggregates=500",
                "connections=16", "ids=I1");
    }

    @Test
    void GIVEN_mysql_WHEN_parsed_THEN_the_scenarios_that_need_the_outbox_are_left_out() {
        assertThat(RunConfig.parse(new String[0], KNOWN).database()).isEqualTo(Database.POSTGRES);

        RunConfig config = RunConfig.parse(new String[] {"--database=mysql"}, KNOWN);

        assertThat(config.database()).isEqualTo(Database.MYSQL);
        assertThat(config.ids()).containsExactly("I1", "I2", "I3");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--database=mysql", "E1"}, KNOWN))
                .hasMessageContaining("PostgreSQL only");
        assertThatThrownBy(() -> RunConfig.parse(new String[] {"--database=mariadb"}, KNOWN))
                .hasMessageContaining("unknown database");
    }
}
