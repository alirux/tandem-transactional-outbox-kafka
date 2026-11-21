package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ReportTest {

    @Test
    void GIVEN_checks_that_hold_WHEN_finished_THEN_the_scenario_passed_with_its_notes() {
        Report report = new Report("I1");
        report.check(true, "never shown");
        report.note("a");
        report.note("b");
        report.row(Row.of("v", "m", 1L, "u"));

        ScenarioResult result = report.finish();

        assertThat(result.passed()).isTrue();
        assertThat(result.summary()).isEqualTo("a; b");
        assertThat(result.rows()).hasSize(1);
    }

    @Test
    void GIVEN_a_failed_check_WHEN_finished_THEN_the_scenario_failed_and_says_why() {
        Report report = new Report("I3");
        report.note("fast");
        report.check(false, "3 effects, 4 expected");
        report.check(true, "fine");
        report.check(false, "balance wrong");

        ScenarioResult result = report.finish();

        assertThat(result.passed()).isFalse();
        assertThat(result.summary()).isEqualTo("3 effects, 4 expected; balance wrong");
    }
}
