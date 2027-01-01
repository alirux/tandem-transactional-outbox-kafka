package com.codingful.tandem.inbox.compatibility;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class SchemaCompatOutcomeTest {

    private static final String JDBC = "tandem-inbox-jdbc";
    private static final String DATABASE = "postgres";
    private static final String SCENARIO = "com.codingful.tandem.inbox.jdbc.schemacompat.BaselineOnUpgradedSchemaTest";
    private static final String RELEASE_NOTE = "Apply the v6 migration with every consumer stopped.";

    private static final SchemaCompatOutcome.FailedTest UPGRADE = failed("GIVEN_a_populated_database_WHEN_upgraded_THEN_it_applies()");
    private static final SchemaCompatOutcome.FailedTest WRITE = failed("GIVEN_the_upgraded_schema_WHEN_an_event_is_applied_THEN_the_mark_advances()");
    /** How Gradle reports a failure of the scenario's setup, run before its first test method. */
    private static final SchemaCompatOutcome.FailedTest SETUP = failed("initializationError");
    /** How Gradle reports a failure of the scenario's teardown, run after its last test method. */
    private static final SchemaCompatOutcome.FailedTest TEARDOWN = failed("executionError");

    private static SchemaCompatOutcome.FailedTest failed(String name) {
        return new SchemaCompatOutcome.FailedTest(SCENARIO, name);
    }

    private static final DeclaredBreaks.Entry DECLARED =
            new DeclaredBreaks.Entry(SchemaCompatOutcome.GATE, JDBC, DATABASE, RELEASE_NOTE, 3);

    /** A run in which {@code failures} failed and another step passed. */
    private static SchemaCompatOutcome.Run ran(SchemaCompatOutcome.FailedTest... failures) {
        return new SchemaCompatOutcome.Run(1, 0, List.of(failures));
    }

    @Test
    void GIVEN_steps_that_did_not_run_and_none_that_failed_WHEN_judged_THEN_the_gate_fails_whatever_is_declared() {
        for (SchemaCompatOutcome.Run run : List.of(new SchemaCompatOutcome.Run(0, 0, List.of()),
                new SchemaCompatOutcome.Run(3, 1, List.of()))) {
            for (List<DeclaredBreaks.Entry> declarations : List.of(List.<DeclaredBreaks.Entry>of(), List.of(DECLARED))) {
                assertThat(SchemaCompatOutcome.judge(JDBC, DATABASE, run, declarations).problems())
                        .singleElement().asString().contains("did not run every step");
            }
        }
    }

    @Test
    void GIVEN_a_failed_upgrade_that_skipped_the_other_steps_and_a_declaration_WHEN_judged_THEN_the_gate_passes() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE,
                new SchemaCompatOutcome.Run(0, 9, List.of(UPGRADE)), List.of(DECLARED));

        assertThat(verdict.problems()).isEmpty();
    }

    @Test
    void GIVEN_every_step_passed_and_nothing_declared_WHEN_judged_THEN_the_gate_passes() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(), List.of());

        assertThat(verdict.problems()).isEmpty();
        assertThat(verdict.accepted()).isEmpty();
    }

    @Test
    void GIVEN_failed_steps_and_nothing_declared_WHEN_judged_THEN_each_step_fails_the_gate_with_the_declaration_to_write() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(UPGRADE, WRITE), List.of());

        assertThat(verdict.accepted()).isEmpty();
        assertThat(verdict.problems()).hasSize(3);
        assertThat(verdict.problems().get(0)).startsWith(UPGRADE.toString()).contains("failed");
        assertThat(verdict.problems().get(1)).startsWith(WRITE.toString()).contains("failed");
        assertThat(verdict.problems().get(2))
                .contains(SchemaCompatOutcome.GATE + " | " + JDBC + " | " + DATABASE + " | ");
    }

    @Test
    void GIVEN_failed_steps_and_a_declaration_WHEN_judged_THEN_the_gate_passes_reporting_the_steps_it_accepted() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(UPGRADE, WRITE),
                List.of(DECLARED));

        assertThat(verdict.problems()).isEmpty();
        assertThat(verdict.accepted()).singleElement().asString()
                .contains(DECLARED.toString())
                .contains(RELEASE_NOTE)
                .contains(UPGRADE.name())
                .contains(WRITE.name());
    }

    @Test
    void GIVEN_a_declaration_and_every_step_passed_WHEN_judged_THEN_the_declaration_fails_the_gate_as_stale() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(), List.of(DECLARED));

        assertThat(verdict.accepted()).isEmpty();
        assertThat(verdict.problems()).singleElement().asString()
                .contains("matches no failed step")
                .contains(DECLARED.toString());
    }

    @Test
    void GIVEN_the_setup_failed_WHEN_judged_THEN_the_gate_fails_whatever_is_declared() {
        for (List<DeclaredBreaks.Entry> declarations : List.of(List.<DeclaredBreaks.Entry>of(), List.of(DECLARED))) {
            SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(SETUP), declarations);

            assertThat(verdict.accepted()).isEmpty();
            assertThat(verdict.problems()).singleElement().asString()
                    .startsWith(SETUP.toString())
                    .contains("no declaration accepts it");
        }
    }

    @Test
    void GIVEN_declared_steps_failed_and_the_teardown_failed_too_WHEN_judged_THEN_the_teardown_still_fails_the_gate() {
        SchemaCompatOutcome.Verdict verdict = SchemaCompatOutcome.judge(JDBC, DATABASE, ran(WRITE, TEARDOWN),
                List.of(DECLARED));

        assertThat(verdict.problems()).singleElement().asString().startsWith(TEARDOWN.toString());
        assertThat(verdict.accepted()).singleElement().asString().contains(WRITE.name());
    }
}
