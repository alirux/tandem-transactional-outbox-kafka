package com.codingful.tandem.inbox.compatibility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import org.gradle.api.GradleException;
import org.junit.jupiter.api.Test;

class DeclaredBreaksTest {

    private static final String BASELINE = "1.0.0-rc.1";
    private static final String CORE = "tandem-core";
    private static final String PORT = "com.acme.Port";
    private static final String HEADER = "# Breaks accepted against the baseline below.\n";

    private static String file(String baselineLine, String... entries) {
        return HEADER + baselineLine + "\n" + String.join("\n", entries) + "\n";
    }

    @Test
    void GIVEN_a_file_without_entries_WHEN_bound_to_any_baseline_THEN_it_is_valid() {
        for (String text : List.of(HEADER, file("baseline"), file("baseline 0.9.0"))) {
            for (String baseline : List.of("", BASELINE)) {
                assertThat(DeclaredBreaks.parse(text).boundTo(baseline).entries("japicmp", CORE)).isEmpty();
            }
        }
    }

    @Test
    void GIVEN_entries_written_against_the_baseline_WHEN_a_gate_reads_them_THEN_it_gets_its_own_kind_for_its_own_module() {
        DeclaredBreaks breaks = DeclaredBreaks.parse(file("baseline " + BASELINE,
                "japicmp | " + CORE + " | " + PORT + " | Port is provided.",
                "japicmp | tandem-jdbc | com.acme.Other | Other is provided.",
                "bom | tandem-bom | tandem-old | tandem-old is no longer managed.")).boundTo(BASELINE);

        assertThat(breaks.entries("japicmp", CORE)).singleElement().satisfies(entry -> {
            assertThat(entry.item()).isEqualTo(PORT);
            assertThat(entry.releaseNote()).isEqualTo("Port is provided.");
            assertThat(entry.line()).isEqualTo(3);
        });
        assertThat(breaks.entries("bom", "tandem-bom")).extracting(DeclaredBreaks.Entry::item).containsExactly("tandem-old");
    }

    @Test
    void GIVEN_a_release_notes_line_holding_a_bar_WHEN_parsed_THEN_the_line_is_kept_whole() {
        DeclaredBreaks breaks = DeclaredBreaks.parse(file("baseline " + BASELINE,
                "japicmp | " + CORE + " | " + PORT + " | Port: read | write split.")).boundTo(BASELINE);

        assertThat(breaks.entries("japicmp", CORE)).singleElement()
                .extracting(DeclaredBreaks.Entry::releaseNote).isEqualTo("Port: read | write split.");
    }

    @Test
    void GIVEN_a_file_written_with_CRLF_WHEN_parsed_THEN_its_entries_read_as_with_LF() {
        String text = file("baseline " + BASELINE, "japicmp | " + CORE + " | " + PORT + " | Note.")
                .replace("\n", "\r\n");

        assertThat(DeclaredBreaks.parse(text).boundTo(BASELINE).entries("japicmp", CORE))
                .extracting(DeclaredBreaks.Entry::item).containsExactly(PORT);
    }

    @Test
    void GIVEN_entries_bound_to_another_baseline_WHEN_the_baseline_has_moved_THEN_every_gate_fails() {
        DeclaredBreaks other = DeclaredBreaks.parse(file("baseline 0.11.1", "bom | tandem-bom | tandem-old | Note."));
        DeclaredBreaks none = DeclaredBreaks.parse(HEADER + "bom | tandem-bom | tandem-old | Note.\n");

        assertThatThrownBy(() -> other.boundTo(BASELINE)).isInstanceOf(GradleException.class)
                .hasMessageContaining("0.11.1").hasMessageContaining(BASELINE);
        assertThatThrownBy(() -> none.boundTo(BASELINE)).isInstanceOf(GradleException.class);
    }

    @Test
    void GIVEN_entries_WHEN_no_baseline_is_set_THEN_every_gate_fails() {
        DeclaredBreaks breaks = DeclaredBreaks.parse(file("baseline", "bom | tandem-bom | tandem-old | Note."));

        assertThatThrownBy(() -> breaks.boundTo("")).isInstanceOf(GradleException.class)
                .hasMessageContaining("no compatibility baseline");
    }

    @Test
    void GIVEN_lines_that_break_the_format_WHEN_parsed_THEN_the_file_is_rejected_naming_the_line() {
        List<String> invalid = List.of(
                file("baseline " + BASELINE, "japicmp | " + CORE + " | " + PORT),
                file("baseline " + BASELINE, "japicmp | " + CORE + " |  | Note."),
                file("baseline " + BASELINE, "japi | " + CORE + " | " + PORT + " | Note."),
                file("baseline " + BASELINE, "baseline 0.11.1"),
                file("baseline " + BASELINE, "bom | tandem-bom | tandem-old | Note.", "bom | tandem-bom | tandem-old | Again."));

        for (String text : invalid) {
            assertThatThrownBy(() -> DeclaredBreaks.parse(text)).as(text).isInstanceOf(GradleException.class)
                    .hasMessageContaining("line ");
        }
    }

    @Test
    void GIVEN_an_entry_of_a_gate_this_build_does_not_have_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> DeclaredBreaks.parse(file("baseline " + BASELINE,
                "changesets | tandem-inbox-jdbc | * | Note.")))
                .isInstanceOf(GradleException.class).hasMessageContaining("unknown gate");
    }

    @Test
    void GIVEN_an_openapi_entry_whose_item_is_not_a_finding_a_problem_type_or_a_server_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> DeclaredBreaks.parse(file("baseline " + BASELINE,
                "openapi | tandem-inbox-admin | getMark | Note.")))
                .isInstanceOf(GradleException.class).hasMessageContaining("openapi entry");
    }

    @Test
    void GIVEN_a_schema_entry_whose_item_is_not_a_database_with_a_scenario_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> DeclaredBreaks.parse(file("baseline " + BASELINE,
                "schema-compatibility | tandem-inbox-jdbc | * | Note.")))
                .isInstanceOf(GradleException.class).hasMessageContaining("schema-compatibility entry");
    }

    @Test
    void GIVEN_a_file_with_only_comments_and_no_baseline_line_WHEN_parsed_THEN_it_is_valid_for_an_empty_baseline() {
        DeclaredBreaks breaks = DeclaredBreaks.parse("# Format: gate | module | item | release-notes line\n");

        assertThat(breaks.boundTo("")).isSameAs(breaks);
    }

    @Test
    void GIVEN_an_entry_naming_a_module_without_its_gate_WHEN_a_gate_reads_the_file_THEN_it_fails() {
        DeclaredBreaks breaks = DeclaredBreaks.parse(file("baseline " + BASELINE,
                "japicmp | tandem-cor | " + PORT + " | Note."));

        assertThatThrownBy(() -> breaks.requireGateModules("japicmp", Set.of(CORE, "tandem-jdbc")))
                .isInstanceOf(GradleException.class).hasMessageContaining("tandem-cor |");
        assertThat(breaks.requireGateModules("bom", Set.of("tandem-bom"))).isSameAs(breaks);
    }

    @Test
    void GIVEN_entries_naming_modules_that_run_their_gate_WHEN_a_gate_reads_the_file_THEN_they_are_accepted() {
        DeclaredBreaks breaks = DeclaredBreaks.parse(file("baseline " + BASELINE,
                "japicmp | " + CORE + " | " + PORT + " | Note.",
                "japicmp | tandem-jdbc | com.acme.Other | Note."));

        assertThat(breaks.requireGateModules("japicmp", Set.of(CORE, "tandem-jdbc"))).isSameAs(breaks);
    }

    @Test
    void GIVEN_reported_breaks_and_declarations_WHEN_matched_THEN_each_is_accepted_undeclared_or_stale() {
        DeclaredBreaks.Entry declaredAndReported = new DeclaredBreaks.Entry("bom", "tandem-bom", "tandem-a", "A.", 2);
        DeclaredBreaks.Entry declaredOnly = new DeclaredBreaks.Entry("bom", "tandem-bom", "tandem-b", "B.", 3);

        DeclaredBreaks.Matching matching = DeclaredBreaks.match(List.of("tandem-a", "tandem-c"),
                List.of(declaredAndReported, declaredOnly));

        assertThat(matching.accepted()).containsOnlyKeys("tandem-a").containsValue(declaredAndReported);
        assertThat(matching.undeclared()).containsExactly("tandem-c");
        assertThat(matching.stale()).containsExactly(declaredOnly);
    }
}
