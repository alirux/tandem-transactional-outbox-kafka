package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResultsWriterTest {

    @TempDir
    Path directory;

    @Test
    void GIVEN_rows_of_two_scenarios_WHEN_appended_THEN_the_file_has_one_header_and_a_line_per_row() throws IOException {
        ResultsWriter writer = new ResultsWriter(directory.resolve("run"));

        writer.append("I1", List.of(Row.of("baseline", "throughput", 1234.5678, "records/s"),
                Row.of("baseline", "records.measured", 3000L, "records")));
        writer.append("E3", List.of(Row.of("-", "order_violations", 20L, "events")));

        assertThat(Files.readAllLines(writer.file())).containsExactly(
                "scenario,variant,metric,value,unit",
                "I1,baseline,throughput,1234.568,records/s",
                "I1,baseline,records.measured,3000,records",
                "E3,-,order_violations,20,events");
    }

    @Test
    void GIVEN_a_field_with_a_comma_or_a_quote_WHEN_written_THEN_it_is_quoted_as_CSV() {
        assertThat(ResultsWriter.line("I4", Row.of("a,b", "say \"hi\"", "1", "-")))
                .isEqualTo("I4,\"a,b\",\"say \"\"hi\"\"\",1,-");
    }

    @Test
    void GIVEN_decimals_WHEN_a_row_is_made_THEN_the_separator_is_a_dot_whatever_the_locale() {
        java.util.Locale previous = java.util.Locale.getDefault();
        java.util.Locale.setDefault(java.util.Locale.GERMANY);
        try {
            assertThat(Row.of("v", "m", 1.5, "ms").value()).isEqualTo("1.500");
        } finally {
            java.util.Locale.setDefault(previous);
        }
    }

    @Test
    void GIVEN_a_run_that_appends_twice_WHEN_the_file_exists_THEN_the_header_is_written_once() throws IOException {
        ResultsWriter writer = new ResultsWriter(directory);
        writer.append("I1", List.of(Row.of("v", "m", 1L, "u")));
        writer.append("I2", List.of(Row.of("v", "m", 2L, "u")));

        assertThat(Files.readAllLines(writer.file())).filteredOn(line -> line.startsWith("scenario,")).hasSize(1);
    }
}
