package com.codingful.tandem.test.reference;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VectorFileTest {

    private static final String PATH = "schema/write-side/sample.json";

    @TempDir
    Path repository;

    private Path module;

    @BeforeEach
    void aRepositoryWithAModule() throws IOException {
        Files.createFile(repository.resolve("settings.gradle.kts"));
        module = Files.createDirectories(repository.resolve("libs/sample-module"));
    }

    @Test
    void GIVEN_cases_of_every_kind_of_value_WHEN_regenerated_THEN_the_file_holds_one_case_per_line_with_its_keys_in_order()
            throws IOException {
        vectors(true)
                .shared("largest", 32767)
                .add("first", object("text", "a", "number", 3L, "flag", true, "missing", null))
                .add("second", object("list", List.of("b", "a"), "nested", object("z", "1", "a", "2"), "none", List.of()))
                .assertMatches();

        assertThat(committed()).isEqualTo("""
                {"comment": "Rendered by VectorFileTest; regenerate with ./gradlew :sample-module:test -PupdateReferenceFiles",
                 "largest": 32767,
                 "cases": [
                  {"name": "first", "text": "a", "number": 3, "flag": true, "missing": null},
                  {"name": "second", "list": ["b", "a"], "nested": {"z": "1", "a": "2"}, "none": []}
                 ]}
                """);
    }

    @Test
    void GIVEN_characters_with_no_visible_form_WHEN_regenerated_THEN_they_are_escaped_and_every_other_character_is_written_as_it_is()
            throws IOException {
        vectors(true).add("escaped", object("text", "\"\\\0\n\u001F\u0085\u00A0\u1680\u2007\u2028\u202F\u3000\uE000\uF8FF"))
                .add("visible", object("text", "é注Ａ😀"))
                .assertMatches();

        assertThat(committed())
                .contains("\"\\\"\\\\\\u0000\\u000a\\u001f\\u0085\\u00a0\\u1680\\u2007\\u2028\\u202f\\u3000\\ue000\\uf8ff\"")
                .contains("\"é注Ａ😀\"");
    }

    @Test
    void GIVEN_a_committed_file_with_another_result_WHEN_compared_THEN_it_fails_naming_the_file() throws IOException {
        vectors(true).add("only", object("bucket", 43)).assertMatches();

        vectors(false).add("only", object("bucket", 43)).assertMatches();
        assertThatThrownBy(() -> vectors(false).add("only", object("bucket", 59)).assertMatches())
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining(PATH);
    }

    @Test
    void GIVEN_a_name_already_taken_or_not_kebab_case_WHEN_a_case_is_added_THEN_it_is_refused() {
        VectorFile vectors = vectors(false).add("taken", object("bucket", 1));

        assertThatThrownBy(() -> vectors.add("taken", object("bucket", 2)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> vectors.add("Not_Kebab", object("bucket", 2)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private VectorFile vectors(boolean update) {
        return VectorFile.of(ReferenceFile.inRepository(module, PATH, VectorFileTest.class, "test", update));
    }

    private String committed() throws IOException {
        return Files.readString(repository.resolve(PATH), StandardCharsets.UTF_8);
    }
}
