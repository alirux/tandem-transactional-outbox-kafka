package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * The consumer side of the benchmark stands for a consumer in another codebase: it knows Tandem Inbox, never
 * Tandem. Only the package {@code producer} (Tandem's outbox and relay) may name a class of Tandem.
 */
class BenchmarkImportsTest {

    private static final Path MAIN = Path.of("src/main/java/com/codingful/tandem/inbox");
    private static final Path PRODUCER = MAIN.resolve("benchmark/producer");
    // Any mention of com.codingful.tandem. that is not com.codingful.tandem.inbox.
    private static final Pattern TANDEM = Pattern.compile("com\\.codingful\\.tandem\\.(?!inbox\\.)");

    @Test
    void GIVEN_the_sources_outside_the_producer_package_WHEN_scanned_THEN_no_class_of_Tandem_is_named() throws IOException {
        List<Path> sources;
        try (Stream<Path> files = Files.walk(MAIN)) {
            sources = files.filter(path -> path.toString().endsWith(".java"))
                    .filter(path -> !path.startsWith(PRODUCER)).toList();
        }
        assertThat(sources).as("the consumer side sources").isNotEmpty();
        for (Path source : sources) {
            assertThat(TANDEM.matcher(Files.readString(source)).find())
                    .as("%s names a class of Tandem", source)
                    .isFalse();
        }
    }

    @Test
    void GIVEN_the_producer_package_WHEN_scanned_THEN_it_is_where_Tandem_is_used() throws IOException {
        try (Stream<Path> files = Files.walk(PRODUCER)) {
            assertThat(files.filter(path -> path.toString().endsWith(".java"))
                    .anyMatch(path -> {
                        try {
                            return TANDEM.matcher(Files.readString(path)).find();
                        } catch (IOException e) {
                            throw new IllegalStateException(e);
                        }
                    })).isTrue();
        }
    }
}
