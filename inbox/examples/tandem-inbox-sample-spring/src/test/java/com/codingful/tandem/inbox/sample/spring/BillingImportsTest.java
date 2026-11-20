package com.codingful.tandem.inbox.sample.spring;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * The billing service stands for a consumer in another codebase: it knows Tandem Inbox, never Tandem.
 * Tandem Inbox reads Tandem's message format, not its classes, and an example that reached for one would
 * teach the opposite.
 */
class BillingImportsTest {

    private static final Path BILLING = Path.of("src/main/java/com/codingful/tandem/inbox/sample/spring/billing");
    // Any mention of com.codingful.tandem. that is not com.codingful.tandem.inbox.
    private static final Pattern TANDEM = Pattern.compile("com\\.codingful\\.tandem\\.(?!inbox\\.)");

    @Test
    void GIVEN_the_billing_package_WHEN_its_sources_are_scanned_THEN_no_class_of_Tandem_is_named() throws IOException {
        List<Path> sources;
        try (Stream<Path> files = Files.walk(BILLING)) {
            sources = files.filter(path -> path.toString().endsWith(".java")).toList();
        }
        assertThat(sources).as("the sources of the billing package").isNotEmpty();
        for (Path source : sources) {
            assertThat(TANDEM.matcher(Files.readString(source)).find())
                    .as("%s names a class of Tandem", source)
                    .isFalse();
        }
    }
}
