package com.codingful.tandem.inbox.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The span name and the attribute keys of {@link InboxSpanAttributes} are a frozen contract
 * (docs/LLD-release.md §3): {@code src/test/resources/reference/spans.txt} holds the span name, then one
 * attribute key per line, and the test builds the same lines from the constants. A changed or removed line
 * is a break; an added one is a minor change.
 *
 * <p>To rewrite the file after a deliberate change, run
 * {@code ./gradlew :tandem-inbox-core:test -Ptandem.inbox.updateReference=true}, then review the diff.
 */
class SpanReferenceTest {

    private static final Path REFERENCE = Path.of("src/test/resources/reference/spans.txt");
    /** The string constants that are not attribute keys: the span name, an outcome value, a header name. */
    private static final Set<String> NOT_KEYS = Set.of("SPAN_NAME", "FAILED", "CORRELATION_ID_HEADER");
    private static final String HEADER = """
            # Span of the inbox (a frozen contract): the span name, then one attribute key per line.
            # Rewritten by -Ptandem.inbox.updateReference=true; a changed or removed line is a break.
            """;

    @Test
    void theSpanIsTheOneTheReferenceFileHolds() throws IOException {
        String actual = HEADER + InboxSpanAttributes.SPAN_NAME + "\n" + String.join("\n", attributeKeys()) + "\n";

        if (Boolean.getBoolean("tandem.inbox.updateReference")) {
            Files.writeString(REFERENCE, actual, StandardCharsets.UTF_8);
            return;
        }
        assertThat(Files.readString(REFERENCE, StandardCharsets.UTF_8))
                .as("spans.txt is out of date: rerun with -Ptandem.inbox.updateReference=true and review the diff")
                .isEqualTo(actual);
    }

    private static List<String> attributeKeys() {
        return Arrays.stream(InboxSpanAttributes.class.getDeclaredFields())
                .filter(field -> Modifier.isPublic(field.getModifiers()) && Modifier.isStatic(field.getModifiers())
                        && field.getType() == String.class && !NOT_KEYS.contains(field.getName()))
                .map(SpanReferenceTest::value)
                .sorted()
                .toList();
    }

    private static String value(Field field) {
        try {
            return (String) field.get(null);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }
}
