package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * {@code guide/configuration.md} holds the table of every {@code tandem.inbox.*} property, rendered from
 * the {@code META-INF/spring-configuration-metadata.json} the build generates, so the page cannot drift
 * from the code. The table sits between the {@code generated:start} and {@code generated:end} markers.
 *
 * <p>To rewrite the page after a change of a property, run
 * {@code ./gradlew :tandem-inbox-spring:test -Ptandem.inbox.updateReference=true} (the Gradle property
 * becomes the system property {@code tandem.inbox.updateReference}), then review and commit the result.
 */
class ConfigurationReferenceTest {

    private static final Path GUIDE = Path.of("../../guide/configuration.md");
    private static final String START = "<!-- generated:start -->";
    private static final String END = "<!-- generated:end -->";

    @Test
    void theGuideHoldsTheTableOfTheGeneratedMetadata() throws IOException {
        String page = Files.readString(GUIDE, StandardCharsets.UTF_8);
        int start = page.indexOf(START);
        int end = page.indexOf(END);
        assertThat(start).as("the start marker").isGreaterThanOrEqualTo(0);
        assertThat(end).as("the end marker").isGreaterThan(start);
        String expected = page.substring(0, start + START.length()) + "\n\n" + table() + "\n" + page.substring(end);

        if (Boolean.getBoolean("tandem.inbox.updateReference")) {
            Files.writeString(GUIDE, expected, StandardCharsets.UTF_8);
            return;
        }
        assertThat(page).as("guide/configuration.md is out of date: rerun with -Ptandem.inbox.updateReference=true")
                .isEqualTo(expected);
    }

    @Test
    void everyPropertyHasADescriptionAndADefaultOrIsUnsetByDesign() throws IOException {
        for (Map<String, Object> property : properties()) {
            assertThat((String) property.get("description")).as(property.get("name") + " description").isNotBlank();
            if (!java.util.Set.of("tandem.inbox.consumer", "tandem.inbox.retry.skip-after-attempts")
                    .contains(property.get("name"))) {
                assertThat(property).as(property.get("name") + " default").containsKey("defaultValue");
            }
        }
    }

    private static String table() throws IOException {
        StringBuilder table = new StringBuilder("| Property | Type | Default | Meaning |\n|---|---|---|---|\n");
        for (Map<String, Object> property : properties()) {
            table.append("| `").append(property.get("name")).append("` | ").append(type((String) property.get("type")))
                    .append(" | ").append(property.containsKey("defaultValue")
                            ? "`" + property.get("defaultValue") + "`" : "none")
                    .append(" | ").append(property.get("description")).append(" |\n");
        }
        return table.toString();
    }

    private static String type(String type) {
        return switch (type) {
            case "java.lang.Integer" -> "int";
            case "java.lang.Double" -> "double";
            default -> type.substring(type.lastIndexOf('.') + 1);
        };
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> properties() throws IOException {
        try (InputStream in = ConfigurationReferenceTest.class.getClassLoader()
                .getResourceAsStream("META-INF/spring-configuration-metadata.json")) {
            assertThat(in).as("the generated configuration metadata").isNotNull();
            Map<String, Object> root = (Map<String, Object>) new Json(new String(in.readAllBytes(),
                    StandardCharsets.UTF_8)).value();
            List<Map<String, Object>> properties = new ArrayList<>((List<Map<String, Object>>) root.get("properties"));
            properties.sort(Comparator.comparing(property -> (String) property.get("name")));
            return properties;
        }
    }

    /** A JSON reader for the metadata: objects, arrays, strings, numbers, booleans and null. */
    private static final class Json {
        private final String text;
        private int at;

        Json(String text) {
            this.text = text;
        }

        Object value() {
            skip();
            char c = text.charAt(at);
            if (c == '{') {
                at++;
                Map<String, Object> object = new java.util.LinkedHashMap<>();
                for (skip(); text.charAt(at) != '}'; skip()) {
                    String key = string();
                    skip();
                    at++;   // the colon
                    object.put(key, value());
                    skip();
                    if (text.charAt(at) == ',') {
                        at++;
                    }
                }
                at++;
                return object;
            }
            if (c == '[') {
                at++;
                List<Object> array = new ArrayList<>();
                for (skip(); text.charAt(at) != ']'; skip()) {
                    array.add(value());
                    skip();
                    if (text.charAt(at) == ',') {
                        at++;
                    }
                }
                at++;
                return array;
            }
            if (c == '"') {
                return string();
            }
            int from = at;
            while (",}] \n\r\t".indexOf(text.charAt(at)) < 0) {
                at++;
            }
            String literal = text.substring(from, at);
            return switch (literal) {
                case "true" -> Boolean.TRUE;
                case "false" -> Boolean.FALSE;
                case "null" -> null;
                default -> literal;   // a number, kept as written
            };
        }

        private String string() {
            StringBuilder out = new StringBuilder();
            for (at++; text.charAt(at) != '"'; at++) {
                char c = text.charAt(at);
                if (c == '\\') {
                    char escaped = text.charAt(++at);
                    switch (escaped) {
                        case 'n' -> out.append('\n');
                        case 't' -> out.append('\t');
                        case 'u' -> {
                            out.append((char) Integer.parseInt(text.substring(at + 1, at + 5), 16));
                            at += 4;
                        }
                        default -> out.append(escaped);
                    }
                } else {
                    out.append(c);
                }
            }
            at++;
            return out.toString();
        }

        private void skip() {
            while (at < text.length() && Character.isWhitespace(text.charAt(at))) {
                at++;
            }
        }
    }
}
