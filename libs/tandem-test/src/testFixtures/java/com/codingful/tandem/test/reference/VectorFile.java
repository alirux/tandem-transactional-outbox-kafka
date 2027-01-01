package com.codingful.tandem.test.reference;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One file of the write-side test vectors, {@code schema/write-side/} (LLD-write-side-vectors §3, §5): the
 * cases a test computed, rendered as JSON with one case per line and compared with the committed file, or
 * written to it, through {@link ReferenceFile}. A test fixture of this repository, never published.
 *
 * <p>A value is a string, an integer, a long, a boolean, {@code null}, a list, or an object made with
 * {@link #object}.
 */
public final class VectorFile {

    private static final String DIRECTORY = "schema/write-side/";
    private static final String CASE_NAME = "[a-z0-9]+(-[a-z0-9]+)*";

    private final ReferenceFile file;
    private final Map<String, Object> shared = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> cases = new LinkedHashMap<>();

    private VectorFile(ReferenceFile file) {
        this.file = file;
    }

    /**
     * @param fileName      the file's name under {@code schema/write-side/}
     * @param renderingTest the test class that renders the file and owns it
     * @param testTask      the test task that runs {@code renderingTest}
     * @return the vector file, with no case yet
     */
    public static VectorFile of(String fileName, Class<?> renderingTest, String testTask) {
        return of(ReferenceFile.inRepository(DIRECTORY + fileName, renderingTest, testTask));
    }

    static VectorFile of(ReferenceFile file) {
        return new VectorFile(file);
    }

    /** A JSON object, its keys in the order given: {@code object("a", 1, "b", null)}. */
    public static Map<String, Object> object(Object... keysAndValues) {
        Map<String, Object> object = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            object.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return object;
    }

    /** Adds a top-level key, a value every case of the file shares. */
    public VectorFile shared(String key, Object value) {
        shared.put(key, value);
        return this;
    }

    /**
     * Adds a case.
     *
     * @param name   what an SDK's test reports a failure by: kebab-case, unique in the file, never changed
     * @param fields the case's other keys, in the order they are written
     * @throws IllegalArgumentException if the name is not kebab-case, or another case has it
     */
    public VectorFile add(String name, Map<String, Object> fields) {
        if (!name.matches(CASE_NAME)) {
            throw new IllegalArgumentException("A case's name is kebab-case name:" + name);
        }
        if (cases.putIfAbsent(name, fields) != null) {
            throw new IllegalArgumentException("Two cases of one file have the same name name:" + name);
        }
        return this;
    }

    /**
     * Compares the rendering with the committed file; in update mode, writes it when they differ.
     *
     * @throws AssertionError if they differ, or the file is missing, outside update mode
     */
    public void assertMatches() {
        file.assertMatchesText(render());
    }

    private String render() {
        StringBuilder json = new StringBuilder("{\"comment\": ");
        write(json, file.comment());
        shared.forEach((key, value) -> {
            json.append(",\n ");
            write(json, key);
            json.append(": ");
            write(json, value);
        });
        json.append(",\n \"cases\": [");
        List<String> lines = new ArrayList<>();
        cases.forEach((name, fields) -> {
            Map<String, Object> named = object("name", name);
            named.putAll(fields);
            StringBuilder line = new StringBuilder("\n  ");
            write(line, named);
            lines.add(line.toString());
        });
        return json.append(String.join(",", lines)).append("\n ]}\n").toString();
    }

    private static void write(StringBuilder json, Object value) {
        if (value == null || value instanceof Boolean || value instanceof Integer || value instanceof Long) {
            json.append(value);
        } else if (value instanceof String text) {
            writeString(json, text);
        } else if (value instanceof List<?> list) {
            json.append('[');
            String separator = "";
            for (Object element : list) {
                json.append(separator);
                write(json, element);
                separator = ", ";
            }
            json.append(']');
        } else if (value instanceof Map<?, ?> object) {
            json.append('{');
            String separator = "";
            for (Map.Entry<?, ?> entry : object.entrySet()) {
                json.append(separator);
                writeString(json, (String) entry.getKey());
                json.append(": ");
                write(json, entry.getValue());
                separator = ", ";
            }
            json.append('}');
        } else {
            throw new IllegalArgumentException("No JSON form for a value of type:" + value.getClass().getName());
        }
    }

    private static void writeString(StringBuilder json, String text) {
        json.append('"');
        text.codePoints().forEach(c -> {
            if (c == '"' || c == '\\') {
                json.append('\\').append((char) c);
            } else if (c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE) {
                throw new IllegalArgumentException("An unpaired surrogate has no UTF-8 form");
            } else if (c < 0x20 || hasNoVisibleForm(c)) {
                json.append(String.format("\\u%04x", c));
            } else {
                json.appendCodePoint(c);
            }
        });
        json.append('"');
    }

    /**
     * The whitespace beyond ASCII of both sets of HLD-write-side-sdks §4.1, the private use area, and what an
     * editor hides or merges with its neighbour: U+007F, the combining marks and the byte order mark.
     */
    private static boolean hasNoVisibleForm(int c) {
        return switch (c) {
            case 0x7F, 0x85, 0xA0, 0x1680, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF -> true;
            default -> (c >= 0x300 && c <= 0x36F) || (c >= 0x2000 && c <= 0x200A) || (c >= 0xE000 && c <= 0xF8FF);
        };
    }
}
