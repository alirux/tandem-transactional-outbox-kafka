package com.codingful.tandem.inbox.benchmark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * Writes {@code results.csv}: {@code scenario,variant,metric,value,unit}, one row per measurement
 * (docs/LLD-benchmark.md §3).
 */
public final class ResultsWriter {

    /** The header line. */
    public static final String HEADER = "scenario,variant,metric,value,unit";

    private final Path file;

    /** @param directory the output directory, created when missing */
    public ResultsWriter(Path directory) {
        try {
            Files.createDirectories(directory);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        this.file = directory.resolve("results.csv");
    }

    /** @return the file written */
    public Path file() {
        return file;
    }

    /**
     * Appends the rows of one scenario, writing the header first when the file is new.
     *
     * @param scenario the scenario id
     * @param rows     its rows
     */
    public synchronized void append(String scenario, List<Row> rows) {
        StringBuilder text = new StringBuilder();
        if (!Files.exists(file)) {
            text.append(HEADER).append('\n');
        }
        for (Row row : rows) {
            text.append(line(scenario, row)).append('\n');
        }
        try {
            Files.writeString(file, text, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @param scenario the scenario id
     * @param row      a row
     * @return the line of the row, with the fields quoted when they need it
     */
    public static String line(String scenario, Row row) {
        return String.join(",", field(scenario), field(row.variant()), field(row.metric()), field(row.value()),
                field(row.unit()));
    }

    static String field(String value) {
        if (value.indexOf(',') < 0 && value.indexOf('"') < 0 && value.indexOf('\n') < 0 && value.indexOf('\r') < 0) {
            return value;
        }
        return '"' + value.replace("\"", "\"\"") + '"';
    }
}
