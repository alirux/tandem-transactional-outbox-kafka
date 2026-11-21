package com.codingful.tandem.inbox.benchmark;

import java.util.List;

/**
 * The outcome of one scenario. {@code passed} is correctness only (docs/LLD-benchmark.md §3): effects
 * applied exactly once, the expected counts of violations and duplicates. Throughput and latency are
 * reported, never judged.
 *
 * @param id      the scenario id
 * @param passed  whether every correctness check held
 * @param summary one line for the log
 * @param rows    the rows of {@code results.csv}
 */
public record ScenarioResult(String id, boolean passed, String summary, List<Row> rows) {

    /** Keeps the rows from being changed after the fact. */
    public ScenarioResult {
        rows = List.copyOf(rows);
    }
}
