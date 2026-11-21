package com.codingful.tandem.inbox.benchmark;

import java.util.ArrayList;
import java.util.List;

/** Collects the rows and the failed checks of a scenario, and turns them into its result. */
public final class Report {

    private final String id;
    private final List<Row> rows = new ArrayList<>();
    private final List<String> failures = new ArrayList<>();
    private final List<String> notes = new ArrayList<>();

    /** @param id the scenario id */
    public Report(String id) {
        this.id = id;
    }

    /** @param row a row of the results */
    public void row(Row row) {
        rows.add(row);
    }

    /** @param more rows of the results */
    public void rows(List<Row> more) {
        rows.addAll(more);
    }

    /**
     * A correctness check.
     *
     * @param ok      whether it held
     * @param failure what went wrong when it did not
     */
    public void check(boolean ok, String failure) {
        if (!ok) {
            failures.add(failure);
        }
    }

    /** @param note a figure for the summary line */
    public void note(String note) {
        notes.add(note);
    }

    /** @return whether every check held so far */
    public boolean passed() {
        return failures.isEmpty();
    }

    /** @return the result: the notes when it passed, the failed checks when it did not */
    public ScenarioResult finish() {
        boolean passed = failures.isEmpty();
        String summary = passed ? String.join("; ", notes) : String.join("; ", failures);
        return new ScenarioResult(id, passed, summary, rows);
    }
}
