package com.codingful.tandem.inbox.benchmark;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;

/**
 * The correctness ledger (docs/LLD-benchmark.md §5): the rows of {@code bench_effect}, the sum of
 * {@code bench_balance}, and the wait for the consumer to catch up, bounded.
 */
public final class Ledger {

    /** The bound of a catch up, independent of {@code --duration} (docs/LLD-benchmark.md §7). */
    public static final Duration CATCH_UP = Duration.ofSeconds(60);

    private final DataSource billing;

    /** @param billing the consumer's database */
    public Ledger(DataSource billing) {
        this.billing = billing;
    }

    /** @return the rows of the ledger: the effects applied */
    public long effects() {
        return scalar("SELECT count(*) FROM bench_effect");
    }

    /**
     * @param subject the aggregate
     * @param id      the event id
     * @return whether the effect of the event is in the ledger
     */
    public boolean has(String subject, long id) {
        return scalar("SELECT count(*) FROM bench_effect WHERE subject = '" + subject.replace("'", "''")
                + "' AND event_id = " + id) > 0;
    }

    /** @return the sum of every balance */
    public long balance() {
        return scalar("SELECT coalesce(sum(amount), 0) FROM bench_balance");
    }

    /**
     * Waits until the ledger holds the expected rows, then a moment longer, so that a surplus shows.
     *
     * @param expected the effects expected
     * @param timeout  the bound
     * @return the rows found at the end
     * @throws InterruptedException when interrupted
     */
    public long awaitEffects(long expected, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        long found = effects();
        while (found < expected && System.nanoTime() < deadline) {
            Thread.sleep(100);
            found = effects();
        }
        if (found >= expected) {
            Thread.sleep(300);
            found = effects();
        }
        return found;
    }

    /**
     * Checks the ledger against what the driver sent.
     *
     * @param report      the report of the scenario
     * @param label       names the variant in a failure message
     * @param expected    the distinct events that must have been applied
     * @param expectedSum the sum of their amounts
     * @param failures    the effects that failed in their transaction (a duplicate key on the ledger)
     */
    public void verify(Report report, String label, long expected, long expectedSum, long failures) {
        long effects = effects();
        long balance = balance();
        report.check(effects == expected, label + ": " + effects + " effects in the ledger, " + expected + " expected");
        report.check(balance == expectedSum, label + ": balance " + balance + ", " + expectedSum + " expected");
        report.check(failures == 0, label + ": " + failures + " effects failed (applied twice or not at all)");
    }

    /**
     * Runs one statement that returns a number.
     *
     * @param sql the statement
     * @return the first column of the first row
     */
    public long scalar(String sql) {
        try (Connection connection = billing.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            rows.next();
            return rows.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException("ledger query failed: " + sql, e);
        }
    }
}
