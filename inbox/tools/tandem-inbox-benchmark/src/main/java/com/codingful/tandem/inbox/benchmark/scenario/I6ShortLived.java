package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.Database;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Locale;

/**
 * {@code I6}: short lived aggregates. Orders of 4 events, a simulated day of traffic repeated for weeks:
 * the mark table keeps one row per order ever seen, a processed messages table with a 7 day retention keeps
 * the events of the last 7 days. Time is simulated (docs/LLD-benchmark.md §4.2): the clock of
 * {@code processed} is a column the driver sets, so weeks of traffic are written in minutes and the sizes,
 * which grow by rule, are measured after a {@code VACUUM (ANALYZE)}. The counts must match the arithmetic of
 * {@link I6Arithmetic}.
 */
public final class I6ShortLived implements Scenario {

    static final int EVENTS_PER_ORDER = 4;
    static final int RETENTION_DAYS = 7;
    private static final String CONSUMER = "bench-i6";
    private static final String BASE = "TIMESTAMPTZ '2026-01-05 00:00:00+00'";
    private static final int BATCH = 10_000;

    private static final String MYSQL_BASE = "TIMESTAMP '2026-01-05 00:00:00'";
    private static final String MYSQL_MARKS = "INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, "
            + "mark, recent_ids, last_partition, last_offset, updated_at, write_token) SELECT ?, ?, 'orders', "
            + "CONCAT('o-', ?, '-', n + 1), " + EVENTS_PER_ORDER + ", '[4, 3, 2, 1]', n % 16, n, " + MYSQL_BASE
            + " + INTERVAL ? DAY, RANDOM_BYTES(16) FROM bench_number WHERE n < ?";
    private static final String MYSQL_EVENTS = "INSERT INTO bench_processed (source, stream, subject, event_id, "
            + "received_at) SELECT ?, 'orders', CONCAT('o-', ?, '-', g.n + 1), e.n + 1, " + MYSQL_BASE
            + " + INTERVAL ? DAY FROM bench_number g JOIN bench_number e ON e.n < " + EVENTS_PER_ORDER
            + " WHERE g.n < ?";
    private static final String MYSQL_CLEANUP = "DELETE FROM bench_processed WHERE received_at <= " + MYSQL_BASE
            + " + INTERVAL ? DAY LIMIT " + BATCH;

    @Override
    public String id() {
        return "I6";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        long orders = config.aggregates();
        int days = config.weeks() * 7;
        Integer overtakeWeek = null;
        for (int day = 1; day <= days; day++) {
            simulateDay(environment, day, orders);
            if (day % 7 != 0) {
                continue;
            }
            int week = I6Arithmetic.weekOf(day);
            Sizes.vacuum(environment, "tandem_inbox_mark");
            Sizes.vacuum(environment, "bench_processed");
            long markRows = environment.scalar("SELECT count(*) FROM tandem_inbox_mark");
            long processedRows = environment.scalar("SELECT count(*) FROM bench_processed");
            long markBytes = Sizes.total(environment, "tandem_inbox_mark");
            long processedBytes = Sizes.total(environment, "bench_processed");
            String variant = "week" + week;
            report.row(Row.of(variant, "marks.rows", markRows, "rows"));
            report.row(Row.of(variant, "marks.bytes", markBytes, "bytes"));
            report.row(Row.of(variant, "processed.rows", processedRows, "rows"));
            report.row(Row.of(variant, "processed.bytes", processedBytes, "bytes"));
            report.check(markRows == I6Arithmetic.markRows(day, orders),
                    variant + ": " + markRows + " marks, " + I6Arithmetic.markRows(day, orders) + " by rule");
            report.check(processedRows == I6Arithmetic.processedRows(day, orders, EVENTS_PER_ORDER, RETENTION_DAYS),
                    variant + ": " + processedRows + " processed rows, "
                            + I6Arithmetic.processedRows(day, orders, EVENTS_PER_ORDER, RETENTION_DAYS) + " by rule");
            report.note(String.format(Locale.ROOT, "%s marks %.1f MiB, processed %.1f MiB", variant,
                    Sizes.mib(markBytes), Sizes.mib(processedBytes)));
            if (overtakeWeek == null && markBytes > processedBytes) {
                overtakeWeek = week;
            }
        }
        report.row(Row.of("-", "overtake.week.measured", overtakeWeek == null ? "none within " + config.weeks()
                + " weeks" : Integer.toString(overtakeWeek), "week"));
        report.row(Row.of("-", "overtake.week.by_rows", I6Arithmetic.weekOf(
                I6Arithmetic.overtakeDay(EVENTS_PER_ORDER, RETENTION_DAYS)), "week"));
        report.note("marks overtake processed in bytes: " + (overtakeWeek == null ? "not within " + config.weeks()
                + " weeks" : "week " + overtakeWeek));
        return report.finish();
    }

    /**
     * One simulated day: the orders arrive (a mark each, {@value #EVENTS_PER_ORDER} events each in
     * {@code processed}, stamped with the day), then the cleanup of what is older than the retention.
     */
    private static void simulateDay(BenchmarkEnvironment environment, int day, long orders) throws SQLException {
        boolean mysql = environment.database() == Database.MYSQL;
        try (Connection connection = environment.billing().getConnection()) {
            try (PreparedStatement marks = connection.prepareStatement(mysql ? MYSQL_MARKS :
                    "INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids, "
                            + "last_partition, last_offset, updated_at) SELECT ?, ?, 'orders', 'o-' || ? || '-' || g, "
                            + EVENTS_PER_ORDER + ", ARRAY[4,3,2,1]::bigint[], g % 16, g, " + BASE
                            + " + (? * INTERVAL '1 day') FROM generate_series(1, ?) g")) {
                marks.setString(1, CONSUMER);
                marks.setString(2, EventSource.SOURCE);
                marks.setInt(3, day);
                marks.setInt(4, day);
                marks.setLong(5, orders);
                marks.executeUpdate();
            }
            try (PreparedStatement events = connection.prepareStatement(mysql ? MYSQL_EVENTS :
                    "INSERT INTO bench_processed (source, stream, subject, event_id, received_at) SELECT ?, 'orders', "
                            + "'o-' || ? || '-' || g, e, " + BASE + " + (? * INTERVAL '1 day') "
                            + "FROM generate_series(1, ?) g, generate_series(1, " + EVENTS_PER_ORDER + ") e")) {
                events.setString(1, EventSource.SOURCE);
                events.setInt(2, day);
                events.setInt(3, day);
                events.setLong(4, orders);
                events.executeUpdate();
            }
            // The events of the last 7 days stay: what is as old as the retention, or older, goes.
            try (PreparedStatement cleanup = connection.prepareStatement(mysql ? MYSQL_CLEANUP :
                    "DELETE FROM bench_processed WHERE ctid = ANY (ARRAY(SELECT ctid FROM bench_processed "
                            + "WHERE received_at <= " + BASE + " + (? * INTERVAL '1 day') LIMIT " + BATCH + "))")) {
                cleanup.setInt(1, day - RETENTION_DAYS);
                int deleted;
                do {
                    deleted = cleanup.executeUpdate();
                } while (deleted == BATCH);
            }
        }
    }
}
