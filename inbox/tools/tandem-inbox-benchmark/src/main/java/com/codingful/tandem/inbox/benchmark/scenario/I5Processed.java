package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.Database;
import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Processors;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;

/**
 * {@code I5}: the marks against the classic inbox. The same records (10% of them duplicates) are drained
 * twice: by {@code MarkInbox} on the marks table, and by a consumer that inserts a row per event into a
 * processed messages table ({@code ON CONFLICT DO NOTHING}) before the effect. Then the cost of the
 * cleanup the classic inbox needs: a {@code DELETE} by age in batches of 10 thousand.
 */
public final class I5Processed implements Scenario {

    private static final int BATCH = 10_000;

    @Override
    public String id() {
        return "I5";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        String topic = context.newTopic(id(), "");
        EventSource.Sent sent;
        try (EventSource source = new EventSource(environment.bootstrapServers())) {
            sent = source.fill(topic, "i5", config.drainRecords(), config.drainAggregates(), 10);
        }

        Drain.Result marks = null;
        Drain.Result processed = null;
        String cleanup = "";
        for (String variant : config.ordered(List.of("marks", "processed"))) {
            if (variant.equals("marks")) {
                marks = drainMarks(context, report, topic, sent);
            } else {
                processed = drainProcessed(context, report, topic, sent);
                cleanup = cleanup(environment, report);
            }
        }
        report.note("marks " + DrainSupport.figure(marks) + ", processed " + DrainSupport.figure(processed)
                + ", " + cleanup);
        return report.finish();
    }

    private static Drain.Result drainMarks(ScenarioContext context, Report report, String topic, EventSource.Sent sent)
            throws Exception {
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        Drain.Result marks;
        try (Processors.Closeable processor = Processors.inbox(environment.billing(), "bench-i5", false, false)) {
            marks = DrainSupport.drainAndVerify(context, report, "marks", topic, "bench-i5-marks", sent, processor);
        }
        Sizes.vacuum(environment, "tandem_inbox_mark");
        report.row(Row.of("marks", "table.total", Sizes.mib(Sizes.total(environment, "tandem_inbox_mark")), "MiB"));
        report.row(Row.of("marks", "table.rows", environment.scalar("SELECT count(*) FROM tandem_inbox_mark"), "rows"));
        return marks;
    }

    /** Drains with the processed table and leaves its rows for the cleanup. */
    private static Drain.Result drainProcessed(ScenarioContext context, Report report, String topic,
                                               EventSource.Sent sent) throws Exception {
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        Drain.Result processed = DrainSupport.drainAndVerify(context, report, "processed", topic,
                "bench-i5-processed", sent, Processors.processed(environment.billing(), environment.database()));
        Sizes.vacuum(environment, "bench_processed");
        long rows = environment.scalar("SELECT count(*) FROM bench_processed");
        report.row(Row.of("processed", "table.total", Sizes.mib(Sizes.total(environment, "bench_processed")), "MiB"));
        report.row(Row.of("processed", "table.rows", rows, "rows"));
        report.check(rows == sent.distinct(), "processed: " + rows + " rows, " + sent.distinct() + " expected");
        return processed;
    }

    /**
     * Times the cleanup of the processed table, right after its drain (before another variant resets the
     * database), and reports it.
     *
     * @return the figure for the summary line
     */
    private static String cleanup(BenchmarkEnvironment environment, Report report) throws SQLException {
        long rows = environment.scalar("SELECT count(*) FROM bench_processed");
        long start = System.nanoTime();
        long deleted = delete(environment);
        double seconds = (System.nanoTime() - start) / 1e9;
        report.row(Row.of("processed", "cleanup.rows", deleted, "rows"));
        report.row(Row.of("processed", "cleanup.duration", seconds, "s"));
        report.row(Row.of("processed", "cleanup.rate", seconds == 0 ? 0 : deleted / seconds, "rows/s"));
        report.check(deleted == rows, "processed: the cleanup deleted " + deleted + " of " + rows + " rows");
        Sizes.vacuum(environment, "bench_processed");
        report.row(Row.of("processed", "table.total_after_cleanup",
                Sizes.mib(Sizes.total(environment, "bench_processed")), "MiB"));
        return String.format(Locale.ROOT, "cleanup %d rows in %.2fs", deleted, seconds);
    }

    /** Deletes every row older than the retention (here: everything), 10 thousand at a time. */
    private static long delete(BenchmarkEnvironment environment) throws SQLException {
        String sql = "DELETE FROM bench_processed WHERE ctid = ANY (ARRAY(SELECT ctid FROM bench_processed "
                + "WHERE received_at < ? LIMIT " + BATCH + "))";
        if (environment.database() == Database.MYSQL) {
            sql = "DELETE FROM bench_processed WHERE received_at < ? LIMIT " + BATCH;
        }
        Timestamp cutoff = Timestamp.from(Instant.now().plus(1, ChronoUnit.DAYS));
        long total = 0;
        int deleted;
        do {
            try (Connection connection = environment.billing().getConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setTimestamp(1, cutoff);
                deleted = statement.executeUpdate();
            }
            total += deleted;
        } while (deleted == BATCH);
        return total;
    }
}
