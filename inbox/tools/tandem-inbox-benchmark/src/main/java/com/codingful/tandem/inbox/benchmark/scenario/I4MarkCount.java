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
import java.util.Locale;

/**
 * {@code I4}: the growth of the mark table. The marks are seeded to 10 thousand, 100 thousand, 1 million and
 * 10 million rows ({@code INSERT ... SELECT generate_series}), and a drain runs over each population. Table
 * and index size are read after a {@code VACUUM (ANALYZE)}; the service time is the drain's.
 */
public final class I4MarkCount implements Scenario {

    private static final String CONSUMER = "bench-i4";
    private static final int CHUNK = 1_000_000;

    @Override
    public String id() {
        return "I4";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        int seeded = 0;
        long drained = 0;
        for (int size : config.markSizes()) {
            seed(environment, seeded + 1, size);
            seeded = size;
            Sizes.vacuum(environment, "tandem_inbox_mark");
            String variant = "marks-" + size;
            long tableBefore = Sizes.table(environment, "tandem_inbox_mark");
            long indexBefore = Sizes.indexes(environment, "tandem_inbox_mark");
            String topic = context.newTopic(id(), String.valueOf(size));
            EventSource.Sent sent;
            try (EventSource source = new EventSource(environment.bootstrapServers())) {
                sent = source.fill(topic, "i4-" + size, config.drainRecords(), config.drainAggregates(), 0);
            }
            environment.resetEffects();
            Drain.Result result;
            try (Processors.Closeable processor = Processors.inbox(environment.billing(), CONSUMER, false, false)) {
                result = DrainSupport.drainAndVerify(context, report, variant, topic, "bench-i4-" + size, sent,
                        processor);
            }
            drained += config.drainAggregates();
            Sizes.vacuum(environment, "tandem_inbox_mark");
            long rows = environment.scalar("SELECT count(*) FROM tandem_inbox_mark");
            report.row(Row.of(variant, "marks.rows", rows, "rows"));
            report.row(Row.of(variant, "marks.table_before", Sizes.mib(tableBefore), "MiB"));
            report.row(Row.of(variant, "marks.index_before", Sizes.mib(indexBefore), "MiB"));
            report.row(Row.of(variant, "marks.table", Sizes.mib(Sizes.table(environment, "tandem_inbox_mark")), "MiB"));
            report.row(Row.of(variant, "marks.index", Sizes.mib(Sizes.indexes(environment, "tandem_inbox_mark")), "MiB"));
            report.check(rows == size + drained, variant + ": " + rows + " marks, " + (size + drained) + " expected");
            report.note(String.format(Locale.ROOT, "%s: table %.0f MiB, index %.0f MiB, %s", variant,
                    Sizes.mib(tableBefore), Sizes.mib(indexBefore), DrainSupport.figure(result)));
        }
        return report.finish();
    }

    /** Adds the marks {@code from} to {@code to}, a million at a time. */
    private static void seed(BenchmarkEnvironment environment, int from, int to) throws SQLException {
        String sql = "INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids, "
                + "last_partition, last_offset, updated_at) SELECT ?, ?, ?, 'seed-' || g, 1, ARRAY[1]::bigint[], "
                + "g % 16, g, now() FROM generate_series(?, ?) g";
        if (environment.database() == Database.MYSQL) {
            sql = "INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids, "
                    + "last_partition, last_offset, updated_at, write_token) SELECT ?, ?, ?, CONCAT('seed-', g), 1, '[1]', "
                    + "g % 16, g, UTC_TIMESTAMP(6), RANDOM_BYTES(16) FROM (SELECT ? + n AS g FROM bench_number) s "
                    + "WHERE g <= ?";
        }
        for (int start = from; start <= to; start += CHUNK) {
            int end = Math.min(to, start + CHUNK - 1);
            try (Connection connection = environment.billing().getConnection();
                 PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, CONSUMER);
                statement.setString(2, EventSource.SOURCE);
                statement.setString(3, "seed");
                statement.setInt(4, start);
                statement.setInt(5, end);
                statement.executeUpdate();
            }
        }
    }
}
