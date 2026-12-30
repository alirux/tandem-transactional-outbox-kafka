package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The same random sequence of events and operations on both databases (LLD-mysql §8). */
@Tag("integration")
class OperationsParityIT {

    private static final Audit AUDIT = new Audit("test", "OperationsParityIT");
    private static final int STEPS = 1_500;
    /** Few names, so that the steps meet on the same marks. */
    private static final int NAMES = 2;

    @Test
    void GIVEN_the_same_events_and_operations_WHEN_they_run_on_both_databases_THEN_they_leave_the_same_marks_and_records()
            throws Exception {
        long seed = System.nanoTime();
        InboxDatabase postgres = new PostgresDatabase();
        InboxDatabase mysql = new MySqlDatabase(Connection.TRANSACTION_READ_COMMITTED);

        List<String> onPostgres = run(postgres, new Random(seed));
        List<String> onMySql = run(mysql, new Random(seed));

        // The outcomes first: they name the step at which the two part.
        assertThat(onMySql).as("outcomes with the seed %d", seed).isEqualTo(onPostgres);
        assertThat(marks(mysql)).as("marks with the seed %d", seed).isNotEmpty().isEqualTo(marks(postgres));
        assertThat(records(mysql)).as("records with the seed %d", seed).isNotEmpty().isEqualTo(records(postgres));
    }

    private static List<String> run(InboxDatabase database, Random random) throws SQLException {
        database.emptyTheTables();
        List<String> outcomes = new ArrayList<>();
        try (Connection connection = database.connect()) {
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection), database.engine());
            JdbcMarkAdminStore admin = new JdbcMarkAdminStore(new FixedConnection(connection), database.engine());
            for (int step = 0; step < STEPS; step++) {
                MarkKey key = new MarkKey("s" + random.nextInt(NAMES), "t" + random.nextInt(NAMES),
                        "a" + random.nextInt(NAMES));
                long id = id(random);
                int window = 1 + random.nextInt(6);
                int kind = random.nextInt(20);
                String outcome;
                if (kind < 10) {
                    Position position = random.nextInt(4) == 0 ? null : new Position(random.nextInt(3), step);
                    InboxEvent event = InboxEvent.of(key.source(), id, key.aggregateId(), key.stream(), position);
                    outcome = "advance " + store.advance("c", event, window).advanced();
                } else if (kind < 17) {
                    Mark skipped = admin.skip("c", key, id, window, AUDIT);
                    outcome = "skip " + skipped.mark() + skipped.recentIds() + skipped.skippedIds()
                            + skipped.position();
                } else {
                    MarkSelector selector = switch (kind) {
                        case 17 -> MarkSelector.source("c", key.source());
                        case 18 -> MarkSelector.stream("c", key.source(), key.stream());
                        default -> MarkSelector.aggregate("c", key);
                    };
                    outcome = "reset " + admin.countAbove(selector, id) + " " + admin.reset(selector, id, AUDIT);
                }
                outcomes.add(step + " " + key + " " + id + " " + outcome);
            }
            MarkSummary summary = admin.summary("c");
            summary.streams().forEach(stream -> {
                outcomes.add(stream.source() + " " + stream.stream() + " " + stream.marks());
                stream.partitions().forEach(p -> outcomes.add(p.partition() + " " + p.highestOffset()));
            });
        }
        return outcomes;
    }

    /** Mostly close to each other, sometimes negative, rarely an end of the range. */
    private static long id(Random random) {
        return switch (random.nextInt(200)) {
            case 0 -> Long.MIN_VALUE;
            case 1 -> Long.MAX_VALUE;
            default -> random.nextInt(40) - 8;
        };
    }

    /** The rows as they are stored, but for the times and the token; the brackets of the arrays are made the same. */
    private static List<String> marks(InboxDatabase database) throws SQLException {
        return rows(database, "SELECT source, stream, aggregate_id, mark, recent_ids, skipped_ids, last_partition,"
                + " last_offset FROM tandem_inbox_mark ORDER BY source, stream, aggregate_id");
    }

    private static List<String> records(InboxDatabase database) throws SQLException {
        return rows(database, "SELECT kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after,"
                + " marks_changed, operator, reason FROM tandem_inbox_operation ORDER BY id");
    }

    private static List<String> rows(InboxDatabase database, String sql) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Connection connection = database.connect(); Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                    row.append(rs.getString(i)).append('|');
                }
                rows.add(row.toString().replace('{', '[').replace('}', ']').replace(" ", ""));
            }
        }
        return rows;
    }
}
