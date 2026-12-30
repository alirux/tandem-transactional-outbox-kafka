package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The record of each operation in {@code tandem_inbox_operation} (LLD-jdbc §10.3, §10.5). */
@Tag("integration")
abstract class AbstractOperationRecordIT {

    private final InboxDatabase database;

    private static final Audit AUDIT = new Audit("alice", "INC-7: poison event");
    private static final MarkKey KEY = new MarkKey("s", "t", "a");

    private final JdbcTransactions tx;
    private final JdbcMarkStore marks;
    private final JdbcMarkAdminStore admin;

    AbstractOperationRecordIT(InboxDatabase database) {
        this.database = database;
        this.tx = new JdbcTransactions(database.dataSource());
        this.marks = new JdbcMarkStore(tx, database.engine());
        this.admin = new JdbcMarkAdminStore(tx, database.engine());
    }

    @BeforeEach
    void emptyTheTables() throws SQLException {
        database.emptyTheTables();
    }

    @Test
    void eachKindIsRecordedWithItsSelectorAndMarks() throws Exception {
        tx.run(c -> marks.advance("c", InboxEvent.of("s", 5, "a", "t", new Position(0, 1)), 8));
        tx.run(c -> admin.skip("c", KEY, 6, 8, AUDIT));
        tx.run(c -> admin.skip("c", new MarkKey("s", "t", "new"), 3, 8, AUDIT));
        tx.run(c -> admin.reset(MarkSelector.aggregate("c", KEY), 4, AUDIT));
        tx.run(c -> admin.reset(MarkSelector.stream("c", "s", "t"), 1, AUDIT));
        tx.run(c -> admin.delete("c", AUDIT));

        assertThat(rows()).containsExactly(
                List.of("SKIP", "c", "s", "t", "a", "6", "5", "5", "1", "alice", "INC-7: poison event"),
                List.of("SKIP", "c", "s", "t", "new", "3", "null", "0", "1", "alice", "INC-7: poison event"),
                List.of("RESET", "c", "s", "t", "a", "5", "5", "4", "1", "alice", "INC-7: poison event"),
                List.of("RESET", "c", "s", "t", "null", "2", "null", "1", "2", "alice", "INC-7: poison event"),
                List.of("DELETE", "c", "null", "null", "null", "null", "null", "null", "2", "alice",
                        "INC-7: poison event"));
    }

    @Test
    void GIVEN_a_skip_above_the_mark_WHEN_a_reset_only_undoes_it_THEN_the_record_keeps_the_mark_the_row_has()
            throws Exception {
        tx.run(c -> marks.advance("c", InboxEvent.of("s", 5, "a", "t", new Position(0, 1)), 8));
        tx.run(c -> admin.skip("c", KEY, 9, 8, AUDIT));
        tx.run(c -> admin.reset(MarkSelector.aggregate("c", KEY), 8, AUDIT));

        // event id 9, mark before 5, mark after 5 and not 8, one mark changed
        assertThat(rows().get(1)).containsExactly(
                "RESET", "c", "s", "t", "a", "9", "5", "5", "1", "alice", "INC-7: poison event");
    }

    @Test
    void aResetThatChangesNothingIsRecordedToo() throws Exception {
        tx.run(c -> admin.reset(MarkSelector.source("c", "s"), 10, AUDIT));
        assertThat(rows()).singleElement().satisfies(row -> {
            assertThat(row.get(0)).isEqualTo("RESET");
            assertThat(row.get(8)).isEqualTo("0");
        });
    }

    @Test
    void GIVEN_an_aggregate_never_seen_WHEN_it_is_reset_THEN_the_record_has_no_mark_before_or_after() throws Exception {
        tx.run(c -> admin.reset(MarkSelector.aggregate("c", KEY), 8, AUDIT));

        assertThat(rows()).containsExactly(List.of(
                "RESET", "c", "s", "t", "a", "9", "null", "null", "0", "alice", "INC-7: poison event"));
    }

    @Test
    void aRecordOfAKindThisVersionDoesNotKnowIsLeftOutOfTheTrail() throws Exception {
        tx.run(c -> admin.skip("c", KEY, 1, 8, AUDIT));
        try (Connection connection = database.connect(); Statement statement = connection.createStatement()) {
            statement.executeUpdate("INSERT INTO tandem_inbox_operation (kind, consumer, marks_changed, operator, reason)"
                    + " VALUES ('REWIND', 'c', 0, 'later', 'a kind of a later version')");
        }
        tx.run(c -> admin.skip("c", KEY, 2, 8, AUDIT));
        List<com.codingful.tandem.inbox.core.Operation> trail = tx.call(c -> admin.operations("c", Long.MAX_VALUE, 10));
        assertThat(trail).extracting(com.codingful.tandem.inbox.core.Operation::eventId).containsExactly(2L, 1L);
    }

    @Test
    void aRolledBackOperationLeavesNoRecord() throws Exception {
        assertThatThrownBy(() -> tx.run(c -> {
            admin.skip("c", KEY, 1, 8, AUDIT);
            throw new SQLException("the caller fails after the skip");
        })).isInstanceOf(SQLException.class);
        assertThat(rows()).isEmpty();
    }

    private List<List<String>> rows() throws SQLException {
        List<List<String>> rows = new ArrayList<>();
        try (Connection connection = database.connect(); Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT kind, consumer, source, stream, aggregate_id, event_id,"
                     + " mark_before, mark_after, marks_changed, operator, reason, performed_at"
                     + " FROM tandem_inbox_operation ORDER BY id")) {
            while (rs.next()) {
                String[] row = new String[11];
                for (int i = 0; i < row.length; i++) {
                    row[i] = String.valueOf(rs.getString(i + 1));
                }
                assertThat(rs.getTimestamp(12)).isNotNull();
                rows.add(Arrays.asList(row));
            }
        }
        return rows;
    }
}
