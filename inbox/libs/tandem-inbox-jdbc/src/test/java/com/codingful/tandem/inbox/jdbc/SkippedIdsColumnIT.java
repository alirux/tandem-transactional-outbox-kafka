package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What the column {@code skipped_ids} holds (HLD-data-model §2, LLD-jdbc §10.5), read with SQL because
 * {@code Mark} hides the ids the mark has passed.
 */
class SkippedIdsColumnIT extends AbstractPostgresIT {

    private static final int WINDOW = 8;
    private static final Audit AUDIT = new Audit("test", "SkippedIdsColumnIT");
    private static final MarkKey KEY = new MarkKey("s", "t", "a");

    private Connection connection;
    private JdbcMarkStore marks;
    private JdbcMarkAdminStore admin;

    @BeforeEach
    void open() throws SQLException {
        connection = connect();
        marks = new JdbcMarkStore(new FixedConnection(connection));
        admin = new JdbcMarkAdminStore(new FixedConnection(connection));
    }

    @AfterEach
    void close() throws SQLException {
        connection.close();
    }

    @Test
    void GIVEN_events_never_skipped_WHEN_they_are_applied_THEN_the_column_is_null() throws Exception {
        apply(1);
        apply(2);
        assertThat(column()).isNull();
    }

    @Test
    void GIVEN_skipped_events_WHEN_an_event_passes_some_THEN_the_column_stays_until_the_next_skip_removes_them() throws Exception {
        apply(1);
        skip(9);
        skip(3);
        assertThat(column()).isEqualTo("{3,9}");

        apply(5);
        assertThat(column()).isEqualTo("{3,9}");

        skip(7);
        assertThat(column()).isEqualTo("{7,9}");
    }

    @Test
    void GIVEN_only_skipped_events_the_mark_has_passed_WHEN_an_event_below_the_mark_is_skipped_THEN_the_column_is_null() throws Exception {
        apply(1);
        skip(3);
        apply(5);
        assertThat(column()).isEqualTo("{3}");

        skip(4);
        assertThat(column()).isNull();
    }

    @Test
    void GIVEN_skipped_events_WHEN_a_reset_undoes_them_all_THEN_the_column_is_null() throws Exception {
        apply(1);
        skip(3);
        skip(9);
        reset(8);
        assertThat(column()).isEqualTo("{3}");

        reset(2);
        assertThat(column()).isNull();
    }

    private void apply(long id) {
        assertThat(marks.advance("c", InboxEvent.of("s", id, "a", "t", new Position(0, id)), WINDOW).advanced()).isTrue();
    }

    private void skip(long id) {
        admin.skip("c", KEY, id, WINDOW, AUDIT);
    }

    private void reset(long mark) {
        admin.reset(MarkSelector.aggregate("c", KEY), mark, AUDIT);
    }

    /** The column as PostgreSQL prints it, {@code null} when it is {@code NULL}. */
    private String column() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT skipped_ids::text FROM tandem_inbox_mark")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }
}
