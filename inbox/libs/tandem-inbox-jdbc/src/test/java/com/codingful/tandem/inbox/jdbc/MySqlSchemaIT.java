package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkStoreException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** What the store does on a MySQL whose schema it cannot use, checked after the first write (LLD-mysql §4.3). */
@Tag("integration")
@Tag("mysql")
class MySqlSchemaIT {

    private static final String DATABASE = "changed_schema";

    @Test
    void GIVEN_a_database_without_the_tables_WHEN_the_first_event_arrives_THEN_the_missing_schema_is_reported()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, false);

        assertRefusedBeforeTheHandler(database, "schema is missing");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "UPDATE tandem_inbox_meta SET value = '2'                                   | version 2, this release needs 3",
        "DELETE FROM tandem_inbox_meta                                              | version null",
        "ALTER TABLE tandem_inbox_mark MODIFY aggregate_id VARCHAR(255) NOT NULL COLLATE utf8mb4_0900_ai_ci"
                + " | tandem_inbox_mark.aggregate_id has collation utf8mb4_0900_ai_ci",
        "ALTER TABLE tandem_inbox_mark MODIFY source VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_swedish_ci NOT NULL"
                + " | tandem_inbox_mark.source has collation latin1_swedish_ci",
        "ALTER TABLE tandem_inbox_operation MODIFY stream VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"
                + " | tandem_inbox_operation.stream has collation utf8mb4_0900_bin"})
    void GIVEN_a_schema_the_store_cannot_use_WHEN_the_first_event_arrives_THEN_its_handler_does_not_run_and_nothing_is_kept(
            String change, String reason) throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, change);

        assertRefusedBeforeTheHandler(database, reason);
        try (Connection connection = database.getConnection(); Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM tandem_inbox_mark")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero();
        }
    }

    @Test
    void GIVEN_an_older_schema_without_a_column_WHEN_the_first_event_arrives_THEN_its_version_is_reported_and_not_the_column()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, "UPDATE tandem_inbox_meta SET value = '2'",
                "ALTER TABLE tandem_inbox_mark DROP COLUMN skipped_ids");

        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        assertThatThrownBy(() -> tx.run(connection -> store.advance("c", event(), 8)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("version 2")
                .satisfies(refused -> assertThat(refused.getSuppressed()).singleElement()
                        .isInstanceOf(SQLException.class));
    }

    @Test
    void GIVEN_a_database_without_the_table_of_the_marks_WHEN_the_store_is_first_used_THEN_the_schema_is_refused_as_incomplete()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, "DROP TABLE tandem_inbox_mark");

        assertRefusedAtStartup(database, "tandem_inbox_mark is missing");
        assertRefusedBeforeTheHandler(database, "tandem_inbox_mark is missing");
    }

    @Test
    void GIVEN_a_user_without_grants_on_the_marks_WHEN_the_store_is_first_used_THEN_the_schema_is_refused_as_incomplete()
            throws Exception {
        MySqlTestDatabase.database(DATABASE, true);
        DataSource database = MySqlTestDatabase.restrictedTo(DATABASE, "SELECT ON tandem_inbox_meta");

        assertRefusedAtStartup(database, "no grant on it");
        assertRefusedBeforeTheHandler(database, "no grant on it");
    }

    @Test
    void GIVEN_a_user_with_grants_only_on_what_a_consumer_uses_WHEN_an_event_arrives_THEN_it_is_applied()
            throws Exception {
        MySqlTestDatabase.database(DATABASE, true);
        DataSource database = MySqlTestDatabase.restrictedTo(DATABASE, "SELECT ON tandem_inbox_meta",
                "SELECT, INSERT, UPDATE ON tandem_inbox_mark");

        assertApplied(database);
    }

    @Test
    void GIVEN_tables_whose_columns_are_named_in_upper_case_WHEN_an_event_arrives_THEN_it_is_applied()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, "ALTER TABLE tandem_inbox_mark RENAME COLUMN source TO SOURCE,"
                + " RENAME COLUMN stream TO STREAM");

        assertApplied(database);
    }

    @Test
    void GIVEN_a_session_the_database_drops_WHEN_the_first_event_arrives_THEN_the_store_is_unavailable_and_works_again_later()
            throws Exception {
        JdbcTransactions tx = new JdbcTransactions(MySqlTestDatabase.database(DATABASE, true));
        JdbcMarkStore store = new JdbcMarkStore(tx);

        assertThatThrownBy(() -> tx.run(connection -> {
            MySqlTestDatabase.drop(connection);
            store.advance("c", event(), 8);
        })).isInstanceOf(MarkStoreException.class).hasCauseInstanceOf(SQLException.class);

        assertThat(tx.<Boolean>call(connection -> store.advance("c", event(), 8).advanced())).isTrue();
    }

    @Test
    void GIVEN_a_write_that_failed_WHEN_the_session_drops_before_the_schema_is_read_THEN_the_failure_of_the_write_is_reported()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, false);
        MySqlEngine engine = new MySqlEngine();
        try (Connection connection = database.getConnection()) {
            assertThatThrownBy(() -> engine.advance(connection, dropped -> {
                MySqlTestDatabase.drop(dropped);
                engine.checkSchema(dropped);
            }, "c", event(), 8)).isInstanceOf(SQLException.class).hasMessageContaining("tandem_inbox_mark")
                    .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                            .isInstanceOf(SQLException.class));
        }
    }

    @Test
    void GIVEN_an_older_schema_WHEN_an_operator_skips_an_event_THEN_it_is_refused_before_anything_is_written()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, "UPDATE tandem_inbox_meta SET value = '2'");
        try (Connection connection = database.getConnection()) {
            JdbcMarkAdminStore admin = new JdbcMarkAdminStore(new FixedConnection(connection));
            assertThatThrownBy(() -> admin.skip("c", event().key(), 1, 8, new Audit("test", "MySqlSchemaIT")))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("version 2");
            assertThat(new MySqlEngine().count(connection, "c")).isZero();
        }
    }

    @Test
    void GIVEN_a_store_that_accepted_the_schema_WHEN_a_table_disappears_THEN_the_write_fails_as_a_store_failure()
            throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        tx.run(connection -> store.checkSchema());
        MySqlTestDatabase.execute(database, "DROP TABLE tandem_inbox_mark");

        assertThatThrownBy(() -> tx.run(connection -> store.advance("c", event(), 8)))
                .isInstanceOf(MarkStoreException.class).hasCauseInstanceOf(SQLException.class);
    }

    @Test
    void GIVEN_a_schema_refused_once_WHEN_it_is_corrected_THEN_the_same_store_applies_the_event() throws Exception {
        DataSource database = MySqlTestDatabase.database(DATABASE, true);
        MySqlTestDatabase.execute(database, "UPDATE tandem_inbox_meta SET value = '2'");
        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        assertThatThrownBy(() -> tx.run(connection -> store.checkSchema())).isInstanceOf(IllegalStateException.class);

        MySqlTestDatabase.execute(database, "UPDATE tandem_inbox_meta SET value = '3'");
        assertThatCode(() -> tx.run(connection -> assertThat(store.advance("c", event(), 8).advanced()).isTrue()))
                .doesNotThrowAnyException();
    }

    private static void assertApplied(DataSource database) throws SQLException {
        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        assertThat(tx.<Boolean>call(connection -> store.advance("c", event(), 8).advanced())).isTrue();
    }

    private static void assertRefusedAtStartup(DataSource database, String reason) {
        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        assertThatThrownBy(() -> tx.run(connection -> store.checkSchema()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining(reason);
    }

    private static void assertRefusedBeforeTheHandler(DataSource database, String reason) {
        JdbcTransactions tx = new JdbcTransactions(database);
        JdbcMarkStore store = new JdbcMarkStore(tx);
        AtomicBoolean handled = new AtomicBoolean();
        assertThatThrownBy(() -> tx.run(connection -> {
            store.advance("c", event(), 8);
            handled.set(true);
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining(reason);
        assertThat(handled).isFalse();
    }

    private static InboxEvent event() {
        return InboxEvent.of("s", 1, "a", "t", null);
    }
}
