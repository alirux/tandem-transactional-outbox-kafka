package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The schema the container applies, and what the store does on a database that lacks it (LLD-jdbc §3, §7). */
class SchemaIT extends AbstractPostgresIT {

    @Test
    void GIVEN_an_empty_database_WHEN_the_baseline_is_applied_THEN_the_schema_is_at_version_3() throws Exception {
        try (Connection connection = connect();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("3");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void GIVEN_a_database_at_an_older_version_WHEN_either_store_is_used_THEN_it_is_refused(int version) throws Exception {
        try (Connection connection = begin()) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE tandem_inbox_meta SET value = '" + version + "' WHERE key = 'schema_version'");
            }
            FixedConnection fixed = new FixedConnection(connection);
            assertThatThrownBy(() -> new JdbcMarkStore(fixed).checkSchema())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version " + version + ", this release needs 3");
            assertThatThrownBy(() -> new JdbcMarkAdminStore(fixed).count("c"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version " + version + ", this release needs 3");
            connection.rollback();
        }
    }

    @Test
    void aStoreOnADatabaseWithoutTheTablesFailsBeforeAnyWrite() throws Exception {
        execute("CREATE SCHEMA IF NOT EXISTS empty_one");
        try (Connection connection = connect()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET search_path TO empty_one");
            }
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));

            assertThatThrownBy(() -> store.find("c", new MarkKey("s", "t", "a")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("schema");
            assertThatThrownBy(() -> store.advance("c", event(), 8))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void aStoreWhenTheSchemaVersionIsZeroFails() throws Exception {
        try (Connection connection = begin()) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE tandem_inbox_meta SET value = '0' WHERE key = 'schema_version'");
            }
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));

            assertThatThrownBy(() -> store.advance("c", event(), 8))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version 0");
            connection.rollback();
        }
        try (Connection connection = begin()) {
            assertThat(new JdbcMarkStore(new FixedConnection(connection))
                    .find("c", new MarkKey("s", "t", "a"))).isEmpty();
            connection.rollback();
        }
    }

    @Test
    void checkSchemaAcceptsTheBaselineAndIsIdempotent() throws Exception {
        try (Connection connection = begin()) {
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));

            store.checkSchema();
            store.checkSchema();
            connection.rollback();
        }
    }

    @Test
    void checkSchemaFailsOnADatabaseWithoutTheTablesAndOnAnOlderVersion() throws Exception {
        execute("CREATE SCHEMA IF NOT EXISTS empty_two");
        try (Connection connection = connect()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET search_path TO empty_two");
            }
            assertThatThrownBy(() -> new JdbcMarkStore(new FixedConnection(connection)).checkSchema())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("schema");
        }
        try (Connection connection = begin()) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE tandem_inbox_meta SET value = '0' WHERE key = 'schema_version'");
            }
            assertThatThrownBy(() -> new JdbcMarkStore(new FixedConnection(connection)).checkSchema())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version 0");
            connection.rollback();
        }
    }

    @Test
    void GIVEN_a_session_the_database_drops_WHEN_either_store_is_first_used_THEN_the_store_is_unavailable_not_the_schema_missing()
            throws Exception {
        JdbcTransactions transactions = new JdbcTransactions(TandemInboxTestContainer.dataSource());
        JdbcMarkStore store = new JdbcMarkStore(transactions);
        JdbcMarkAdminStore adminStore = new JdbcMarkAdminStore(transactions);

        assertUnavailable(() -> onADroppedSession(transactions, store::checkSchema));
        assertUnavailable(() -> onADroppedSession(transactions, () -> store.advance("c", event(), 8)));
        assertUnavailable(() -> onADroppedSession(transactions, () -> adminStore.count("c")));

        // The failure is not remembered: the same stores work once the database answers.
        assertThat(transactions.<Boolean>call(connection -> store.advance("c", event(), 8).advanced())).isTrue();
        assertThat(transactions.<Long>call(connection -> adminStore.count("c"))).isEqualTo(1);
    }

    @Test
    void GIVEN_a_user_without_grants_on_the_tables_WHEN_the_schema_is_checked_THEN_it_is_refused_with_the_missing_permission_as_cause()
            throws Exception {
        try (Connection connection = begin()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE ROLE without_grants");
                statement.execute("SET LOCAL ROLE without_grants");
            }

            assertThatThrownBy(() -> new JdbcMarkStore(new FixedConnection(connection)).checkSchema())
                    .isInstanceOf(IllegalStateException.class)
                    .rootCause().hasMessageContaining("permission denied");
            connection.rollback();
        }
    }

    private static void onADroppedSession(JdbcTransactions transactions, Runnable use) throws Exception {
        transactions.run(connection -> {
            execute("SELECT pg_terminate_backend(" + backendPid(connection) + ")");
            use.run();
        });
    }

    private static void assertUnavailable(ThrowingCallable use) {
        assertThatThrownBy(use).isInstanceOf(MarkStoreException.class).hasCauseInstanceOf(SQLException.class);
    }

    private static InboxEvent event() {
        return InboxEvent.of("s", 1, "a", "t", new Position(0, 1));
    }
}
