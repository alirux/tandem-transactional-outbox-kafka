package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

/** The schema the container applies, and what the store does on a database that lacks it (LLD-jdbc §3, §7). */
class SchemaIT extends AbstractPostgresIT {

    @Test
    void theBaselineGivesSchemaVersionTwo() throws Exception {
        try (Connection connection = connect();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("2");
        }
    }

    @Test
    void bothStoresRefuseADatabaseAtVersionOne() throws Exception {
        try (Connection connection = begin()) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE tandem_inbox_meta SET value = '1' WHERE key = 'schema_version'");
            }
            FixedConnection fixed = new FixedConnection(connection);
            assertThatThrownBy(() -> new JdbcMarkStore(fixed).checkSchema())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version 1, this release needs 2");
            assertThatThrownBy(() -> new JdbcMarkAdminStore(fixed).count("c"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("version 1, this release needs 2");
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

    private static InboxEvent event() {
        return InboxEvent.of("s", 1, "a", "t", new Position(0, 1));
    }
}
