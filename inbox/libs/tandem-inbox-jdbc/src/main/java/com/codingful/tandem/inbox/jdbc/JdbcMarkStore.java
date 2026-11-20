package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link MarkStore} on PostgreSQL (HLD-data-model §2, LLD-jdbc §3): one conditional upsert per
 * event, in the caller's transaction, reached through a {@link ConnectionSource}. A duplicate is
 * reported from the row the upsert locked. Thread safe; one instance serves every consumer name of its
 * database.
 *
 * <p>The first call checks the schema version in {@code tandem_inbox_meta}, once.
 */
public final class JdbcMarkStore implements MarkStore {

    /** The form of the conditional write; only the tests and the benchmark choose another. */
    enum Form { PLAIN, GUARDED }

    private final ConnectionSource connections;
    private final Form form;
    private volatile boolean schemaChecked;

    /**
     * @param connections the connection of the caller's transaction
     * @throws NullPointerException when {@code connections} is {@code null}
     */
    public JdbcMarkStore(ConnectionSource connections) {
        this(connections, Form.PLAIN);
    }

    JdbcMarkStore(ConnectionSource connections, Form form) {
        this.connections = Objects.requireNonNull(connections, "connections");
        this.form = Objects.requireNonNull(form, "form");
    }

    @Override
    public Advance advance(String consumer, InboxEvent event, int window) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(event, "event");
        if (window < 1) {
            throw new IllegalArgumentException("window must be at least 1: " + window);
        }
        try {
            return connections.withConnection(connection -> {
                checkSchema(connection);
                if (write(connection, consumer, event, window)) {
                    return Advance.ADVANCED;
                }
                return Advance.notAdvanced(read(connection, consumer, event.key()).orElseThrow(
                        () -> new SQLException("the row of a duplicate is missing")));
            });
        } catch (SQLException e) {
            throw new MarkStoreException("mark write failed: consumer=" + consumer + " source=" + event.source()
                    + " id=" + event.id() + " subject=" + event.aggregateId() + " stream=" + event.stream(), e);
        }
    }

    /**
     * Runs the schema check of the first use now, on the connection of the transaction current on the
     * calling thread, so an application can fail at startup instead of at its first record (HLD-data-model
     * §4). Idempotent: once the schema is accepted, later calls (and the first use) do not touch the database.
     *
     * @throws IllegalStateException when the schema is missing or older than this release needs
     * @throws MarkStoreException    when the database cannot be reached
     */
    public void checkSchema() {
        try {
            connections.withConnection(connection -> {
                checkSchema(connection);
                return null;
            });
        } catch (SQLException e) {
            throw new MarkStoreException("schema check failed: the database could not be read", e);
        }
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        try {
            return connections.withConnection(connection -> {
                checkSchema(connection);
                return read(connection, consumer, key);
            });
        } catch (SQLException e) {
            throw new MarkStoreException("mark read failed: consumer=" + consumer + " " + key, e);
        }
    }

    private boolean write(Connection connection, String consumer, InboxEvent event, int window) throws SQLException {
        boolean guarded = form == Form.GUARDED;
        try (PreparedStatement statement = connection.prepareStatement(
                guarded ? PostgresStatements.ADVANCE_GUARDED : PostgresStatements.ADVANCE)) {
            int i = 1;
            if (guarded) {
                i = bindKey(statement, i, consumer, event.key());
            }
            i = bindKey(statement, i, consumer, event.key());
            statement.setLong(i++, event.id());
            statement.setLong(i++, event.id());
            Position position = event.position();
            if (position == null) {
                statement.setNull(i++, Types.INTEGER);
                statement.setNull(i++, Types.BIGINT);
            } else {
                statement.setInt(i++, position.partition());
                statement.setLong(i++, position.offset());
            }
            if (guarded) {
                statement.setLong(i++, event.id());
            }
            statement.setInt(i, window);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static Optional<Mark> read(Connection connection, String consumer, MarkKey key) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.READ)) {
            bindKey(statement, 1, consumer, key);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                Array recent = rs.getArray(2);
                Long[] ids = (Long[]) recent.getArray();
                recent.free();
                int partition = rs.getInt(3);
                boolean noPartition = rs.wasNull();
                long offset = rs.getLong(4);
                boolean noOffset = rs.wasNull();
                Position position = noPartition || noOffset ? null : new Position(partition, offset);
                OffsetDateTime updatedAt = rs.getObject(5, OffsetDateTime.class);
                return Optional.of(new Mark(rs.getLong(1), Arrays.asList(ids), position, updatedAt.toInstant()));
            }
        }
    }

    private static int bindKey(PreparedStatement statement, int i, String consumer, MarkKey key) throws SQLException {
        statement.setString(i++, consumer);
        statement.setString(i++, key.source());
        statement.setString(i++, key.stream());
        statement.setString(i++, key.aggregateId());
        return i;
    }

    /** Fails fast on a missing or older schema (HLD-data-model §4), once per instance. */
    private void checkSchema(Connection connection) {
        if (schemaChecked) {
            return;
        }
        String found;
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.SCHEMA_VERSION);
             ResultSet rs = statement.executeQuery()) {
            found = rs.next() ? rs.getString(1) : null;
        } catch (SQLException e) {
            throw new IllegalStateException("the Tandem Inbox schema is missing (tandem_inbox_meta unreadable):"
                    + " apply schema version " + PostgresStatements.REQUIRED_SCHEMA_VERSION, e);
        }
        int version;
        try {
            version = found == null ? 0 : Integer.parseInt(found.trim());
        } catch (NumberFormatException e) {
            version = 0;
        }
        if (version < PostgresStatements.REQUIRED_SCHEMA_VERSION) {
            throw new IllegalStateException("the Tandem Inbox schema is at version " + found + ", this release needs "
                    + PostgresStatements.REQUIRED_SCHEMA_VERSION);
        }
        schemaChecked = true;
    }
}
