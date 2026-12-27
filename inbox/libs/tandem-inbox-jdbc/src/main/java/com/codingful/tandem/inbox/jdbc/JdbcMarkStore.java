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
import java.util.List;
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
     * @throws IllegalStateException when the schema is missing, not readable by the database user, or older
     *                               than this release needs
     * @throws MarkStoreException    when the database cannot be reached or does not answer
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
                statement.setLong(i++, event.id());
            }
            statement.setInt(i, window);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    static Optional<Mark> read(Connection connection, String consumer, MarkKey key) throws SQLException {
        return read(connection, consumer, key, PostgresStatements.READ);
    }

    /** Reads one mark with {@code sql}, the read of §4.3 with or without a row lock. */
    static Optional<Mark> read(Connection connection, String consumer, MarkKey key, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bindKey(statement, 1, consumer, key);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mark(rs));
            }
        }
    }

    /** The mark of the current row of {@code rs}: mark, recent ids, skipped ids, partition, offset, updated at. */
    static Mark mark(ResultSet rs) throws SQLException {
        List<Long> recentIds = ids(rs.getArray(2));
        List<Long> skippedIds = ids(rs.getArray(3));
        int partition = rs.getInt(4);
        boolean noPartition = rs.wasNull();
        long offset = rs.getLong(5);
        boolean noOffset = rs.wasNull();
        Position position = noPartition || noOffset ? null : new Position(partition, offset);
        OffsetDateTime updatedAt = rs.getObject(6, OffsetDateTime.class);
        return new Mark(rs.getLong(1), recentIds, skippedIds, position, updatedAt.toInstant());
    }

    /** The ids of a {@code BIGINT[]} column; none when it is {@code NULL}. */
    private static List<Long> ids(Array column) throws SQLException {
        if (column == null) {
            return List.of();
        }
        Long[] ids = (Long[]) column.getArray();
        column.free();
        return Arrays.asList(ids);
    }

    static int bindKey(PreparedStatement statement, int i, String consumer, MarkKey key) throws SQLException {
        statement.setString(i++, consumer);
        statement.setString(i++, key.source());
        statement.setString(i++, key.stream());
        statement.setString(i++, key.aggregateId());
        return i;
    }

    /** Fails fast on a missing or older schema (HLD-data-model §4), once per instance. */
    private void checkSchema(Connection connection) throws SQLException {
        if (!schemaChecked) {
            Schema.check(connection);
            schemaChecked = true;
        }
    }
}
