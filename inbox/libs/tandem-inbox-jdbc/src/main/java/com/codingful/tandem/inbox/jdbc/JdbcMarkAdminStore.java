package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link MarkAdminStore} on PostgreSQL (HLD-recovery §2, LLD-jdbc §10): the skip, the reset and the
 * delete of the marks, each recorded in {@code tandem_inbox_operation} in the caller's transaction,
 * reached through a {@link ConnectionSource}. Thread safe; one instance serves every consumer name of
 * its database.
 *
 * <pre>{@code
 * InboxAdmin admin = MarkAdmin.builder(new JdbcMarkAdminStore(transactions), transactions).build();
 * }</pre>
 *
 * <p>The first call checks the schema version in {@code tandem_inbox_meta}, once.
 */
public final class JdbcMarkAdminStore implements MarkAdminStore {

    private final ConnectionSource connections;
    private volatile boolean schemaChecked;

    /**
     * @param connections the connection of the caller's transaction
     * @throws NullPointerException when {@code connections} is {@code null}
     */
    public JdbcMarkAdminStore(ConnectionSource connections) {
        this.connections = Objects.requireNonNull(connections, "connections");
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        return work("mark read failed: consumer=" + consumer + " " + key,
                connection -> JdbcMarkStore.read(connection, consumer, key));
    }

    @Override
    public Mark skip(String consumer, MarkKey key, long id, int window, Audit audit) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(audit, "audit");
        if (window < 1) {
            throw new IllegalArgumentException("window must be at least 1: " + window);
        }
        return work("skip failed: consumer=" + consumer + " " + key + " id=" + id, connection -> {
            Optional<Mark> before = JdbcMarkStore.read(connection, consumer, key, PostgresStatements.READ_FOR_UPDATE);
            Mark after;
            try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.SKIP)) {
                int i = JdbcMarkStore.bindKey(statement, 1, consumer, key);
                statement.setLong(i++, id);
                statement.setLong(i++, id);
                statement.setInt(i, window);
                try (ResultSet rs = statement.executeQuery()) {
                    if (!rs.next()) {
                        throw new SQLException("the skip returned no row");
                    }
                    after = JdbcMarkStore.mark(rs);
                }
            }
            record(connection, "SKIP", consumer, MarkSelector.aggregate(consumer, key), id,
                    before.map(Mark::mark).orElse(null), after.mark(), 1, audit);
            return after;
        });
    }

    @Override
    public long reset(MarkSelector selector, long mark, Audit audit) {
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(audit, "audit");
        return work("reset failed: " + selector + " mark=" + mark, connection -> {
            Optional<Mark> before = selector.isAggregate()
                    ? JdbcMarkStore.read(connection, selector.consumer(), selector.key(),
                            PostgresStatements.READ_FOR_UPDATE)
                    : Optional.empty();
            long lowered;
            try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.RESET[shape(selector)])) {
                statement.setLong(1, mark);
                statement.setLong(2, mark);
                int i = bindSelector(statement, 3, selector);
                statement.setLong(i, mark);
                lowered = statement.executeLargeUpdate();
            }
            Long markBefore = before.map(Mark::mark).orElse(null);
            Long markAfter = !selector.isAggregate() ? Long.valueOf(mark)
                    : markBefore == null ? null : Long.valueOf(Math.min(markBefore, mark));
            record(connection, "RESET", selector.consumer(), selector, mark + 1, markBefore, markAfter, lowered, audit);
            return lowered;
        });
    }

    @Override
    public long countAbove(MarkSelector selector, long mark) {
        Objects.requireNonNull(selector, "selector");
        return work("count failed: " + selector + " mark=" + mark, connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    PostgresStatements.COUNT_ABOVE[shape(selector)])) {
                int i = bindSelector(statement, 1, selector);
                statement.setLong(i, mark);
                return count(statement);
            }
        });
    }

    @Override
    public long delete(String consumer, Audit audit) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(audit, "audit");
        return work("delete failed: consumer=" + consumer, connection -> {
            long removed;
            try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.DELETE)) {
                statement.setString(1, consumer);
                removed = statement.executeLargeUpdate();
            }
            record(connection, "DELETE", consumer, null, null, null, null, removed, audit);
            return removed;
        });
    }

    @Override
    public long count(String consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return work("count failed: consumer=" + consumer, connection -> {
            try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.COUNT)) {
                statement.setString(1, consumer);
                return count(statement);
            }
        });
    }

    private <T> T work(String failure, ConnectionSource.SqlWork<T> work) {
        try {
            return connections.withConnection(connection -> {
                if (!schemaChecked) {
                    Schema.check(connection);
                    schemaChecked = true;
                }
                return work.run(connection);
            });
        } catch (SQLException e) {
            throw new MarkStoreException(failure, e);
        }
    }

    /** 0: by source, 1: by stream, 2: one aggregate; the index of the statements of §10.2. */
    private static int shape(MarkSelector selector) {
        return selector.isAggregate() ? 2 : selector.stream() != null ? 1 : 0;
    }

    private static int bindSelector(PreparedStatement statement, int i, MarkSelector selector) throws SQLException {
        statement.setString(i++, selector.consumer());
        statement.setString(i++, selector.source());
        if (selector.stream() != null) {
            statement.setString(i++, selector.stream());
        }
        if (selector.aggregateId() != null) {
            statement.setString(i++, selector.aggregateId());
        }
        return i;
    }

    private static long count(PreparedStatement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void record(Connection connection, String kind, String consumer, MarkSelector selector,
            Long eventId, Long markBefore, Long markAfter, long changed, Audit audit) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.RECORD)) {
            statement.setString(1, kind);
            statement.setString(2, consumer);
            statement.setString(3, selector == null ? null : selector.source());
            statement.setString(4, selector == null ? null : selector.stream());
            statement.setString(5, selector == null ? null : selector.aggregateId());
            setLong(statement, 6, eventId);
            setLong(statement, 7, markBefore);
            setLong(statement, 8, markAfter);
            statement.setLong(9, changed);
            statement.setString(10, audit.operator());
            statement.setString(11, audit.reason());
            statement.executeUpdate();
        }
    }

    private static void setLong(PreparedStatement statement, int i, Long value) throws SQLException {
        if (value == null) {
            statement.setNull(i, Types.BIGINT);
        } else {
            statement.setLong(i, value);
        }
    }
}
