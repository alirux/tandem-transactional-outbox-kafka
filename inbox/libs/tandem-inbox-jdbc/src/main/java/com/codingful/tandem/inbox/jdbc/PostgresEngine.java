package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** The marks on PostgreSQL, with the SQL of {@link PostgresStatements} (LLD-jdbc §4, §10). */
final class PostgresEngine extends SqlEngine {

    private final JdbcMarkStore.Form form;

    PostgresEngine(JdbcMarkStore.Form form) {
        super(PostgresStatements.RESET, PostgresStatements.COUNT_ABOVE, PostgresStatements.SUMMARY);
        this.form = form;
    }

    @Override
    public void checkSchema(Connection connection) throws SQLException {
        Schema.check(connection, PostgresStatements.SCHEMA_VERSION);
    }

    @Override
    public Advance advance(Connection connection, SchemaCheck schema, String consumer, InboxEvent event, int window)
            throws SQLException {
        schema.run(connection);
        if (write(connection, consumer, event, window)) {
            return Advance.ADVANCED;
        }
        return Advance.notAdvanced(find(connection, consumer, event.key()).orElseThrow(
                () -> new SQLException("the row of a duplicate is missing")));
    }

    @Override
    public Optional<Mark> find(Connection connection, String consumer, MarkKey key) throws SQLException {
        return read(connection, consumer, key, PostgresStatements.READ);
    }

    @Override
    public Optional<Mark> findForUpdate(Connection connection, String consumer, MarkKey key) throws SQLException {
        return read(connection, consumer, key, PostgresStatements.READ_FOR_UPDATE);
    }

    @Override
    public Skipped skip(Connection connection, String consumer, MarkKey key, long id, long startingValue, int window)
            throws SQLException {
        Optional<Mark> before = findForUpdate(connection, consumer, key);
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.SKIP)) {
            int i = bindKey(statement, 1, consumer, key);
            statement.setLong(i++, startingValue);
            statement.setLong(i++, id);
            statement.setLong(i++, id);
            statement.setLong(i++, startingValue);
            statement.setLong(i++, id);
            statement.setInt(i, window);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    throw new SQLException("the skip returned no row");
                }
                return new Skipped(before.map(Mark::mark).orElse(null), mark(rs));
            }
        }
    }

    @Override
    public void record(Connection connection, OperationRow row) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.RECORD)) {
            // The time is the column's default, the now() that a skip gave its mark too.
            bindRecord(statement, row);
            statement.executeUpdate();
        }
    }

    private boolean write(Connection connection, String consumer, InboxEvent event, int window) throws SQLException {
        boolean guarded = form == JdbcMarkStore.Form.GUARDED;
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

    /** Reads one mark with {@code sql}, the read of §4.3 with or without a row lock. */
    private Optional<Mark> read(Connection connection, String consumer, MarkKey key, String sql)
            throws SQLException {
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
    private Mark mark(ResultSet rs) throws SQLException {
        List<Long> recentIds = ids(rs.getArray(2));
        List<Long> skippedIds = ids(rs.getArray(3));
        int partition = rs.getInt(4);
        boolean noPartition = rs.wasNull();
        long offset = rs.getLong(5);
        boolean noOffset = rs.wasNull();
        Position position = noPartition || noOffset ? null : new Position(partition, offset);
        return new Mark(rs.getLong(1), recentIds, skippedIds, position, instant(rs, 6));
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

    @Override
    Instant instant(ResultSet rs, int column) throws SQLException {
        OffsetDateTime time = rs.getObject(column, OffsetDateTime.class);
        return time == null ? null : time.toInstant();
    }
}
