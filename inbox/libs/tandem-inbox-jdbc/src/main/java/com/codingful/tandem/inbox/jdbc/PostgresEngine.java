package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.OperationKind;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** The marks on PostgreSQL, with the SQL of {@link PostgresStatements} (LLD-jdbc §4, §10). */
final class PostgresEngine implements MarkEngine {

    private static final System.Logger LOG = System.getLogger("com.codingful.tandem.inbox.jdbc");

    private final JdbcMarkStore.Form form;

    PostgresEngine(JdbcMarkStore.Form form) {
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
    public long reset(Connection connection, MarkSelector selector, long mark) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.RESET[shape(selector)])) {
            int i = 1;
            while (i <= 5) {
                statement.setLong(i++, mark);
            }
            i = bindSelector(statement, i, selector);
            statement.setLong(i++, mark);
            statement.setLong(i, mark);
            return statement.executeLargeUpdate();
        }
    }

    @Override
    public long countAbove(Connection connection, MarkSelector selector, long mark) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                PostgresStatements.COUNT_ABOVE[shape(selector)])) {
            int i = bindSelector(statement, 1, selector);
            statement.setLong(i++, mark);
            statement.setLong(i, mark);
            return count(statement);
        }
    }

    @Override
    public long delete(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.DELETE)) {
            statement.setString(1, consumer);
            return statement.executeLargeUpdate();
        }
    }

    @Override
    public long count(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.COUNT)) {
            statement.setString(1, consumer);
            return count(statement);
        }
    }

    @Override
    public void record(Connection connection, OperationRow row) throws SQLException {
        MarkSelector selector = row.selector();
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.RECORD)) {
            statement.setString(1, row.kind());
            statement.setString(2, row.consumer());
            statement.setString(3, selector == null ? null : selector.source());
            statement.setString(4, selector == null ? null : selector.stream());
            statement.setString(5, selector == null ? null : selector.aggregateId());
            setLong(statement, 6, row.eventId());
            setLong(statement, 7, row.markBefore());
            setLong(statement, 8, row.markAfter());
            statement.setLong(9, row.marksChanged());
            statement.setString(10, row.audit().operator());
            statement.setString(11, row.audit().reason());
            statement.executeUpdate();
        }
    }

    @Override
    public List<Operation> operations(Connection connection, String consumer, long beforeId, int limit)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.OPERATIONS)) {
            statement.setString(1, consumer);
            statement.setLong(2, beforeId);
            statement.setInt(3, limit);
            List<Operation> operations = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    operation(rs).ifPresent(operations::add);
                }
            }
            return operations;
        }
    }

    @Override
    public Optional<Instant> lastWrite(Connection connection, MarkSelector selector) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                PostgresStatements.LAST_WRITE[shape(selector)])) {
            bindSelector(statement, 1, selector);
            return instant(statement);
        }
    }

    @Override
    public Optional<Instant> lastWrite(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.LAST_WRITE_CONSUMER)) {
            statement.setString(1, consumer);
            return instant(statement);
        }
    }

    @Override
    public MarkSummary summary(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.SUMMARY)) {
            statement.setLong(1, MarkSummary.RECENT.toSeconds());
            statement.setString(2, consumer);
            statement.setString(3, consumer);
            try (ResultSet rs = statement.executeQuery()) {
                Instant readAt = null;
                List<MarkSummary.Group> groups = new ArrayList<>();
                while (rs.next()) {
                    readAt = rs.getObject(1, OffsetDateTime.class).toInstant();
                    if (rs.getString(2) != null) {
                        Long partition = nullableLong(rs, 4);
                        groups.add(new MarkSummary.Group(rs.getString(2), rs.getString(3),
                                partition == null ? null : partition.intValue(), rs.getLong(5), rs.getLong(6),
                                rs.getObject(7, OffsetDateTime.class).toInstant(), nullableLong(rs, 8),
                                instant(rs.getObject(9, OffsetDateTime.class))));
                    }
                }
                return MarkSummary.of(consumer, readAt, groups);
            }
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
    private static Optional<Mark> read(Connection connection, String consumer, MarkKey key, String sql)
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
    private static Mark mark(ResultSet rs) throws SQLException {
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

    private static int bindKey(PreparedStatement statement, int i, String consumer, MarkKey key) throws SQLException {
        statement.setString(i++, consumer);
        statement.setString(i++, key.source());
        statement.setString(i++, key.stream());
        statement.setString(i++, key.aggregateId());
        return i;
    }

    private static Instant instant(OffsetDateTime time) {
        return time == null ? null : time.toInstant();
    }

    /** The operation of the current row; empty for a kind this version does not know. */
    private static Optional<Operation> operation(ResultSet rs) throws SQLException {
        String kind = rs.getString(2);
        OperationKind known;
        try {
            known = OperationKind.valueOf(kind);
        } catch (IllegalArgumentException e) {
            long id = rs.getLong(1);
            LOG.log(System.Logger.Level.WARNING, () -> "operation " + id + " of unknown kind " + kind + " skipped");
            return Optional.empty();
        }
        return Optional.of(new Operation(rs.getLong(1), known, rs.getString(3), rs.getString(4), rs.getString(5),
                rs.getString(6), nullableLong(rs, 7), nullableLong(rs, 8), nullableLong(rs, 9), rs.getLong(10),
                rs.getString(11), rs.getString(12), rs.getObject(13, OffsetDateTime.class).toInstant()));
    }

    private static Long nullableLong(ResultSet rs, int column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private static Optional<Instant> instant(PreparedStatement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            rs.next();
            OffsetDateTime value = rs.getObject(1, OffsetDateTime.class);
            return Optional.ofNullable(value).map(OffsetDateTime::toInstant);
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

    private static void setLong(PreparedStatement statement, int i, Long value) throws SQLException {
        if (value == null) {
            statement.setNull(i, Types.BIGINT);
        } else {
            statement.setLong(i, value);
        }
    }
}
