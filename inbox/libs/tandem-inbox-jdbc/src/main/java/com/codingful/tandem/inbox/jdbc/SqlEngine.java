package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.OperationKind;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The operations that every database runs the same way, with the SQL of {@link SharedStatements}, or with an SQL of its
 * own that takes the same parameters and returns the same columns (LLD-mysql §1).
 */
abstract class SqlEngine implements MarkEngine {

    private static final System.Logger LOG = System.getLogger("com.codingful.tandem.inbox.jdbc");

    private final String[] reset;
    private final String[] countAbove;
    private final String summary;

    /**
     * @param reset      by selector shape (source, stream, aggregate); parameters: the new mark five times, the
     *                   selector's values, the new mark twice
     * @param countAbove by selector shape; parameters: the selector's values, the new mark twice
     * @param summary    parameters: the recent window in seconds, consumer, consumer; columns: those of
     *                   {@link PostgresStatements#SUMMARY}
     */
    SqlEngine(String[] reset, String[] countAbove, String summary) {
        this.reset = reset;
        this.countAbove = countAbove;
        this.summary = summary;
    }

    /** The time of a column, {@code null} when it is {@code NULL}. */
    abstract Instant instant(ResultSet rs, int column) throws SQLException;

    /** Refuses, with an {@link IllegalArgumentException}, a selector whose values the database would change. */
    void requireStorable(MarkSelector selector) {
    }

    @Override
    public long reset(Connection connection, MarkSelector selector, long mark) throws SQLException {
        requireStorable(selector);
        try (PreparedStatement statement = connection.prepareStatement(reset[shape(selector)])) {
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
        requireStorable(selector);
        try (PreparedStatement statement = connection.prepareStatement(countAbove[shape(selector)])) {
            int i = bindSelector(statement, 1, selector);
            statement.setLong(i++, mark);
            statement.setLong(i, mark);
            return count(statement);
        }
    }

    @Override
    public long delete(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SharedStatements.DELETE)) {
            statement.setString(1, consumer);
            return statement.executeLargeUpdate();
        }
    }

    @Override
    public long count(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SharedStatements.COUNT)) {
            statement.setString(1, consumer);
            return count(statement);
        }
    }

    @Override
    public List<Operation> operations(Connection connection, String consumer, long beforeId, int limit)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SharedStatements.OPERATIONS)) {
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
        requireStorable(selector);
        try (PreparedStatement statement = connection.prepareStatement(SharedStatements.LAST_WRITE[shape(selector)])) {
            bindSelector(statement, 1, selector);
            return instant(statement);
        }
    }

    @Override
    public Optional<Instant> lastWrite(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SharedStatements.LAST_WRITE_CONSUMER)) {
            statement.setString(1, consumer);
            return instant(statement);
        }
    }

    @Override
    public MarkSummary summary(Connection connection, String consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(summary)) {
            statement.setLong(1, MarkSummary.RECENT.toSeconds());
            statement.setString(2, consumer);
            statement.setString(3, consumer);
            try (ResultSet rs = statement.executeQuery()) {
                Instant readAt = null;
                List<MarkSummary.Group> groups = new ArrayList<>();
                while (rs.next()) {
                    readAt = instant(rs, 1);
                    if (rs.getString(2) != null) {
                        Long partition = nullableLong(rs, 4);
                        groups.add(new MarkSummary.Group(rs.getString(2), rs.getString(3),
                                partition == null ? null : partition.intValue(), rs.getLong(5), rs.getLong(6),
                                instant(rs, 7), nullableLong(rs, 8), instant(rs, 9)));
                    }
                }
                return MarkSummary.of(consumer, readAt, groups);
            }
        }
    }

    /** Binds the first eleven parameters of the record of an operation: all but its time. */
    static void bindRecord(PreparedStatement statement, OperationRow row) throws SQLException {
        MarkSelector selector = row.selector();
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
    }

    static int bindKey(PreparedStatement statement, int i, String consumer, MarkKey key) throws SQLException {
        statement.setString(i++, consumer);
        statement.setString(i++, key.source());
        statement.setString(i++, key.stream());
        statement.setString(i++, key.aggregateId());
        return i;
    }

    /** The operation of the current row; empty for a kind this version does not know. */
    private Optional<Operation> operation(ResultSet rs) throws SQLException {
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
                rs.getString(11), rs.getString(12), instant(rs, 13)));
    }

    private static Long nullableLong(ResultSet rs, int column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private Optional<Instant> instant(PreparedStatement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            rs.next();
            return Optional.ofNullable(instant(rs, 1));
        }
    }

    /** 0: by source, 1: by stream, 2: one aggregate; the index of the statements of LLD-jdbc §10.2. */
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
