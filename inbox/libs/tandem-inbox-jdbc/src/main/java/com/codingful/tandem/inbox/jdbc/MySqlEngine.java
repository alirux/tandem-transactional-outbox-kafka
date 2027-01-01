package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.Position;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * The marks on MySQL 8.4 and 9.7, with the SQL of {@link MySqlStatements} (LLD-mysql §3 to §5).
 */
final class MySqlEngine extends SqlEngine {

    /** What MySQL calls {@code latin1}, the character set of {@code source} and {@code stream}. */
    private static final Charset LATIN1 = Charset.forName("windows-1252");

    private static final String TEXT_COLLATION = "utf8mb4_0900_bin";
    private static final String NAME_COLLATION = "latin1_bin";

    private static final String MARK_TABLE = "tandem_inbox_mark";

    /** How many columns identify a mark: consumer, source, stream and aggregate id. */
    private static final int KEY_COLUMNS = 4;

    /** What MySQL counts for an upsert that changed an existing row; any other count is ambiguous. */
    private static final int ROW_CHANGED = 2;

    /** What the conditional write did to the row, as far as its own answer tells. */
    private enum Written { CREATED, CHANGED, UNKNOWN }

    /** The mark of a row, the call that wrote it, and the database's time when it was read. */
    private record Row(Mark mark, byte[] token, Instant readAt) {
    }

    MySqlEngine() {
        super(MySqlStatements.RESET, MySqlStatements.COUNT_ABOVE, MySqlStatements.SUMMARY);
    }

    @Override
    public void checkSchema(Connection connection) throws SQLException {
        Schema.check(connection, MySqlStatements.SCHEMA_VERSION);
        int keyColumns = 0;
        try (PreparedStatement statement = connection.prepareStatement(MySqlStatements.COLLATIONS);
             ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                if (rs.getString(1).equalsIgnoreCase(MARK_TABLE)) {
                    keyColumns++;
                }
                String column = rs.getString(2);
                String needed = column.equalsIgnoreCase("source") || column.equalsIgnoreCase("stream")
                        ? NAME_COLLATION : TEXT_COLLATION;
                String found = rs.getString(3);
                if (!needed.equals(found)) {
                    throw new IllegalStateException("the Tandem Inbox schema would confuse one mark with another: "
                            + rs.getString(1) + "." + column + " has collation " + found + ", this release needs "
                            + needed);
                }
            }
        }
        // Not asked of tandem_inbox_operation: a consumer only writes marks, so its user may have no grant there.
        if (keyColumns != KEY_COLUMNS) {
            throw new IllegalStateException("the Tandem Inbox schema is incomplete: " + MARK_TABLE
                    + " is missing, or the database user has no grant on it");
        }
    }

    /** The schema is checked after the write: a read before it would fix the snapshot the handler reads from. */
    @Override
    public Advance advance(Connection connection, SchemaCheck schema, String consumer, InboxEvent event, int window)
            throws SQLException {
        requireStorable(event.key());
        byte[] token = newToken();
        Written written;
        try {
            written = write(connection, consumer, event, window, token);
        } catch (SQLException e) {
            if (Schema.mayBeTheSchema(e)) {
                explain(e, schema, connection);
            }
            throw e;
        }
        schema.run(connection);
        if (written != Written.UNKNOWN) {
            return Advance.ADVANCED;
        }
        Row row = read(connection, consumer, event.key(), MySqlStatements.READ_FOR_UPDATE).orElseThrow(
                () -> new SQLException("the row just written is missing"));
        // Normally a duplicate; the first event of an aggregate when the key was lost on the way. The token tells.
        return Arrays.equals(token, row.token()) ? Advance.ADVANCED : Advance.notAdvanced(row.mark());
    }

    @Override
    public Optional<Mark> find(Connection connection, String consumer, MarkKey key) throws SQLException {
        requireStorable(key);
        return read(connection, consumer, key, MySqlStatements.READ).map(Row::mark);
    }

    @Override
    public Optional<Mark> findForUpdate(Connection connection, String consumer, MarkKey key) throws SQLException {
        requireStorable(key);
        return read(connection, consumer, key, MySqlStatements.READ_FOR_UPDATE).map(Row::mark);
    }

    @Override
    public Skipped skip(Connection connection, String consumer, MarkKey key, long id, long startingValue, int window)
            throws SQLException {
        requireStorable(key);
        byte[] token = newToken();
        try (PreparedStatement statement = connection.prepareStatement(MySqlStatements.SKIP_ROW)) {
            int i = bindKey(statement, 1, consumer, key);
            statement.setLong(i++, startingValue);
            statement.setLong(i++, id);
            statement.setString(i++, id > startingValue ? json(List.of(id)) : null);
            statement.setBytes(i, token);
            statement.executeUpdate();
        }
        Row row = read(connection, consumer, key, MySqlStatements.READ_FOR_UPDATE).orElseThrow(
                () -> new SQLException("the row just written is missing"));
        if (Arrays.equals(token, row.token())) {
            return new Skipped(null, row.mark());
        }
        Mark before = row.mark();
        Mark after = new Mark(before.mark(), withRecent(before.recentIds(), id, window),
                withSkipped(before.skippedIds(), id, before.mark()), before.position(), row.readAt());
        try (PreparedStatement statement = connection.prepareStatement(MySqlStatements.SKIP_IDS)) {
            statement.setString(1, json(after.recentIds()));
            statement.setString(2, after.skippedIds().isEmpty() ? null : json(after.skippedIds()));
            statement.setObject(3, utc(after.updatedAt()));
            bindKey(statement, 4, consumer, key);
            statement.executeUpdate();
        }
        return new Skipped(before.mark(), after);
    }

    @Override
    public void record(Connection connection, OperationRow row) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(MySqlStatements.RECORD)) {
            bindRecord(statement, row);
            statement.setObject(12, row.performedAt() == null ? null : utc(row.performedAt()));
            statement.executeUpdate();
        }
    }

    /** The id first, unless the window holds it already, cut to the window. */
    private static List<Long> withRecent(List<Long> recentIds, long id, int window) {
        if (recentIds.contains(id)) {
            return recentIds;
        }
        return Stream.concat(Stream.of(id), recentIds.stream()).limit(window).toList();
    }

    /** The ids above the mark, ascending, once each. */
    private static List<Long> withSkipped(List<Long> skippedIds, long id, long mark) {
        return Stream.concat(Stream.of(id), skippedIds.stream()).filter(x -> x > mark).distinct().sorted().toList();
    }

    /** A JSON array of integers is what {@code List} prints. */
    private static String json(List<Long> ids) {
        return ids.toString();
    }

    /** Throws the refusal of the schema, when that is why {@code failure} happened; else returns, to throw that. */
    private static void explain(SQLException failure, SchemaCheck schema, Connection connection) {
        try {
            schema.run(connection);
        } catch (IllegalStateException refused) {
            refused.addSuppressed(failure);
            throw refused;
        } catch (SQLException unanswered) {
            failure.addSuppressed(unanswered);
        }
    }

    private static Written write(Connection connection, String consumer, InboxEvent event, int window, byte[] token)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(MySqlStatements.ADVANCE,
                Statement.RETURN_GENERATED_KEYS)) {
            int i = bindKey(statement, 1, consumer, event.key());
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
            statement.setBytes(i++, token);
            statement.setString(i, "$[0 to " + (window - 1) + "]");
            if (statement.executeUpdate() == ROW_CHANGED) {
                return Written.CHANGED;
            }
            try (ResultSet key = statement.getGeneratedKeys()) {
                return key.next() && key.getLong(1) == MySqlStatements.CREATED ? Written.CREATED : Written.UNKNOWN;
            }
        }
    }

    private Optional<Row> read(Connection connection, String consumer, MarkKey key, String sql)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bindKey(statement, 1, consumer, key);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? Optional.of(row(rs)) : Optional.empty();
            }
        }
    }

    private Row row(ResultSet rs) throws SQLException {
        int partition = rs.getInt(4);
        boolean noPartition = rs.wasNull();
        long offset = rs.getLong(5);
        boolean noOffset = rs.wasNull();
        Position position = noPartition || noOffset ? null : new Position(partition, offset);
        Mark mark = new Mark(rs.getLong(1), ids(rs.getString(2)), ids(rs.getString(3)), position, instant(rs, 6));
        return new Row(mark, rs.getBytes(7), instant(rs, 8));
    }

    /** The columns hold UTC and have no zone: any other type would be shifted by the session's zone or the JVM's. */
    @Override
    Instant instant(ResultSet rs, int column) throws SQLException {
        LocalDateTime time = rs.getObject(column, LocalDateTime.class);
        return time == null ? null : time.toInstant(ZoneOffset.UTC);
    }

    private static LocalDateTime utc(Instant time) {
        return LocalDateTime.ofInstant(time, ZoneOffset.UTC);
    }

    /** The ids of a JSON array of integers, {@code [3, 2, 1]}; none when the column is {@code NULL}. */
    private static List<Long> ids(String array) {
        List<Long> ids = new ArrayList<>();
        if (array != null) {
            String items = array.substring(1, array.length() - 1);
            if (!items.isBlank()) {
                for (String item : items.split(",")) {
                    ids.add(Long.valueOf(item.trim()));
                }
            }
        }
        return ids;
    }

    private static byte[] newToken() {
        UUID random = UUID.randomUUID();
        return ByteBuffer.allocate(16).putLong(random.getMostSignificantBits())
                .putLong(random.getLeastSignificantBits()).array();
    }

    /**
     * Refuses a key that its columns would change: outside strict mode MySQL stores {@code ?} for a character it
     * cannot hold, and it compares {@code latin1} without the trailing spaces, so two keys would share a mark.
     */
    @Override
    void requireStorable(MarkSelector selector) {
        requireStorable(selector.source(), "source");
        if (selector.stream() != null) {
            requireStorable(selector.stream(), "stream");
        }
    }

    private static void requireStorable(MarkKey key) {
        requireStorable(key.source(), "source");
        requireStorable(key.stream(), "stream");
    }

    private static void requireStorable(String value, String name) {
        if (!LATIN1.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException(name + " has a character outside " + LATIN1.name()
                    + ", which MySQL cannot store: " + value);
        }
        if (value.endsWith(" ")) {
            throw new IllegalArgumentException(name + " ends with a space, which MySQL ignores: '" + value + "'");
        }
    }
}
