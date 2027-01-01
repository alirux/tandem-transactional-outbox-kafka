package com.codingful.tandem.inbox.jdbc;

/** The SQL of the marks on MySQL 8.4 and 9.7 (LLD-mysql §4, §5). */
final class MySqlStatements {

    /**
     * The event is new: above the mark and not skipped. {@code COALESCE} because {@code skipped_ids} is normally
     * {@code NULL}, and so is a search in it.
     */
    private static final String IS_NEW = "tandem_inbox_mark.mark < n.mark"
            + " AND NOT COALESCE(n.mark MEMBER OF(tandem_inbox_mark.skipped_ids), 0)";

    /** What {@link #ADVANCE} reports as its generated key when it created the row. */
    static final long CREATED = 1;

    /** What {@link #ADVANCE} reports as its generated key when the row was already there. */
    private static final long FOUND = 2;

    /**
     * The conditional write. MySQL has no {@code WHERE} on this form, so each column keeps its value when the event
     * is not new. It applies the assignments in order, and each reads the columns already assigned: {@code mark}, which
     * decides whether the event is new, comes last.
     *
     * <p>{@code LAST_INSERT_ID(x)} returns {@code x} and makes the server send it back with the count, as the generated
     * key: {@link #CREATED} from the values, replaced by {@code FOUND} when the row exists. {@code FOUND} is set in an
     * {@code IF} of its own, never in an {@code AND} with the test on the event: MySQL promises no order for the terms of
     * an {@code AND}, and a term it skipped would leave {@code CREATED} on a duplicate.
     *
     * <p>Parameters: consumer, source, stream, aggregate id, id, id, partition, offset, token, the path of the window in
     * {@code recent_ids}.
     */
    static final String ADVANCE = """
            INSERT INTO tandem_inbox_mark
              (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at,
               write_token)
            VALUES (?, ?, ?, ?, IF(LAST_INSERT_ID(%d) = %1$d, ?, NULL), JSON_ARRAY(?), ?, ?, UTC_TIMESTAMP(6), ?) AS n
            ON DUPLICATE KEY UPDATE
            """.formatted(CREATED)
            + "  recent_ids = IF(LAST_INSERT_ID(" + FOUND + ") = " + FOUND + ", "
            + ifNew("recent_ids", "JSON_EXTRACT(JSON_ARRAY_INSERT(tandem_inbox_mark.recent_ids, '$[0]', n.mark), ?)")
            + ", tandem_inbox_mark.recent_ids)"
            + ",\n" + whenNew("last_partition", "n.last_partition")
            + ",\n" + whenNew("last_offset", "n.last_offset")
            + ",\n" + whenNew("updated_at", "n.updated_at")
            + ",\n" + whenNew("write_token", "n.write_token")
            + ",\n" + whenNew("mark", "n.mark");

    /** The read of one mark, with the database's clock. Parameters: consumer, source, stream, aggregate id. */
    static final String READ = """
            SELECT mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at, write_token,
                   UTC_TIMESTAMP(6)
              FROM tandem_inbox_mark
             WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?""";

    /** The read of one mark under a row lock. Parameters: as {@link #READ}. */
    static final String READ_FOR_UPDATE = READ + " FOR UPDATE";

    /** The schema version of the database. */
    static final String SCHEMA_VERSION = "SELECT value FROM tandem_inbox_meta WHERE `key` = 'schema_version'";

    /** The collations of the text columns that identify a mark; only those the database user may read. */
    static final String COLLATIONS = """
            SELECT table_name, column_name, collation_name FROM information_schema.columns
             WHERE table_schema = DATABASE()
               AND table_name IN ('tandem_inbox_mark', 'tandem_inbox_operation')
               AND column_name IN ('consumer', 'source', 'stream', 'aggregate_id')""";

    /**
     * The first statement of a skip: it creates the row, or locks the one there is and changes nothing. A locking read
     * of a missing row would lock the gap around it instead, and two skips could deadlock. Parameters: consumer,
     * source, stream, aggregate id, starting value, id, the skipped ids as JSON or {@code NULL}, token.
     */
    static final String SKIP_ROW = """
            INSERT INTO tandem_inbox_mark
              (consumer, source, stream, aggregate_id, mark, recent_ids, skipped_ids, updated_at, write_token)
            VALUES (?, ?, ?, ?, ?, JSON_ARRAY(?), ?, UTC_TIMESTAMP(6), ?)
            ON DUPLICATE KEY UPDATE consumer = tandem_inbox_mark.consumer""";

    /** The ids of a skipped row. Parameters: recent ids, skipped ids, time, then as {@link #READ}. */
    static final String SKIP_IDS = """
            UPDATE tandem_inbox_mark SET recent_ids = ?, skipped_ids = ?, updated_at = ?
             WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?""";

    /** As in {@link #ADVANCE}, {@code mark} comes last: the assignments before it compare with its old value. */
    private static final String RESET_SET = """
            UPDATE tandem_inbox_mark
               SET recent_ids = COALESCE(%s, JSON_ARRAY()),
                   skipped_ids = %s,
                   last_partition = IF(mark > ?, NULL, last_partition),
                   last_offset = IF(mark > ?, NULL, last_offset),
                   updated_at = UTC_TIMESTAMP(6),
                   mark = LEAST(mark, ?)
            """.formatted(kept("recent_ids"), kept("skipped_ids"));

    /** What a reset selects, after the selector; {@code skipped_ids} is ascending, so its last id is the highest. */
    private static final String ABOVE = " AND (mark > ? OR CAST(skipped_ids->>'$[last]' AS SIGNED) > ?)";

    /**
     * The reset, by selector shape: source, stream, aggregate. Parameters: the new mark five times, the selector's
     * values, the new mark twice.
     */
    static final String[] RESET = {
        RESET_SET + SharedStatements.BY_SOURCE + ABOVE,
        RESET_SET + SharedStatements.BY_STREAM + ABOVE,
        RESET_SET + SharedStatements.BY_AGGREGATE + ABOVE};

    /** The dry run of the reset, by selector shape. Parameters: the selector's values, the new mark twice. */
    static final String[] COUNT_ABOVE = {
        "SELECT COUNT(*) FROM tandem_inbox_mark" + SharedStatements.BY_SOURCE + ABOVE,
        "SELECT COUNT(*) FROM tandem_inbox_mark" + SharedStatements.BY_STREAM + ABOVE,
        "SELECT COUNT(*) FROM tandem_inbox_mark" + SharedStatements.BY_AGGREGATE + ABOVE};

    /**
     * The record of an operation. Parameters: kind, consumer, source, stream, aggregate id, event id, mark before, mark
     * after, marks changed, operator, reason, time or {@code NULL} for now.
     */
    static final String RECORD = """
            INSERT INTO tandem_inbox_operation
              (kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after, marks_changed,
               operator, reason, performed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(?, UTC_TIMESTAMP(6)))""";

    /**
     * The summary, as {@link PostgresStatements#SUMMARY}. A mark whose latest write is a skip has the time of that
     * skip's record. Parameters: the recent window in seconds, consumer, consumer.
     */
    static final String SUMMARY = """
            SELECT c.at, g.source, g.stream, g.last_partition, g.marks, g.recent, g.last_write, g.highest_offset,
                   g.last_applied
              FROM (SELECT UTC_TIMESTAMP(6) AS at) c
              LEFT JOIN (SELECT m.source, m.stream, m.last_partition, COUNT(*) AS marks,
                                COUNT(CASE WHEN m.updated_at > UTC_TIMESTAMP(6) - INTERVAL ? SECOND THEN 1 END)
                                  AS recent,
                                MAX(m.updated_at) AS last_write, MAX(m.last_offset) AS highest_offset,
                                MAX(CASE WHEN s.performed_at IS NULL THEN m.updated_at END) AS last_applied
                           FROM tandem_inbox_mark m
                           LEFT JOIN (SELECT DISTINCT source, stream, aggregate_id, performed_at
                                        FROM tandem_inbox_operation WHERE consumer = ? AND kind = 'SKIP') s
                             ON s.source = m.source AND s.stream = m.stream AND s.aggregate_id = m.aggregate_id
                            AND s.performed_at = m.updated_at
                          WHERE m.consumer = ?
                          GROUP BY m.source, m.stream, m.last_partition) g ON TRUE""";

    private MySqlStatements() {
    }

    private static String whenNew(String column, String value) {
        return "  " + column + " = " + ifNew(column, value);
    }

    private static String ifNew(String column, String value) {
        return "IF(" + IS_NEW + ", " + value + ", tandem_inbox_mark." + column + ")";
    }

    /**
     * The ids of a JSON array that a reset keeps, in their order, {@code NULL} when none. {@code JSON_ARRAYAGG} gives
     * no order as an aggregate, only over an ordered window, where every row holds the whole array: one is taken.
     * Parameter: the new mark.
     */
    private static String kept(String column) {
        return "(SELECT JSON_ARRAYAGG(x) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
                + " FROM JSON_TABLE(" + column + ", '$[*]' COLUMNS (o FOR ORDINALITY, x BIGINT PATH '$')) ids"
                + " WHERE x <= ? LIMIT 1)";
    }
}
