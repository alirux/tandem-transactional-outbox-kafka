package com.codingful.tandem.inbox.jdbc;

/** The SQL of the mark on MySQL 8.4 (LLD-mysql §4). */
final class MySqlStatements {

    /**
     * The event is new: above the mark and not skipped. {@code COALESCE} because {@code skipped_ids} is normally
     * {@code NULL}, and so is a search in it.
     */
    private static final String IS_NEW = "tandem_inbox_mark.mark < n.mark"
            + " AND NOT COALESCE(n.mark MEMBER OF(tandem_inbox_mark.skipped_ids), 0)";

    /**
     * The conditional write. MySQL has no {@code WHERE} on this form, so each column keeps its value when the event
     * is not new. It applies the assignments in order, and each reads the columns already assigned: {@code mark}, which
     * decides whether the event is new, comes last. Parameters: consumer, source, stream, aggregate id, id, id,
     * partition, offset, token, the path of the window in {@code recent_ids}.
     */
    static final String ADVANCE = """
            INSERT INTO tandem_inbox_mark
              (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at,
               write_token)
            VALUES (?, ?, ?, ?, ?, JSON_ARRAY(?), ?, ?, UTC_TIMESTAMP(6), ?) AS n
            ON DUPLICATE KEY UPDATE
            """
            + whenNew("recent_ids", "JSON_EXTRACT(JSON_ARRAY_INSERT(tandem_inbox_mark.recent_ids, '$[0]', n.mark), ?)")
            + ",\n" + whenNew("last_partition", "n.last_partition")
            + ",\n" + whenNew("last_offset", "n.last_offset")
            + ",\n" + whenNew("updated_at", "n.updated_at")
            + ",\n" + whenNew("write_token", "n.write_token")
            + ",\n" + whenNew("mark", "n.mark");

    /** The read of one mark. Parameters: consumer, source, stream, aggregate id. */
    static final String READ = """
            SELECT mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at, write_token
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

    private MySqlStatements() {
    }

    private static String whenNew(String column, String value) {
        return "  " + column + " = IF(" + IS_NEW + ", " + value + ", tandem_inbox_mark." + column + ")";
    }
}
