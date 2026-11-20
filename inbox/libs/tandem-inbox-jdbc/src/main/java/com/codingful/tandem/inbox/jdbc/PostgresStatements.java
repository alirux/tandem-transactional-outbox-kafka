package com.codingful.tandem.inbox.jdbc;

/**
 * The SQL of the mark on PostgreSQL 14 and later (LLD-jdbc §4), as verified by
 * {@code ConditionalWriteConcurrencyIT} and {@code ConditionalWriteLoadIT}.
 */
final class PostgresStatements {

    private static final String COLUMNS =
            "(consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)";

    private static final String UPSERT_TAIL = """
            ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
               SET mark = excluded.mark,
                   recent_ids = (excluded.recent_ids || m.recent_ids)[1:?],
                   last_partition = excluded.last_partition,
                   last_offset = excluded.last_offset,
                   updated_at = now()
             WHERE m.mark < excluded.mark
            RETURNING mark""";

    /**
     * The plain conditional write. Parameters: consumer, source, stream, aggregate id, id, id,
     * partition, offset, window.
     */
    static final String ADVANCE = "INSERT INTO tandem_inbox_mark AS m " + COLUMNS + "\n"
            + "VALUES (?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now())\n" + UPSERT_TAIL;

    /**
     * The guarded form (HLD-data-model §5), not the default. Parameters: consumer, source, stream,
     * aggregate id, then those of {@link #ADVANCE} up to the offset, then id, then window.
     */
    static final String ADVANCE_GUARDED = """
            WITH cur AS (
              SELECT mark FROM tandem_inbox_mark
               WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?),
            up AS (
              INSERT INTO tandem_inbox_mark AS m\s""" + COLUMNS + """

              SELECT ?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now()
               WHERE NOT EXISTS (SELECT 1 FROM cur WHERE mark >= ?)
            """ + UPSERT_TAIL + ")\nSELECT mark FROM up";

    /** The read of one mark. Parameters: consumer, source, stream, aggregate id. */
    static final String READ = """
            SELECT mark, recent_ids, last_partition, last_offset, updated_at FROM tandem_inbox_mark
             WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?""";

    /** The schema version the store needs. */
    static final String SCHEMA_VERSION = "SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'";

    /** The version of {@code tandem_inbox_meta} this release needs (LLD-jdbc §4.4). */
    static final int REQUIRED_SCHEMA_VERSION = 1;

    private PostgresStatements() {
    }
}
