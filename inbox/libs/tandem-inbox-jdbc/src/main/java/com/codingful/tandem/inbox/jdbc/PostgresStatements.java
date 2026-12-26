package com.codingful.tandem.inbox.jdbc;

/**
 * The SQL of the mark on PostgreSQL 14 and later (LLD-jdbc §4, §10), as verified by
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
               AND (excluded.mark = ANY(m.skipped_ids)) IS NOT TRUE
            RETURNING mark""";

    /**
     * The plain conditional write; {@code IS NOT TRUE} because {@code skipped_ids} is normally
     * {@code NULL}, and so is a comparison with it. Parameters: consumer, source, stream, aggregate id, id, id,
     * partition, offset, window.
     */
    static final String ADVANCE = "INSERT INTO tandem_inbox_mark AS m " + COLUMNS + "\n"
            + "VALUES (?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now())\n" + UPSERT_TAIL;

    /**
     * The guarded form (HLD-data-model §5), not the default. Parameters: consumer, source, stream,
     * aggregate id, then those of {@link #ADVANCE} up to the offset, then id, id, window.
     */
    static final String ADVANCE_GUARDED = """
            WITH cur AS (
              SELECT mark, skipped_ids FROM tandem_inbox_mark
               WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?),
            up AS (
              INSERT INTO tandem_inbox_mark AS m\s""" + COLUMNS + """

              SELECT ?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now()
               WHERE NOT EXISTS (SELECT 1 FROM cur WHERE mark >= ? OR ? = ANY(skipped_ids))
            """ + UPSERT_TAIL + ")\nSELECT mark FROM up";

    /** The read of one mark. Parameters: consumer, source, stream, aggregate id. */
    static final String READ = """
            SELECT mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at FROM tandem_inbox_mark
             WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?""";

    /** The schema version the store needs. */
    static final String SCHEMA_VERSION = "SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'";

    /** The version of {@code tandem_inbox_meta} this release needs (LLD-jdbc §4.4, §10.6). */
    static final int REQUIRED_SCHEMA_VERSION = 3;

    /** The read of one mark under a row lock, for the operations. Parameters: as {@link #READ}. */
    static final String READ_FOR_UPDATE = READ + " FOR UPDATE";

    /**
     * The skip (LLD-jdbc §10.1). {@code excluded.recent_ids} holds the skipped id alone, and
     * {@code excluded.mark} the starting value of an aggregate with no row. Parameters: consumer, source,
     * stream, aggregate id, starting value, id, id, starting value, id, window.
     */
    static final String SKIP = """
            INSERT INTO tandem_inbox_mark AS m
              (consumer, source, stream, aggregate_id, mark, recent_ids, skipped_ids, last_partition, last_offset,
               updated_at)
            VALUES (?, ?, ?, ?, ?, ARRAY[?]::bigint[], CASE WHEN ? > ? THEN ARRAY[?]::bigint[] END, NULL, NULL, now())
            ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
               SET recent_ids = CASE WHEN excluded.recent_ids[1] = ANY(m.recent_ids) THEN m.recent_ids
                                     ELSE (excluded.recent_ids || m.recent_ids)[1:?] END,
                   skipped_ids = NULLIF(ARRAY(SELECT DISTINCT x FROM unnest(m.skipped_ids || excluded.recent_ids) x
                                               WHERE x > m.mark ORDER BY x), '{}'),
                   updated_at = now()
            RETURNING mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at""";

    private static final String RESET_SET = """
            UPDATE tandem_inbox_mark
               SET mark = LEAST(mark, ?),
                   recent_ids = ARRAY(SELECT x FROM unnest(recent_ids) WITH ORDINALITY u(x, o) WHERE x <= ? ORDER BY o),
                   skipped_ids = NULLIF(ARRAY(SELECT x FROM unnest(skipped_ids) x WHERE x <= ? ORDER BY x), '{}'),
                   last_partition = CASE WHEN mark > ? THEN NULL ELSE last_partition END,
                   last_offset = CASE WHEN mark > ? THEN NULL ELSE last_offset END,
                   updated_at = now()
            """;

    /** The selection of a reset by source; then {@link #ABOVE}. */
    private static final String BY_SOURCE = " WHERE consumer = ? AND source = ?";
    private static final String BY_STREAM = BY_SOURCE + " AND stream = ?";
    private static final String BY_AGGREGATE = BY_STREAM + " AND aggregate_id = ?";
    private static final String ABOVE = " AND (mark > ? OR ? < ANY(skipped_ids))";

    /**
     * The reset (LLD-jdbc §10.2), by selector shape: source, stream, aggregate. Parameters: the new
     * mark five times, the selector's values, the new mark twice.
     */
    static final String[] RESET = {
        RESET_SET + BY_SOURCE + ABOVE, RESET_SET + BY_STREAM + ABOVE, RESET_SET + BY_AGGREGATE + ABOVE};

    /** The dry run of the reset, by selector shape. Parameters: the selector's values, the new mark twice. */
    static final String[] COUNT_ABOVE = {
        "SELECT count(*) FROM tandem_inbox_mark" + BY_SOURCE + ABOVE,
        "SELECT count(*) FROM tandem_inbox_mark" + BY_STREAM + ABOVE,
        "SELECT count(*) FROM tandem_inbox_mark" + BY_AGGREGATE + ABOVE};

    /** The delete of a consumer's marks. Parameter: consumer. */
    static final String DELETE = "DELETE FROM tandem_inbox_mark WHERE consumer = ?";

    /** The dry run of the delete. Parameter: consumer. */
    static final String COUNT = "SELECT count(*) FROM tandem_inbox_mark WHERE consumer = ?";

    /**
     * The record of an operation (LLD-jdbc §10.3). Parameters: kind, consumer, source, stream, aggregate
     * id, event id, mark before, mark after, marks changed, operator, reason.
     */
    static final String RECORD = """
            INSERT INTO tandem_inbox_operation
              (kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after, marks_changed,
               operator, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";

    /**
     * The audit trail of a consumer name, newest first (LLD-admin §1.3). Parameters: consumer, before id, limit.
     */
    static final String OPERATIONS = """
            SELECT id, kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after, marks_changed,
                   operator, reason, performed_at
              FROM tandem_inbox_operation WHERE consumer = ? AND id < ? ORDER BY id DESC LIMIT ?""";

    /** The latest write to the selected marks, by selector shape. Parameters: the selector's values. */
    static final String[] LAST_WRITE = {
        "SELECT max(updated_at) FROM tandem_inbox_mark" + BY_SOURCE,
        "SELECT max(updated_at) FROM tandem_inbox_mark" + BY_STREAM,
        "SELECT max(updated_at) FROM tandem_inbox_mark" + BY_AGGREGATE};

    /** The latest write to the marks of a consumer name. Parameter: consumer. */
    static final String LAST_WRITE_CONSUMER = "SELECT max(updated_at) FROM tandem_inbox_mark WHERE consumer = ?";

    /**
     * The summary of a consumer name's marks in one pass (LLD-admin §1.5): the store's clock, then one row per
     * source, stream and partition, or one row of {@code NULL}s when it has no mark. A mark whose latest write is
     * a skip is the one whose {@code updated_at} equals the {@code performed_at} of a skip of its aggregate: both
     * are the {@code now()} of the skip's transaction. Parameters: the recent window in seconds, consumer,
     * consumer.
     */
    static final String SUMMARY = """
            SELECT c.at, g.source, g.stream, g.last_partition, g.marks, g.recent, g.last_write, g.highest_offset,
                   g.last_applied
              FROM (SELECT now() AS at) c
              LEFT JOIN (SELECT m.source, m.stream, m.last_partition, count(*) AS marks,
                                count(*) FILTER (WHERE m.updated_at > now() - make_interval(secs => ?)) AS recent,
                                max(m.updated_at) AS last_write, max(m.last_offset) AS highest_offset,
                                max(m.updated_at) FILTER (WHERE s.performed_at IS NULL) AS last_applied
                           FROM tandem_inbox_mark m
                           LEFT JOIN (SELECT DISTINCT source, stream, aggregate_id, performed_at
                                        FROM tandem_inbox_operation WHERE consumer = ? AND kind = 'SKIP') s
                             ON s.source = m.source AND s.stream = m.stream AND s.aggregate_id = m.aggregate_id
                            AND s.performed_at = m.updated_at
                          WHERE m.consumer = ?
                          GROUP BY m.source, m.stream, m.last_partition) g ON true""";

    private PostgresStatements() {
    }
}
