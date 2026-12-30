package com.codingful.tandem.inbox.jdbc;

/** The SQL of the operations that is the same on every database (LLD-jdbc §10, LLD-mysql §5). */
final class SharedStatements {

    /** The marks of a selector, by its shape. Parameters: the selector's values. */
    static final String BY_SOURCE = " WHERE consumer = ? AND source = ?";
    static final String BY_STREAM = BY_SOURCE + " AND stream = ?";
    static final String BY_AGGREGATE = BY_STREAM + " AND aggregate_id = ?";

    /** The delete of a consumer's marks. Parameter: consumer. */
    static final String DELETE = "DELETE FROM tandem_inbox_mark WHERE consumer = ?";

    /** The dry run of the delete. Parameter: consumer. */
    static final String COUNT = "SELECT count(*) FROM tandem_inbox_mark WHERE consumer = ?";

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

    private SharedStatements() {
    }
}
