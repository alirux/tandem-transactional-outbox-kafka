package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * What differs from one database to another, one method per operation of {@link JdbcMarkStore} and
 * {@link JdbcMarkAdminStore} (LLD-mysql §1). The stores check the arguments, map the exceptions and decide what is
 * recorded; an engine runs the statements on the connection it is given, and no SQL or {@code ResultSet} leaves it.
 */
interface MarkEngine {

    /**
     * Fails on a schema this release cannot use (LLD-jdbc §3).
     *
     * @throws IllegalStateException when the schema is missing, not readable, or older than needed
     * @throws SQLException          when the database could not answer, which says nothing about the schema
     */
    void checkSchema(Connection connection) throws SQLException;

    /**
     * Raises the mark to the event's id, or reports the row, left locked, that already covers it.
     *
     * @param schema the store's check of the first use, which the engine runs before it returns: before the write,
     *               unless a read there would change what the caller's transaction sees (LLD-mysql §4.3)
     */
    Advance advance(Connection connection, SchemaCheck schema, String consumer, InboxEvent event, int window)
            throws SQLException;

    Optional<Mark> find(Connection connection, String consumer, MarkKey key) throws SQLException;

    /** As {@link #find}, with the row locked until the transaction ends. */
    Optional<Mark> findForUpdate(Connection connection, String consumer, MarkKey key) throws SQLException;

    /** Adds {@code id} to the skipped ids; an aggregate with no row gets one whose mark is {@code startingValue}. */
    Skipped skip(Connection connection, String consumer, MarkKey key, long id, long startingValue, int window)
            throws SQLException;

    /** Lowers the selected marks to {@code mark} and forgets the ids above it; returns the rows changed. */
    long reset(Connection connection, MarkSelector selector, long mark) throws SQLException;

    /** The rows {@link #reset} would change. */
    long countAbove(Connection connection, MarkSelector selector, long mark) throws SQLException;

    long delete(Connection connection, String consumer) throws SQLException;

    long count(Connection connection, String consumer) throws SQLException;

    void record(Connection connection, OperationRow row) throws SQLException;

    /** The operations below {@code beforeId}, newest first, without those of a kind this version does not know. */
    List<Operation> operations(Connection connection, String consumer, long beforeId, int limit) throws SQLException;

    Optional<Instant> lastWrite(Connection connection, MarkSelector selector) throws SQLException;

    Optional<Instant> lastWrite(Connection connection, String consumer) throws SQLException;

    MarkSummary summary(Connection connection, String consumer) throws SQLException;

    /** {@link #checkSchema}, once per store: it does nothing after it accepted the schema. */
    @FunctionalInterface
    interface SchemaCheck {
        void run(Connection connection) throws SQLException;
    }

    /** @param before the mark the skip found, {@code null} when the aggregate had none */
    record Skipped(Long before, Mark after) {
    }

    /**
     * A row of {@code tandem_inbox_operation} (LLD-jdbc §10.3).
     *
     * @param selector    {@code null} for a delete, which covers every mark of the consumer
     * @param performedAt the time a skip gave its mark, which the record must equal; {@code null} for the others,
     *                    recorded with the database's time
     */
    record OperationRow(String kind, String consumer, MarkSelector selector, Long eventId, Long markBefore,
            Long markAfter, long marksChanged, Audit audit, Instant performedAt) {
    }
}
