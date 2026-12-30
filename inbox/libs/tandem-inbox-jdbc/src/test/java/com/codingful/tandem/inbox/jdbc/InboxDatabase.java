package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * What the suites that run on every database need from one: they state the behaviour once, and an implementation of
 * this says how to reach it (LLD-mysql §8).
 */
interface InboxDatabase {

    DataSource dataSource();

    /** The engine the stores use on this database. */
    MarkEngine engine();

    /** Empties the marks and the operations, never the schema version. */
    void emptyTheTables() throws SQLException;

    /** Replaces the table {@code effect}: {@code aggregate_id}, {@code id}, and {@code seq} in the order written. */
    void createTheEffectTable() throws SQLException;

    /** A new connection in auto commit mode; the caller closes it. */
    default Connection connect() throws SQLException {
        return dataSource().getConnection();
    }

    /** A new connection with a transaction open; the caller closes it. */
    Connection begin() throws SQLException;

    /** The id with which {@link #awaitBlockedOnALock} finds a connection. */
    long connectionId(Connection connection) throws SQLException;

    /** Returns once the connection waits on a lock, as the database reports it; fails after ten seconds. */
    void awaitBlockedOnALock(long connectionId) throws SQLException, InterruptedException;

    /** The statement found a row locked and was told not to wait. */
    boolean isLockNotAvailable(SQLException failure);

    /** The database gave up a transaction to end a deadlock. */
    boolean isDeadlock(SQLException failure);

    /**
     * The mark before of a skip that waited for the first event of its aggregate, whose mark was 4: the two databases
     * differ, since only one can lock a row that does not exist yet (LLD-jdbc §10.1, LLD-mysql §5.1).
     */
    Long markBeforeOfASkipThatWaited();
}
