package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * How {@link JdbcMarkStore} reaches the connection of the caller's transaction (HLD §5.1, LLD-jdbc §2).
 * The store never closes that connection, never commits it and never changes its auto commit.
 *
 * <p><b>SPI:</b> an integration implements this interface and Tandem Inbox calls it. A method added in
 * a minor version is always {@code default} (HLD-api-stability §2).
 */
public interface ConnectionSource {

    /**
     * Runs {@code work} on the connection of the transaction current on the calling thread, then
     * releases it as the integration requires.
     *
     * @param work the statements to run
     * @param <T>  the result type
     * @return what {@code work} returned
     * @throws SQLException          when {@code work} or the integration fails
     * @throws IllegalStateException when no transaction is active on the calling thread
     */
    <T> T withConnection(SqlWork<T> work) throws SQLException;

    /**
     * Statements run on a borrowed connection.
     *
     * @param <T> the result type
     */
    @FunctionalInterface
    interface SqlWork<T> {
        /**
         * @param connection the connection of the current transaction
         * @return the result
         * @throws SQLException when a statement fails
         */
        T run(Connection connection) throws SQLException;
    }
}
