package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/**
 * A {@link ConnectionSource} that runs every piece of work on one given connection, so a test drives
 * two transactions step by step. It never closes, commits or rolls back the connection.
 */
final class FixedConnection implements ConnectionSource {

    private final Connection connection;

    FixedConnection(Connection connection) {
        this.connection = Objects.requireNonNull(connection, "connection");
    }

    @Override
    public <T> T withConnection(SqlWork<T> work) throws SQLException {
        return work.run(connection);
    }
}
