package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** The schema check of both stores (HLD-data-model §4, LLD-jdbc §3, §10.6). */
final class Schema {

    /** The SQL state class of a missing table and of a missing privilege: only a change of the database fixes it. */
    private static final String SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION = "42";

    private Schema() {
    }

    /**
     * Reads {@code schema_version} on the caller's connection.
     *
     * @throws IllegalStateException when the schema is missing, not readable by the database user, or older
     *                               than this release needs
     * @throws SQLException          when the database could not answer, which says nothing about the schema
     */
    static void check(Connection connection) throws SQLException {
        String found;
        try (PreparedStatement statement = connection.prepareStatement(PostgresStatements.SCHEMA_VERSION);
             ResultSet rs = statement.executeQuery()) {
            found = rs.next() ? rs.getString(1) : null;
        } catch (SQLException e) {
            if (e.getSQLState() == null || !e.getSQLState().startsWith(SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION)) {
                throw e;
            }
            throw new IllegalStateException("the Tandem Inbox schema is missing (tandem_inbox_meta unreadable):"
                    + " apply schema version " + PostgresStatements.REQUIRED_SCHEMA_VERSION, e);
        }
        int version;
        try {
            version = found == null ? 0 : Integer.parseInt(found.trim());
        } catch (NumberFormatException e) {
            version = 0;
        }
        if (version < PostgresStatements.REQUIRED_SCHEMA_VERSION) {
            throw new IllegalStateException("the Tandem Inbox schema is at version " + found + ", this release needs "
                    + PostgresStatements.REQUIRED_SCHEMA_VERSION);
        }
    }
}
