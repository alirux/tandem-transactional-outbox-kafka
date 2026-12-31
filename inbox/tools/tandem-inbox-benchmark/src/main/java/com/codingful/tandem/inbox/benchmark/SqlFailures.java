package com.codingful.tandem.inbox.benchmark;

import java.sql.SQLException;

/** What the state of a failed statement says, on both databases. */
final class SqlFailures {

    private static final int MYSQL_DUPLICATE_KEY = 1062;

    private SqlFailures() {
    }

    /** @return whether the database rolled the transaction back for a conflict and asks for a retry (a deadlock) */
    static boolean conflict(Throwable failure) {
        SQLException cause = cause(failure);
        return cause != null && ("40001".equals(cause.getSQLState()) || "40P01".equals(cause.getSQLState()));
    }

    /** @return whether a primary key refused the row: on the ledger, an effect applied twice */
    static boolean duplicateKey(Throwable failure) {
        SQLException cause = cause(failure);
        return cause != null
                && ("23505".equals(cause.getSQLState()) || cause.getErrorCode() == MYSQL_DUPLICATE_KEY);
    }

    /** @return the class and the state of the failure, to count failures by kind */
    static String kind(Throwable failure) {
        SQLException cause = cause(failure);
        return cause == null ? failure.getClass().getSimpleName()
                : cause.getClass().getSimpleName() + ":" + cause.getSQLState();
    }

    private static SQLException cause(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql) {
                return sql;
            }
        }
        return null;
    }
}
