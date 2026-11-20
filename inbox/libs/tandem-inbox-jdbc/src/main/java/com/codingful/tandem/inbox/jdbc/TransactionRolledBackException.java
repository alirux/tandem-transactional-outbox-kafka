package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.InboxException;

/**
 * A unit of work of {@link JdbcTransactions} returned normally, but its transaction was marked rollback
 * only and was rolled back (LLD-jdbc §5): typically the caller caught a failure of the inbox.
 */
public class TransactionRolledBackException extends InboxException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message why the transaction rolled back
     */
    public TransactionRolledBackException(String message) {
        super(message);
    }
}
