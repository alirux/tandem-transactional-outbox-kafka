package com.codingful.tandem.inbox.core;

/**
 * A mark store failed (LLD-core §3.4). The cause is the store's own exception, an
 * {@code SQLException} on JDBC, so the caller can read its SQL state, for instance a serialization
 * failure to retry.
 */
public class MarkStoreException extends InboxException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message what failed, with structural ids only
     * @param cause   the store's own exception
     */
    public MarkStoreException(String message, Throwable cause) {
        super(message, cause);
    }
}
