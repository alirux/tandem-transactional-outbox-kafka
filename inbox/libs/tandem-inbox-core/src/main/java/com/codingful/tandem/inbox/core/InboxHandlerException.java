package com.codingful.tandem.inbox.core;

/**
 * The handler threw a checked exception, which is the cause (HLD §4.1). The transaction is already
 * rollback only. Unchecked exceptions and errors reach the caller unwrapped.
 */
public class InboxHandlerException extends InboxException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message what failed, with structural ids only
     * @param cause   the handler's checked exception
     */
    public InboxHandlerException(String message, Throwable cause) {
        super(message, cause);
    }
}
