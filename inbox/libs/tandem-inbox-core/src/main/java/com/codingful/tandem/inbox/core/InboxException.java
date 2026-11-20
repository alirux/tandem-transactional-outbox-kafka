package com.codingful.tandem.inbox.core;

/** Base of the exceptions Tandem Inbox throws (LLD-core §4). */
public class InboxException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message what failed, with structural ids only
     */
    public InboxException(String message) {
        super(message);
    }

    /**
     * @param message what failed, with structural ids only
     * @param cause   the underlying failure
     */
    public InboxException(String message, Throwable cause) {
        super(message, cause);
    }
}
