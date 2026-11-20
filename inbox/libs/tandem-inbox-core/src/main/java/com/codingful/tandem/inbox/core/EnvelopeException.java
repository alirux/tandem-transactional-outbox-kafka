package com.codingful.tandem.inbox.core;

/**
 * A delivery cannot be read into an event (HLD §2.1): a permanent failure, handled as a poison event,
 * never skipped silently. The message names the missing or malformed attribute, never a header value.
 */
public class EnvelopeException extends InboxException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message the attribute that is missing or malformed
     */
    public EnvelopeException(String message) {
        super(message);
    }

    /**
     * @param message the attribute that is malformed
     * @param cause   the parse failure
     */
    public EnvelopeException(String message, Throwable cause) {
        super(message, cause);
    }
}
