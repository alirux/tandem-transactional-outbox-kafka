package com.codingful.tandem.inbox.core;

/**
 * A probable ordering violation under the {@link OrderViolationPolicy#FAIL} policy (HLD §4.1): the
 * transaction is rollback only, and the record is held until an operator resets the mark or skips the
 * event.
 */
public class OrderViolationException extends InboxException {

    private static final long serialVersionUID = 1L;

    private final transient InboxEvent event;
    private final transient Mark found;

    /**
     * @param event the event held
     * @param found the mark it was found below
     */
    public OrderViolationException(InboxEvent event, Mark found) {
        super("ordering violation: source=" + event.source() + " id=" + event.id() + " subject="
                + event.aggregateId() + " stream=" + event.stream() + " mark=" + found.mark());
        this.event = event;
        this.found = found;
    }

    /** @return the event held */
    public InboxEvent event() {
        return event;
    }

    /** @return the mark the event was found below */
    public Mark found() {
        return found;
    }
}
