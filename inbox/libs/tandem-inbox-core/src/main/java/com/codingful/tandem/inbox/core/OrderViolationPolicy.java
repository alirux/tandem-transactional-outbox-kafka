package com.codingful.tandem.inbox.core;

/**
 * What the inbox does with a probable ordering violation (HLD §4.1). Either way it is counted and
 * logged at {@code ERROR}.
 *
 * <p>Constants may be added in a minor version: a {@code switch} over this type keeps a
 * {@code default} branch (HLD-api-stability §2).
 */
public enum OrderViolationPolicy {
    /** Return {@link Outcome#ORDER_VIOLATION}; the caller acknowledges the record. The default. */
    DISCARD,
    /**
     * Mark the transaction rollback only and throw {@link OrderViolationException}: the record is
     * retried and its partition stops until an operator resets the mark or skips the event.
     */
    FAIL
}
