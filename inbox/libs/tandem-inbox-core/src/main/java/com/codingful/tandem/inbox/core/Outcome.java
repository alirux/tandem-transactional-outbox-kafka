package com.codingful.tandem.inbox.core;

/**
 * What {@link com.codingful.tandem.inbox.core.port.Inbox#apply} did with an event (HLD §4.1).
 *
 * <p>Constants may be added in a minor version: a {@code switch} over this type keeps a
 * {@code default} branch (HLD-api-stability §2).
 */
public enum Outcome {
    /** The mark advanced and the handler ran. */
    APPLIED,
    /** A redelivery or a republish of an applied event: the handler did not run. */
    DUPLICATE,
    /** A probable ordering violation, discarded under the {@link OrderViolationPolicy#DISCARD} policy. */
    ORDER_VIOLATION
}
