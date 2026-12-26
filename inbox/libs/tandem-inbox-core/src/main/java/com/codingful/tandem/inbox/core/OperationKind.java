package com.codingful.tandem.inbox.core;

/**
 * The kind of an operation on the marks, as recorded in the audit trail (HLD-recovery §2, LLD-admin §1.1).
 *
 * <p>A later version may add kinds: a {@code switch} over this enum keeps a {@code default} branch
 * (HLD-api-stability §2).
 */
public enum OperationKind {

    /** An event skipped: its id refused from then on, the mark left where it is. */
    SKIP,

    /** Marks lowered and skips undone, so that the events are applied again. */
    RESET,

    /** Every mark of a consumer name removed. */
    DELETE
}
