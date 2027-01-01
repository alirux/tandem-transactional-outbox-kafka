package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Outcome;

/**
 * The plain tier of Tandem Inbox (HLD §4.1, LLD-core §3.1): applies an event's effect once, inside the
 * caller's transaction. One instance per consumer name, thread safe.
 *
 * <p><b>Provided:</b> Tandem Inbox implements this interface ({@code MarkInbox}); applications call it
 * and do not implement it. A minor version may add abstract methods (HLD-api-stability §2).
 */
public interface Inbox {

    /**
     * Advances the mark of the event's aggregate and, for a new event, runs the handler, in the
     * transaction current on the calling thread. The caller commits, then commits the broker's progress.
     *
     * @param event   the event, read from the record by an {@link EnvelopeReader}
     * @param handler the effect, a closure over the caller's record
     * @return {@code APPLIED}, {@code DUPLICATE} or {@code ORDER_VIOLATION}
     * @throws IllegalStateException when no transaction is active, before the mark is touched
     * @throws com.codingful.tandem.inbox.core.InboxHandlerException when the handler threw a checked
     *         exception; an unchecked one is rethrown as is. The transaction is then rollback only
     * @throws com.codingful.tandem.inbox.core.OrderViolationException on an ordering violation under the
     *         {@code FAIL} policy; the transaction is then rollback only
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store failed; the transaction
     *         is then rollback only
     */
    Outcome apply(InboxEvent event, InboxHandler handler);

    /**
     * This instance no longer owns a partition: after a rebalance, another instance reads it. A partition
     * stopped on a failed record is then no longer reported as stuck here, until an attempt on it fails here
     * again (LLD-core §5.4). Needs no transaction and touches no store; a partition the inbox knows nothing
     * about, or already released, changes nothing. Call it once no record of the partition is in progress.
     *
     * @param stream    the stream of the partition, as in the events: the topic, unless the reader was given
     *                  another name
     * @param partition the partition
     * @throws NullPointerException when {@code stream} is {@code null}
     * @since 0.2
     */
    void released(String stream, int partition);
}
