package com.codingful.tandem.inbox.core;

import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;

/** Real collaborators wired together for the tests of {@link MarkInbox}. */
final class Rig {

    static final String CONSUMER = "billing";
    static final String SOURCE = "orders";
    static final String STREAM = "t";

    final InMemoryTransactions transactions = new InMemoryTransactions();
    final InMemoryMarkStore store = new InMemoryMarkStore(transactions);
    final RecordingMetrics metrics = new RecordingMetrics();
    final MarkInbox inbox;

    Rig() {
        this(OrderViolationPolicy.DISCARD, 8);
    }

    Rig(OrderViolationPolicy policy, int window) {
        this.inbox = MarkInbox.builder(CONSUMER, store, transactions)
                .window(window)
                .orderViolationPolicy(policy)
                .metrics(metrics)
                .build();
    }

    static InboxEvent event(String aggregate, long id, long offset) {
        return InboxEvent.of(SOURCE, id, aggregate, STREAM, new Position(0, offset));
    }

    static InboxEvent noPosition(String aggregate, long id) {
        return InboxEvent.of(SOURCE, id, aggregate, STREAM, null);
    }

    static MarkKey key(String aggregate) {
        return new MarkKey(SOURCE, STREAM, aggregate);
    }

    /** Applies the event in a transaction of its own with a handler that counts its runs. */
    Outcome applyInTx(InboxEvent event) {
        return transactions.call(() -> inbox.apply(event, () -> { }));
    }

    /** Applies the event in a transaction of its own whose handler throws. */
    void applyFailing(InboxEvent event, Exception failure) {
        try {
            transactions.run(() -> inbox.apply(event, () -> {
                throw failure;
            }));
        } catch (RuntimeException expected) {
            // the failure of the attempt, which the tests do not need
        }
    }
}
