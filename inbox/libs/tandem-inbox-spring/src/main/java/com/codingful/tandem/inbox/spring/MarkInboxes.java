package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The {@link Inboxes} of the autoconfiguration: one {@link MarkInbox} per consumer name and policy, with the
 * application's metrics and the composite of its span recorders.
 */
final class MarkInboxes implements Inboxes {

    private record Key(String consumer, OrderViolationPolicy policy) {
    }

    private final Map<Key, Inbox> inboxes = new ConcurrentHashMap<>();
    private final MarkStore store;
    private final TransactionContext transactions;
    private final TandemInboxProperties properties;
    private final InboxMetrics metrics;
    private final InboxSpanRecorder spans;

    MarkInboxes(MarkStore store, TransactionContext transactions, TandemInboxProperties properties,
            InboxMetrics metrics) {
        this(store, transactions, properties, metrics, InboxSpanRecorder.NOOP);
    }

    MarkInboxes(MarkStore store, TransactionContext transactions, TandemInboxProperties properties,
            InboxMetrics metrics, InboxSpanRecorder spans) {
        this.store = Objects.requireNonNull(store, "store");
        this.transactions = Objects.requireNonNull(transactions, "transactions");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.spans = Objects.requireNonNull(spans, "spans");
    }

    @Override
    public Inbox named(String consumer) {
        return named(consumer, properties.getOrderViolationPolicy());
    }

    @Override
    public Inbox named(String consumer, OrderViolationPolicy policy) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(policy, "policy");
        return inboxes.computeIfAbsent(new Key(consumer, policy), key -> MarkInbox
                .builder(consumer, store, transactions)
                .window(properties.getWindow())
                .orderViolationPolicy(policy)
                .metrics(metrics)
                .spans(spans)
                .build());
    }

    @Override
    public void released(String stream, int partition) {
        Objects.requireNonNull(stream, "stream");
        inboxes.values().forEach(inbox -> inbox.released(stream, partition));
    }
}
