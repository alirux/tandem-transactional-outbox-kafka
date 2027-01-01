package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.port.Inbox;

/**
 * The inboxes of the application, one per consumer name and policy (LLD-spring §2.2): the window, the
 * metrics, the store and the transactions are the ones of the autoconfiguration. Thread safe; an inbox is
 * built on first use and kept.
 *
 * <p><b>Provided:</b> Tandem Inbox implements this interface; applications call it and do not implement
 * it. A minor version may add abstract methods (HLD-api-stability §2).
 */
public interface Inboxes {

    /**
     * @param consumer the consumer name
     * @return the inbox of that name, under the policy of {@code tandem.inbox.order-violation-policy}
     * @throws IllegalArgumentException when {@code consumer} is blank or too long
     */
    Inbox named(String consumer);

    /**
     * @param consumer the consumer name
     * @param policy   what to do with a probable ordering violation
     * @return the inbox of that name under that policy
     * @throws IllegalArgumentException when {@code consumer} is blank or too long
     */
    Inbox named(String consumer, OrderViolationPolicy policy);

    /**
     * This instance no longer owns a partition: {@link Inbox#released} on every inbox built so far, whatever
     * its consumer name. The listener containers of Spring Kafka call it by themselves at a rebalance
     * (LLD-observability §7.2); an application calls it only for a container built without a container
     * factory, or for events it reads under a stream name of its own.
     *
     * @param stream    the stream of the partition: the topic, unless the events are read under another name
     * @param partition the partition
     * @throws NullPointerException when {@code stream} is {@code null}
     * @since 0.2
     */
    void released(String stream, int partition);
}
