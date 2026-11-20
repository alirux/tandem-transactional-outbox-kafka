package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.Delivery;

/**
 * What the annotation tier needs of one listener method (LLD-spring §2.4): the consumer name when the
 * annotation gives none, and the delivery of a call, read from its arguments.
 *
 * <p><b>SPI:</b> a transport module implements this interface and Tandem Inbox calls it. A method added in
 * a minor version is always {@code default} (HLD-api-stability §2).
 */
public interface ListenerBinding {

    /**
     * @return the default consumer name, resolved on the listener thread (for Kafka, the consumer group)
     * @throws IllegalStateException when the transport has none for the calling thread
     */
    String consumer();

    /**
     * @param arguments the arguments of the call
     * @param stream    the stream of {@link TransactionalInbox#stream()}, or {@code null} for the
     *                  transport's default
     * @return the delivery of the record among the arguments
     */
    Delivery delivery(Object[] arguments, String stream);
}
