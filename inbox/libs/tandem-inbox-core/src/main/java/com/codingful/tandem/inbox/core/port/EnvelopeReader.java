package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.InboxEvent;

/**
 * Turns a {@link Delivery} into the {@link InboxEvent} the core decides on (HLD §2.1, LLD-core §3.3).
 * The built in readers are in {@code com.codingful.tandem.inbox.core.envelope}; a custom one passes
 * {@code EnvelopeReaderContract} of {@code tandem-inbox-test}.
 *
 * <p>Pure and thread safe: the same delivery always yields an equal event. The event's stream and
 * position are the delivery's, unchanged; the id is stable across republishes and increasing per
 * aggregate.
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface EnvelopeReader {

    /**
     * @param delivery the record, as the transport sees it
     * @return the event
     * @throws com.codingful.tandem.inbox.core.EnvelopeException when the record cannot be read; never
     *         another exception type, never {@code null}
     */
    InboxEvent read(Delivery delivery);
}
