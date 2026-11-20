package com.codingful.tandem.inbox.core.envelope;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import java.util.Objects;

/**
 * Reads Tandem's raw passthrough envelope (HLD §2.1, LLD-core §6.2): the event id from the
 * {@code tandem-id} header, the aggregate from the record key, and the source from configuration,
 * since the raw envelope carries none. Not usable where the transport carries no key. Thread safe.
 */
public final class TandemRawReader implements EnvelopeReader {

    private final String source;

    /**
     * @param source the producer's identity, standing for {@code ce_source}; not blank, at most 255
     *               characters
     * @throws NullPointerException     when {@code source} is {@code null}
     * @throws IllegalArgumentException when {@code source} is blank or too long
     */
    public TandemRawReader(String source) {
        // Validated as an event would validate it, so a bad source fails here and not on every record.
        InboxEvent.of(source, 0, "probe", "probe", null);
        this.source = source;
    }

    @Override
    public InboxEvent read(Delivery delivery) {
        Objects.requireNonNull(delivery, "delivery");
        String id = delivery.header("tandem-id").orElseThrow(() -> new EnvelopeException("missing header tandem-id"));
        if (delivery.key() == null) {
            throw new EnvelopeException("missing record key");
        }
        try {
            return new InboxEvent(source, TraceHeaders.parseId(id, "tandem-id"), delivery.key(), delivery.stream(),
                    delivery.position(), null, TraceHeaders.of(delivery));
        } catch (IllegalArgumentException e) {
            throw new EnvelopeException("unreadable raw record: " + e.getMessage(), e);
        }
    }
}
