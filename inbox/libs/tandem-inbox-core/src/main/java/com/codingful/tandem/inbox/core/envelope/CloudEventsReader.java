package com.codingful.tandem.inbox.core.envelope;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Objects;

/**
 * Reads the CloudEvents binary binding of Kafka, the {@code ce_} headers Tandem publishes by default
 * (HLD §2, LLD-core §6.1): {@code ce_source}, {@code ce_id} as a {@code long}, {@code ce_subject} as the
 * aggregate, and {@code ce_time} when it parses. Other attributes are ignored. Stateless and thread safe.
 */
public final class CloudEventsReader implements EnvelopeReader {

    /** Creates the reader; it holds no state. */
    public CloudEventsReader() {
    }

    @Override
    public InboxEvent read(Delivery delivery) {
        Objects.requireNonNull(delivery, "delivery");
        String source = required(delivery, "ce_source");
        long id = TraceHeaders.parseId(required(delivery, "ce_id"), "ce_id");
        String subject = required(delivery, "ce_subject");
        Instant time = delivery.header("ce_time").map(CloudEventsReader::parseTime).orElse(null);
        try {
            return new InboxEvent(source, id, subject, delivery.stream(), delivery.position(), time,
                    TraceHeaders.of(delivery));
        } catch (IllegalArgumentException e) {
            throw new EnvelopeException("unreadable CloudEvent: " + e.getMessage(), e);
        }
    }

    private static String required(Delivery delivery, String header) {
        return delivery.header(header).orElseThrow(() -> new EnvelopeException("missing header " + header));
    }

    private static Instant parseTime(String value) {
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException e) {
            return null;
        }
    }
}
