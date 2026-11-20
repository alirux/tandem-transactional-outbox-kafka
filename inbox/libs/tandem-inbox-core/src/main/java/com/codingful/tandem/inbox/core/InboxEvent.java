package com.codingful.tandem.inbox.core;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * What the core decides on: the identity of an event, its aggregate and stream, and where it was read
 * (HLD §2, LLD-core §2). It never carries the payload, which stays with the caller.
 *
 * @param source       the producer, {@code ce_source}
 * @param id           the event id, {@code ce_id}: increasing per aggregate under serialized writers
 * @param aggregateId  the aggregate, {@code ce_subject}
 * @param stream       the logical stream, supplied by the transport
 * @param position     the record's position, {@code null} when the transport has none for it
 * @param time         the event time, {@code ce_time}, {@code null} when absent
 * @param traceHeaders {@code traceparent}, {@code tracestate} and {@code correlation-id} when present
 */
public record InboxEvent(String source, long id, String aggregateId, String stream,
                         Position position, Instant time, Map<String, String> traceHeaders) {

    /**
     * @param source       the producer, not blank, at most 255 characters
     * @param id           the event id
     * @param aggregateId  the aggregate, same bounds as {@code source}
     * @param stream       the logical stream, same bounds as {@code source}
     * @param position     the position, or {@code null}
     * @param time         the event time, or {@code null}
     * @param traceHeaders the trace headers, copied; empty when there are none
     * @throws NullPointerException     when a string or {@code traceHeaders} is {@code null}
     * @throws IllegalArgumentException when a string is blank or too long
     */
    public InboxEvent {
        Bounded.require(source, "source");
        Bounded.require(aggregateId, "aggregateId");
        Bounded.require(stream, "stream");
        traceHeaders = Map.copyOf(Objects.requireNonNull(traceHeaders, "traceHeaders"));
    }

    /**
     * An event with no time and no trace headers, the shape most tests need.
     *
     * @param source      the producer
     * @param id          the event id
     * @param aggregateId the aggregate
     * @param stream      the logical stream
     * @param position    the position, or {@code null}
     * @return the event
     */
    public static InboxEvent of(String source, long id, String aggregateId, String stream, Position position) {
        return new InboxEvent(source, id, aggregateId, stream, position, null, Map.of());
    }

    /** @return the key of this event's mark */
    public MarkKey key() {
        return new MarkKey(source, stream, aggregateId);
    }
}
