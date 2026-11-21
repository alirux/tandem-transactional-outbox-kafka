package com.codingful.tandem.inbox.core;

import java.util.Locale;
import java.util.Objects;

/**
 * The span name and the attribute keys of Tandem Inbox's traces (HLD-observability §3,
 * LLD-observability §2.2), shared by every span recorder. A frozen contract from 1.0.0: only the
 * structural ids of an event, never its payload or another header value.
 */
public final class InboxSpanAttributes {

    /** The name of the span of one {@code apply}. */
    public static final String SPAN_NAME = "tandem.inbox.apply";
    /** The consumer name. */
    public static final String CONSUMER = "tandem.inbox.consumer";
    /** The producer, {@code ce_source}. */
    public static final String SOURCE = "tandem.inbox.source";
    /** The event id, {@code ce_id}. */
    public static final String EVENT_ID = "tandem.inbox.event_id";
    /** The aggregate, {@code ce_subject}. */
    public static final String SUBJECT = "tandem.inbox.subject";
    /** The logical stream. */
    public static final String STREAM = "tandem.inbox.stream";
    /** The partition of the record, when the transport has one. */
    public static final String PARTITION = "tandem.inbox.partition";
    /** The offset of the record, when the transport has one. */
    public static final String OFFSET = "tandem.inbox.offset";
    /** The {@code correlation-id} header, when present. */
    public static final String CORRELATION_ID = "tandem.inbox.correlation_id";
    /** {@code applied}, {@code duplicate}, {@code order_violation} or {@code failed}. */
    public static final String OUTCOME = "tandem.inbox.outcome";
    /** The class of a failure, never its message (OpenTelemetry's semantic convention). */
    public static final String EXCEPTION_TYPE = "exception.type";
    /** The outcome of an {@code apply} that threw. */
    public static final String FAILED = "failed";
    /** The header the correlation id is read from. */
    public static final String CORRELATION_ID_HEADER = "correlation-id";

    private InboxSpanAttributes() {
    }

    /**
     * @param outcome what {@code apply} returned
     * @return its value of {@link #OUTCOME}: {@code applied}, {@code duplicate} or {@code order_violation}
     */
    public static String outcome(Outcome outcome) {
        return Objects.requireNonNull(outcome, "outcome").name().toLowerCase(Locale.ROOT);
    }
}
